// Package billstore is the SQL projection of the bills Temporal holds.
//
// It exists as its own package because the projection has two users on opposite
// sides of the app: the billing service reads it to answer GETs and listings,
// and the billingworker service writes it from the PersistBill activity, since
// that is where activities execute. Before this package the two halves of one
// table lived in two services, each with its own copy of the status vocabulary
// and its own private knowledge of the column list, and nothing checked that the
// INSERT and the SELECT still agreed.
//
// It deliberately knows nothing about HTTP. It returns workflow types and plain
// rows, never wire types, and plain errors, never errs codes — a store that
// picked HTTP statuses would be a store only one caller could use. Encore
// forbids a non-service package from declaring or naming an infrastructure
// resource (E1814: "Infrastructure resources can only be referenced within
// services"), so the database is handed in by whichever service constructed the
// Store. That is why billing still declares the database and owns the
// migrations: the schema lives with a service, the queries live here.
package billstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"encore.app/workflow"
	"encore.dev/storage/sqldb"
)

// Projected statuses, spelled with the workflow's own vocabulary so that the
// service writing this column and the service filtering on it cannot drift
// apart. The transient StatusClosing is deliberately not projected: a bill whose
// charge is still running reads as open, and the row moves to closed only when
// the invoice is final.
const (
	StatusOpen   = string(workflow.StatusOpen)
	StatusClosed = string(workflow.StatusClosed)
)

// Store reads and writes the bills projection.
//
// The database arrives from the caller rather than being declared here; see the
// package comment for why Encore requires that.
type Store struct{ db *sqldb.Database }

// New returns a Store over the given database.
func New(db *sqldb.Database) *Store { return &Store{db: db} }

// Row is one bill as the projection holds it.
//
// It is deliberately the shape of the table rather than the shape of any
// response: the API maps it into its own summary type, which is what keeps the
// column list and the wire contract free to change independently.
type Row struct {
	ID              string
	CustomerID      string
	Currency        string
	Period          string
	Status          string
	OpenedAt        time.Time
	ClosedAt        *time.Time
	TotalMinorUnits int64
}

// Query is a listing filter. Every field is optional: an empty string means
// "unfiltered on this column", which is what lets one statement serve every
// combination without assembling SQL by hand.
type Query struct {
	// Status is StatusOpen, StatusClosed, or empty for both.
	Status string
	// CustomerID restricts the listing to one customer.
	CustomerID string
	// FromMonth and ToMonth bound the period inclusively, as YYYY-MM. Zero-padded
	// months order correctly as strings, so the bounds compare without being
	// parsed into dates.
	FromMonth, ToMonth string
	// Limit is the page size.
	Limit int
}

// Cursor is a keyset position in a listing: the sort key of the last row already
// returned. Keyset rather than an offset, so a bill opened mid-listing cannot
// shift the page boundary and make a row appear twice or not at all.
//
// Its zero value means the start of the listing.
type Cursor struct {
	OpenedAt time.Time
	ID       string
}

// IsZero reports whether the cursor is the start of the listing.
func (c Cursor) IsZero() bool { return c.ID == "" }

// Upsert writes a bill into the projection.
//
// charge is nil for the write that announces an open bill and set for the one
// that seals the invoice; its presence is the whole difference between them.
//
// The write is an idempotent upsert of the entire row rather than a delta,
// because its only caller is a Temporal activity and activities are
// at-least-once.
func (s *Store) Upsert(ctx context.Context, bill workflow.BillState, charge *workflow.ChargeResult) error {
	status := StatusOpen
	var (
		closedAt    *time.Time
		closeReason string
		invoiceJSON []byte
	)
	if charge != nil {
		status = StatusClosed
		closedAt = bill.ClosedAt
		closeReason = string(bill.CloseReason)

		encoded, err := json.Marshal(workflow.Invoice{Bill: bill, Charge: *charge})
		if err != nil {
			return fmt.Errorf("encode invoice: %w", err)
		}
		invoiceJSON = encoded
	}

	// Two guards decide whether the write lands, and they refuse different things.
	//
	// The first stops a late retry of the open write from reverting a bill that
	// has since closed. Activity attempts can overlap, and a projection that can
	// go backwards is worse than one that lags. A sealed write is exempt because
	// it is the write that repairs a row, and it necessarily arrives at a row
	// that is already closed.
	//
	// The second makes the invoice column write-once. A sealed invoice is
	// immutable, and this is the only place that fact can be enforced against
	// every writer: an id whose run was terminated after its invoice committed is
	// one Temporal will happily let a second bill reuse, and that second bill's
	// close would otherwise overwrite an invoice that has already been charged.
	// The equality arm is what keeps the activity's at-least-once contract — a
	// retry of the same seal carries the same invoice and must still land — so
	// only a *different* invoice under an id that already has one is refused.
	//
	// The SET list carries every column a *later run under the same id* can
	// legitimately change, and no more. customer_id, currency, period and
	// period_start are all derived from the bill id, so a row keyed on that id
	// can never disagree with them and re-assigning them would be noise.
	// opened_at is the one that genuinely differs: when a run dies unsealed and
	// the month is created again, the replacement bill opened at its own moment,
	// not the dead one's — and opened_at is both the listing's sort key and half
	// the keyset cursor, so leaving it stale sorts the live bill by a timestamp
	// belonging to a bill that no longer exists.
	//
	// It moves forward only, because the two guards above do not cover it. A
	// terminated run's open write can still be in flight when its replacement's
	// lands, and it arrives at a row that is open and uninvoiced — so both guards
	// admit it, and a plain assignment would hand the sort key back to the dead
	// run. GREATEST is the same "a projection that can go backwards is worse than
	// one that lags" rule the first guard states, applied to the one column that
	// escapes it. A replacement can never open earlier than the run it replaces,
	// so the smaller value is never the right one.
	var written string
	err := s.db.QueryRow(ctx, `
		INSERT INTO bills (
			id, customer_id, currency, period, status,
			period_start, period_end, opened_at, closed_at, close_reason,
			total_minor_units, invoice, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
		ON CONFLICT (id) DO UPDATE SET
			status            = EXCLUDED.status,
			period_end        = EXCLUDED.period_end,
			opened_at         = GREATEST(bills.opened_at, EXCLUDED.opened_at),
			closed_at         = EXCLUDED.closed_at,
			close_reason      = EXCLUDED.close_reason,
			total_minor_units = EXCLUDED.total_minor_units,
			invoice           = COALESCE(EXCLUDED.invoice, bills.invoice),
			updated_at        = now()
		WHERE (bills.status <> $13 OR EXCLUDED.invoice IS NOT NULL)
		  AND (bills.invoice IS NULL OR bills.invoice = EXCLUDED.invoice)
		RETURNING id
	`,
		bill.BillID, bill.CustomerID, string(bill.Currency),
		bill.PeriodStart.UTC().Format(workflow.PeriodLayout), status,
		bill.PeriodStart, bill.PeriodEnd, bill.OpenedAt, closedAt, closeReason,
		bill.Total.Amount, invoiceJSON, StatusClosed,
	).Scan(&written)

	switch {
	case errors.Is(err, sqldb.ErrNoRows):
		// A guard refused the write, and which one decides whether that is
		// routine or an emergency.
		//
		// For the open write it is routine: a retry that lost a race with the
		// close is exactly what the first guard is for, and reporting it would
		// make the activity retry something that is already correct.
		//
		// For a sealed write it is not. Reaching here means this bill produced an
		// invoice that disagrees with one already stored under its id, which
		// means the month was billed twice. Returning an error parks the workflow
		// in `closing` — the persist activity retries without limit — so the bill
		// stays visibly stuck instead of quietly replacing a charged invoice with
		// a second one. That is the same trade the retry policy makes everywhere
		// else here: a stuck bill someone will find beats a silent loss.
		if charge != nil {
			return fmt.Errorf(
				"refusing to overwrite the sealed invoice for bill %s: an invoice is already "+
					"stored under this id and a sealed invoice is immutable", bill.BillID)
		}
		return nil

	case err != nil:
		return fmt.Errorf("upsert bill %s: %w", bill.BillID, err)
	}
	return nil
}

// Invoice returns the sealed invoice for a closed bill.
//
// This is the path that makes a closed bill readable for as long as the business
// needs it rather than for as long as Temporal keeps the history. found is false
// for a bill that is open or that this projection has never seen, which is the
// caller's cue to ask Temporal instead.
func (s *Store) Invoice(ctx context.Context, billID string) (inv workflow.Invoice, found bool, err error) {
	var encoded []byte
	scanErr := s.db.QueryRow(ctx, `
		SELECT invoice FROM bills
		WHERE id = $1 AND status = $2 AND invoice IS NOT NULL
	`, billID, StatusClosed).Scan(&encoded)

	switch {
	case errors.Is(scanErr, sqldb.ErrNoRows):
		return workflow.Invoice{}, false, nil
	case scanErr != nil:
		return workflow.Invoice{}, false, fmt.Errorf("read stored invoice %s: %w", billID, scanErr)
	}

	var stored workflow.Invoice
	if err := json.Unmarshal(encoded, &stored); err != nil {
		return workflow.Invoice{}, false, fmt.Errorf("decode stored invoice %s: %w", billID, err)
	}
	return stored, true, nil
}

// List reads one page of the projection, newest first, and returns the cursor
// for the next page — zero when this was the last one.
//
// Every filter runs in SQL, so a page is exactly a page: the caller no longer
// walks several Temporal pages hoping to fill one, and the page size is a
// promise rather than an approximation.
func (s *Store) List(ctx context.Context, q Query, after Cursor) ([]Row, Cursor, error) {
	// One row beyond the page, to learn whether there is a next page without
	// handing out a cursor that leads to an empty one.
	rows, err := s.db.Query(ctx, `
		SELECT id, customer_id, currency, period, status, opened_at, closed_at, total_minor_units
		FROM bills
		WHERE ($1 = '' OR status = $1)
		  AND ($2 = '' OR customer_id = $2)
		  AND ($3 = '' OR period >= $3)
		  AND ($4 = '' OR period <= $4)
		  AND ($5 = '' OR (opened_at, id) < ($6::timestamptz, $5::text))
		ORDER BY opened_at DESC, id DESC
		LIMIT $7
	`,
		q.Status, q.CustomerID, q.FromMonth, q.ToMonth,
		after.ID, after.OpenedAt, q.Limit+1,
	)
	if err != nil {
		return nil, Cursor{}, fmt.Errorf("list bills: %w", err)
	}
	defer rows.Close()

	out := make([]Row, 0, q.Limit)
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.ID, &r.CustomerID, &r.Currency, &r.Period,
			&r.Status, &r.OpenedAt, &r.ClosedAt, &r.TotalMinorUnits); err != nil {
			return nil, Cursor{}, fmt.Errorf("read bill row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, Cursor{}, fmt.Errorf("list bills: %w", err)
	}

	if len(out) <= q.Limit {
		return out, Cursor{}, nil
	}
	out = out[:q.Limit]
	last := out[len(out)-1]
	return out, Cursor{OpenedAt: last.OpenedAt, ID: last.ID}, nil
}
