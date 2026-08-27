package billing

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"encore.app/billing/workflow"
	"encore.dev/beta/errs"
	"encore.dev/storage/sqldb"
)

// billsDB is the projection of Temporal's state, not a second source of truth.
//
// Temporal remains the system of record: bills are created by starting a
// workflow, changed only by signalling one, and an open bill's live figures
// still come from its query handler. This database holds what a workflow has
// told it, written by the workflow itself through the PersistBill activity.
//
// It exists for one reason: a completed workflow's history is deleted when the
// namespace's retention period lapses — a day on the dev server, at most 90
// days on Temporal Cloud — and an invoice has to outlive that by years. It also
// gives listings a real query engine instead of Temporal's visibility index.
var billsDB = sqldb.NewDatabase("billing", sqldb.DatabaseConfig{
	Migrations: "./migrations",
})

// Projected statuses. The workflow's transient "closing" state is deliberately
// not one of them: a bill whose charge is still running reads as open, and the
// row moves to closed only when the invoice is final.
const (
	statusOpen   = "open"
	statusClosed = "closed"
)

// PersistBill upserts a bill into the projection.
//
// It is a Temporal activity, registered under workflow.PersistBillActivity and
// called only from BillWorkflow. Activities are at-least-once, so it is written
// as an idempotent upsert of the whole row rather than as a delta.
//
// It lives here rather than in the workflow package because it touches the
// database, and the workflow package deliberately imports nothing from Encore.
func PersistBill(ctx context.Context, req workflow.PersistBillRequest) error {
	bill := req.Bill
	if bill.BillID == "" {
		return errors.New("persist bill: bill_id is required")
	}

	// The presence of a charge is what distinguishes the two writes: the one
	// that announces an open bill, and the one that seals the invoice.
	status := statusOpen
	var (
		closedAt    *time.Time
		closeReason string
		invoiceJSON []byte
	)
	if req.Charge != nil {
		status = statusClosed
		closedAt = bill.ClosedAt
		closeReason = string(bill.CloseReason)

		encoded, err := json.Marshal(workflow.Invoice{Bill: bill, Charge: *req.Charge})
		if err != nil {
			return fmt.Errorf("persist bill %s: encode invoice: %w", bill.BillID, err)
		}
		invoiceJSON = encoded
	}

	// The ON CONFLICT guard stops a late retry of the open write from reverting
	// a bill that has since closed. Activity attempts can overlap, and a
	// projection that can go backwards is worse than one that lags.
	_, err := billsDB.Exec(ctx, `
		INSERT INTO bills (
			id, customer_id, currency, period, status,
			period_start, period_end, opened_at, closed_at, close_reason,
			total_minor_units, invoice, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
		ON CONFLICT (id) DO UPDATE SET
			status            = EXCLUDED.status,
			period_end        = EXCLUDED.period_end,
			closed_at         = EXCLUDED.closed_at,
			close_reason      = EXCLUDED.close_reason,
			total_minor_units = EXCLUDED.total_minor_units,
			invoice           = COALESCE(EXCLUDED.invoice, bills.invoice),
			updated_at        = now()
		WHERE bills.status <> $13 OR EXCLUDED.invoice IS NOT NULL
	`,
		bill.BillID, bill.CustomerID, string(bill.Currency),
		bill.PeriodStart.UTC().Format(periodLayout), status,
		bill.PeriodStart, bill.PeriodEnd, bill.OpenedAt, closedAt, closeReason,
		bill.Total.Amount, invoiceJSON, statusClosed,
	)
	if err != nil {
		return fmt.Errorf("persist bill %s: %w", bill.BillID, err)
	}
	return nil
}

// storedInvoice returns the sealed invoice for a closed bill.
//
// This is the path that makes a closed bill readable for as long as the
// business needs it rather than for as long as Temporal keeps the history.
// found is false for a bill that is open or that this projection has never
// seen, which is the caller's cue to ask Temporal instead.
func storedInvoice(ctx context.Context, billID string) (inv Invoice, found bool, err error) {
	var encoded []byte
	scanErr := billsDB.QueryRow(ctx, `
		SELECT invoice FROM bills
		WHERE id = $1 AND status = $2 AND invoice IS NOT NULL
	`, billID, statusClosed).Scan(&encoded)

	switch {
	case errors.Is(scanErr, sqldb.ErrNoRows):
		return Invoice{}, false, nil
	case scanErr != nil:
		return Invoice{}, false, errs.WrapCode(scanErr, errs.Internal, "could not read the stored invoice")
	}

	var stored workflow.Invoice
	if err := json.Unmarshal(encoded, &stored); err != nil {
		return Invoice{}, false, errs.WrapCode(err, errs.Internal, "could not decode the stored invoice")
	}
	return Invoice{Bill: toBill(stored.Bill), Charge: toCharge(stored.Charge)}, true, nil
}

// listBills reads one page of the projection, newest first.
//
// Every filter runs in SQL, so a page is exactly a page: the endpoint no longer
// walks several Temporal pages hoping to fill one, and page_size is a promise
// rather than an approximation.
func listBills(ctx context.Context, q ListQuery, after listCursor) ([]BillSummary, listCursor, error) {
	// One row beyond the page, to learn whether there is a next page without
	// handing out a cursor that leads to an empty one.
	rows, err := billsDB.Query(ctx, `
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
		string(q.Status), q.CustomerID, q.Months.From, q.Months.To,
		after.ID, after.OpenedAt, q.PageSize+1,
	)
	if err != nil {
		return nil, listCursor{}, errs.WrapCode(err, errs.Internal, "could not list bills")
	}
	defer rows.Close()

	bills := make([]BillSummary, 0, q.PageSize)
	for rows.Next() {
		var (
			b        BillSummary
			openedAt time.Time
			total    int64
		)
		if err := rows.Scan(&b.ID, &b.CustomerID, &b.Currency, &b.Period,
			&b.Status, &openedAt, &b.ClosedAt, &total); err != nil {
			return nil, listCursor{}, errs.WrapCode(err, errs.Internal, "could not read a bill")
		}
		b.StartedAt = openedAt

		// Only a closed bill's total is a fact. An open bill's items live in its
		// workflow, and the projection does not learn the running total until
		// the bill seals; reporting the zero this row still holds would be worse
		// than reporting nothing.
		if b.Status == statusClosed {
			b.Total = &Amount{
				MinorUnits: total,
				Display:    moneyDisplay(total, b.Currency),
				Currency:   b.Currency,
			}
		}
		bills = append(bills, b)
	}
	if err := rows.Err(); err != nil {
		return nil, listCursor{}, errs.WrapCode(err, errs.Internal, "could not list bills")
	}

	if len(bills) <= q.PageSize {
		return bills, listCursor{}, nil
	}
	bills = bills[:q.PageSize]
	last := bills[len(bills)-1]
	return bills, listCursor{OpenedAt: last.StartedAt, ID: last.ID}, nil
}

// listCursor is a keyset position in the listing: the sort key of the last row
// already returned. Keyset rather than an offset, so a bill opened mid-listing
// cannot shift the page boundary and make a row appear twice or not at all.
//
// Its zero value means the start of the listing.
type listCursor struct {
	OpenedAt time.Time
	ID       string
}

// IsZero reports whether the cursor is the start of the listing.
func (c listCursor) IsZero() bool { return c.ID == "" }

// cursorSeparator splits the two halves of an encoded cursor. A bill id cannot
// contain it, because customerIDPattern excludes it.
const cursorSeparator = "|"

// encodePageToken renders a cursor as an opaque page token. Opaque because it
// is ours to change: a client that parses it is a client we have to keep
// compatible with.
func encodePageToken(c listCursor) string {
	if c.IsZero() {
		return ""
	}
	raw := strconv.FormatInt(c.OpenedAt.UTC().UnixNano(), 10) + cursorSeparator + c.ID
	return base64.URLEncoding.EncodeToString([]byte(raw))
}

// decodePageToken parses a page token back into a cursor. An empty token is the
// start of the listing rather than an error, so a client can pass through an
// absent next_page_token without special-casing it.
func decodePageToken(token string) (listCursor, error) {
	if token == "" {
		return listCursor{}, nil
	}

	malformed := errs.B().Code(errs.InvalidArgument).Msg("malformed page_token").Err()

	decoded, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return listCursor{}, malformed
	}
	nanos, id, ok := strings.Cut(string(decoded), cursorSeparator)
	if !ok || id == "" {
		return listCursor{}, malformed
	}
	unixNano, err := strconv.ParseInt(nanos, 10, 64)
	if err != nil {
		return listCursor{}, malformed
	}
	return listCursor{OpenedAt: time.Unix(0, unixNano).UTC(), ID: id}, nil
}
