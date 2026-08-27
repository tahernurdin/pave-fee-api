package billing

import (
	"context"
	"encoding/base64"
	"strconv"
	"strings"
	"time"

	"encore.app/billstore"
	"encore.dev/beta/errs"
	"encore.dev/storage/sqldb"
)

// billsDB is the projection of Temporal's state, not a second source of truth.
//
// Temporal remains the system of record: bills are created by starting a
// workflow, changed only by signalling one, and an open bill's live figures
// still come from its query handler. This database holds what a workflow has
// told it, written by the workflow itself through the PersistBill activity —
// which runs in the billingworker service, since that is where activities
// execute. This service only reads it.
//
// The database is declared here, with its migrations, because this is the
// service that owns the schema; billingworker reaches it through
// sqldb.Named("billing"). The queries themselves live in the billstore package,
// which both services hand this database to — Encore does not allow a package
// outside a service to name an infrastructure resource, so the declaration
// cannot move there with them.
//
// It exists for one reason: a completed workflow's history is deleted when the
// namespace's retention period lapses — a day on the dev server, at most 90
// days on Temporal Cloud — and an invoice has to outlive that by years. It also
// gives listings a real query engine instead of Temporal's visibility index.
var billsDB = sqldb.NewDatabase("billing", sqldb.DatabaseConfig{
	Migrations: "./migrations",
})

// store is this service's read access to the projection. billingworker builds
// its own over the same table for the one write path.
var store = billstore.New(billsDB)

// listCursor is the API's name for a keyset position in the listing. It is the
// store's cursor type, not a copy: the page token this service hands out encodes
// exactly the position the next query resumes from.
type listCursor = billstore.Cursor

// storedInvoice returns the sealed invoice for a closed bill, in wire form.
//
// found is false for a bill that is open or that the projection has never seen,
// which is the caller's cue to ask Temporal instead. The store deals in workflow
// types and plain errors; turning those into the API's invoice and into an HTTP
// status is this layer's job.
func storedInvoice(ctx context.Context, billID string) (Invoice, bool, error) {
	stored, found, err := store.Invoice(ctx, billID)
	if err != nil {
		return Invoice{}, false, errs.WrapCode(err, errs.Internal, "could not read the stored invoice")
	}
	if !found {
		return Invoice{}, false, nil
	}
	return Invoice{Bill: toBill(stored.Bill), Charge: toCharge(stored.Charge)}, true, nil
}

// listBills reads one page of the projection, newest first, and returns the
// cursor for the next page — zero when this was the last one.
func listBills(ctx context.Context, q ListQuery, after listCursor) ([]BillSummary, listCursor, error) {
	rows, next, err := store.List(ctx, billstore.Query{
		Status:     string(q.Status),
		CustomerID: q.CustomerID,
		FromMonth:  q.Months.From,
		ToMonth:    q.Months.To,
		Limit:      q.PageSize,
	}, after)
	if err != nil {
		return nil, listCursor{}, errs.WrapCode(err, errs.Internal, "could not list bills")
	}

	bills := make([]BillSummary, 0, len(rows))
	for _, r := range rows {
		bills = append(bills, toBillSummary(r))
	}
	return bills, next, nil
}

// toBillSummary renders a projection row as the list view of a bill.
//
// The timestamps are forced to UTC. Postgres hands back a timestamptz in the
// session's timezone, so without this a listing reports the same instants as
// GET /bills/:id but spelled with a local offset — one API, two clock
// conventions, and a diff between the two responses that is pure noise.
func toBillSummary(r billstore.Row) BillSummary {
	b := BillSummary{
		ID:         r.ID,
		CustomerID: r.CustomerID,
		Currency:   r.Currency,
		Period:     r.Period,
		Status:     r.Status,
		StartedAt:  r.OpenedAt.UTC(),
		ClosedAt:   utcOrNil(r.ClosedAt),
	}

	// Only a closed bill's total is a fact. An open bill's items live in its
	// workflow, and the projection does not learn the running total until the
	// bill seals; reporting the zero the row still holds would be worse than
	// reporting nothing.
	if r.Status == billstore.StatusClosed {
		b.Total = &Amount{
			MinorUnits: r.TotalMinorUnits,
			Display:    moneyDisplay(r.TotalMinorUnits, r.Currency),
			Currency:   r.Currency,
		}
	}
	return b
}

// utcOrNil normalises an optional timestamp to UTC, leaving an absent one
// absent. A closed_at that is NULL means the bill is still open, which is a
// different fact from a zero time.
func utcOrNil(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	utc := t.UTC()
	return &utc
}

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
