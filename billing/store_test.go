package billing

import (
	"testing"
	"time"

	"encore.app/billstore"
)

// The mapping from a projection row to the list view. It is a pure function, so
// these need neither a database nor a Temporal server — what they pin is the two
// decisions the mapping makes that a reader would otherwise have to infer from
// the JSON.

// A listing reports the same clock as GET /bills/:id.
//
// Postgres hands a timestamptz back in the session's timezone, so without the
// normalisation a listing spells its instants with a local offset while every
// other timestamp in the API is UTC. Same moment, two conventions, and a diff
// between the two endpoints' answers about one bill that is pure noise.
func TestBillSummaryReportsTimestampsInUTC(t *testing.T) {
	t.Parallel()

	tbilisi := time.FixedZone("+04", 4*60*60)
	opened := time.Date(2026, 8, 3, 9, 15, 0, 0, time.UTC).In(tbilisi)
	closed := time.Date(2026, 8, 31, 23, 59, 0, 0, time.UTC).In(tbilisi)

	got := toBillSummary(billstore.Row{
		ID:              testBillID,
		CustomerID:      "cust_42",
		Currency:        "USD",
		Period:          "2026-08",
		Status:          billstore.StatusClosed,
		OpenedAt:        opened,
		ClosedAt:        &closed,
		TotalMinorUnits: 2150,
	})

	if loc := got.StartedAt.Location(); loc != time.UTC {
		t.Errorf("started_at is in %s, want UTC: %s", loc, got.StartedAt)
	}
	if got.ClosedAt == nil {
		t.Fatal("closed_at is absent on a closed bill")
	}
	if loc := got.ClosedAt.Location(); loc != time.UTC {
		t.Errorf("closed_at is in %s, want UTC: %s", loc, got.ClosedAt)
	}

	// Normalised, not shifted: the same instant, spelled the way the rest of the
	// API spells it.
	if !got.StartedAt.Equal(opened) || !got.ClosedAt.Equal(closed) {
		t.Errorf("timestamps = %s / %s, want the same instants as %s / %s",
			got.StartedAt, got.ClosedAt, opened, closed)
	}
}

// An open bill carries neither a total nor a close.
//
// The projection learns the running total only when the bill seals, so the row
// still holds a zero — and reporting that zero as though it were the figure a
// customer owes would be worse than reporting nothing. Absent is honest; stale
// is not.
func TestBillSummaryOmitsTheTotalOfAnOpenBill(t *testing.T) {
	t.Parallel()

	got := toBillSummary(billstore.Row{
		ID:              testBillID,
		CustomerID:      "cust_42",
		Currency:        "USD",
		Period:          "2026-08",
		Status:          billstore.StatusOpen,
		OpenedAt:        time.Date(2026, 8, 3, 9, 15, 0, 0, time.UTC),
		TotalMinorUnits: 0,
	})

	if got.Total != nil {
		t.Errorf("total = %+v, want none while the bill is open", got.Total)
	}
	if got.ClosedAt != nil {
		t.Errorf("closed_at = %v, want none while the bill is open", got.ClosedAt)
	}
}
