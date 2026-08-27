package billstore

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"encore.app/money"
	"encore.app/workflow"
	"encore.dev/et"
	"encore.dev/storage/sqldb"
)

// Tests over a real Postgres, because the two things worth testing here are SQL
// rather than Go: the ON CONFLICT guard that decides whether a write lands, and
// the row-wise keyset comparison that decides where a page resumes. Neither has
// any Go branch to exercise — a fake would only re-assert the string literal
// this file is meant to be checking.
//
// Every test gets its own database from et.NewTestDatabase, cloned from the
// migrated schema and dropped when the test ends, so they run in parallel and no
// test can see another's rows.

// Fixed clocks. Whole seconds, because Postgres stores timestamptz to
// microsecond precision and a nanosecond that did not survive the round trip
// would make an equality assertion quietly lie.
var (
	augustStart = time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	openedAt    = time.Date(2026, 8, 3, 9, 15, 0, 0, time.UTC)
	closedAt    = time.Date(2026, 8, 31, 23, 59, 0, 0, time.UTC)
)

// newStore returns a Store over a database of its own.
func newStore(t *testing.T) (*Store, *sqldb.Database) {
	t.Helper()
	db, err := et.NewTestDatabase(context.Background(), "billing")
	if err != nil {
		t.Fatalf("new test database: %v", err)
	}
	return New(db), db
}

// billID mirrors the id the API builds — bill::customer::currency::period — so
// that ids in these tests sort the way real ones do. The store never parses an
// id, but the listing orders by it, and a tie-break over ids of the wrong shape
// would be a tie-break over the wrong thing.
func billID(customerID string, periodStart time.Time) string {
	return "bill::" + customerID + "::USD::" + periodStart.UTC().Format(workflow.PeriodLayout)
}

// openBill is the state the workflow persists the moment a bill is created: no
// items, a zero total, no close.
func openBill(customerID string, periodStart, at time.Time) workflow.BillState {
	return workflow.BillState{
		BillID:      billID(customerID, periodStart),
		CustomerID:  customerID,
		Currency:    money.USD,
		Status:      workflow.StatusOpen,
		PeriodStart: periodStart,
		PeriodEnd:   periodStart.AddDate(0, 1, 0),
		OpenedAt:    at,
		LineItems:   []workflow.LineItem{},
		Total:       money.Zero(money.USD),
	}
}

// sealed returns b as the workflow hands it over at close: one accrued item, a
// total, a reason and a closing timestamp.
func sealed(b workflow.BillState, total int64) workflow.BillState {
	b.Status = workflow.StatusClosed
	b.CloseReason = workflow.CloseReasonManual
	b.ClosedAt = &closedAt
	b.Total = money.Money{Amount: total, Currency: b.Currency}
	b.LineItems = []workflow.LineItem{{
		ID:          "item-1",
		Description: "API calls",
		Amount:      money.Money{Amount: total, Currency: b.Currency},
		AddedAt:     openedAt.Add(time.Hour),
	}}
	return b
}

// succeeded is the charge outcome on a bill that collected cleanly.
func succeeded(reference string) *workflow.ChargeResult {
	at := closedAt
	return &workflow.ChargeResult{
		Status:      workflow.ChargeSucceeded,
		Reference:   reference,
		AttemptedAt: &at,
	}
}

func mustUpsert(t *testing.T, s *Store, bill workflow.BillState, charge *workflow.ChargeResult) {
	t.Helper()
	if err := s.Upsert(context.Background(), bill, charge); err != nil {
		t.Fatalf("Upsert %s: %v", bill.BillID, err)
	}
}

// storedRow is the whole row, including the columns Row does not carry.
//
// Some of what the ON CONFLICT guard protects is invisible through the store's
// own reads: the close reason has no reader, and whether the row was written at
// all only shows in updated_at.
type storedRow struct {
	Status          string
	CloseReason     string
	ClosedAt        *time.Time
	TotalMinorUnits int64
	Period          string
	HasInvoice      bool
	UpdatedAt       time.Time
}

func readRow(t *testing.T, db *sqldb.Database, id string) storedRow {
	t.Helper()
	var r storedRow
	err := db.QueryRow(context.Background(), `
		SELECT status, close_reason, closed_at, total_minor_units, period,
		       invoice IS NOT NULL, updated_at
		FROM bills WHERE id = $1
	`, id).Scan(&r.Status, &r.CloseReason, &r.ClosedAt, &r.TotalMinorUnits,
		&r.Period, &r.HasInvoice, &r.UpdatedAt)
	if err != nil {
		t.Fatalf("read row %s: %v", id, err)
	}
	return r
}

// -- Upsert, and the guard that decides whether a write lands ----------------

func TestUpsertProjectsAnOpenBill(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)

	row := readRow(t, db, bill.BillID)
	if row.Status != StatusOpen {
		t.Errorf("status = %q, want %q", row.Status, StatusOpen)
	}
	if row.ClosedAt != nil {
		t.Errorf("closed_at = %v, want unset on an open bill", row.ClosedAt)
	}
	if row.CloseReason != "" {
		t.Errorf("close_reason = %q, want empty on an open bill", row.CloseReason)
	}
	if row.HasInvoice {
		t.Error("invoice is set, want NULL until the bill closes")
	}
}

// The open write is made by an activity, so Temporal may run it more than once.
// A repeat has to be a no-op on the row rather than a second row or an error.
func TestUpsertRepeatsTheOpenWriteHarmlessly(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, bill, nil)

	var rows int
	if err := db.QueryRow(context.Background(),
		`SELECT count(*) FROM bills WHERE id = $1`, bill.BillID).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != 1 {
		t.Errorf("rows = %d, want the upsert to have collapsed to 1", rows)
	}
	if got := readRow(t, db, bill.BillID).Status; got != StatusOpen {
		t.Errorf("status = %q, want %q", got, StatusOpen)
	}
}

// A month re-created after its run died unsealed takes over the row, opened_at
// included.
//
// This is the recovery path the reuse policy exists to allow: a bill terminated
// by an operator or by the history cap wrote no invoice, so the month can be
// opened again under the same id — and the same id means the same row. opened_at
// is the listing's sort key and half the keyset cursor, so a replacement left
// carrying the dead run's timestamp would sort by a moment belonging to a bill
// that no longer exists.
func TestUpsertRepairsOpenedAtWhenAMonthIsReopened(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	dead := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, dead, nil)

	// The operator terminates it and the month is created again, later the same
	// day. Same customer, same currency, same period, so the same id.
	reopened := openBill("cust_42", augustStart, openedAt.Add(6*time.Hour))
	mustUpsert(t, s, reopened, nil)

	var got time.Time
	if err := db.QueryRow(context.Background(),
		`SELECT opened_at FROM bills WHERE id = $1`, dead.BillID).Scan(&got); err != nil {
		t.Fatalf("read opened_at: %v", err)
	}
	if !got.Equal(reopened.OpenedAt) {
		t.Errorf("opened_at = %s, want the live run's %s, not the dead run's %s",
			got.UTC(), reopened.OpenedAt.UTC(), dead.OpenedAt.UTC())
	}
}

// A late write from a run that has already been replaced does not drag opened_at
// back with it.
//
// Termination does not reach into an activity already executing, so the dead
// run's open write can still land after its replacement's. It arrives at a row
// that is open and uninvoiced, which is what both guards on the write admit — so
// nothing but opened_at's own rule stops it handing the sort key back to a bill
// that no longer exists.
func TestUpsertKeepsOpenedAtFromAStaleWriteOfAReplacedRun(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	dead := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, dead, nil)

	// The replacement opens and writes first.
	reopened := openBill("cust_42", augustStart, openedAt.Add(6*time.Hour))
	mustUpsert(t, s, reopened, nil)

	// The dead run's in-flight open write finally commits, carrying the earlier
	// timestamp it was dispatched with.
	mustUpsert(t, s, dead, nil)

	var got time.Time
	if err := db.QueryRow(context.Background(),
		`SELECT opened_at FROM bills WHERE id = $1`, dead.BillID).Scan(&got); err != nil {
		t.Fatalf("read opened_at: %v", err)
	}
	if !got.Equal(reopened.OpenedAt) {
		t.Errorf("opened_at = %s, want the live run's %s: a stale write from the "+
			"replaced run moved the listing's sort key backwards",
			got.UTC(), reopened.OpenedAt.UTC())
	}
}

// The period column is derived from PeriodStart in UTC, by the same rule the
// API uses to build the bill id. They have to agree: the id carries a period,
// listings range-filter on this column, and a bill indexed under a month its own
// id does not name would be missing from exactly the listing that asks for it.
//
// A PeriodStart east of UTC is what tells the two rules apart — here it is
// September locally and August in UTC.
func TestUpsertIndexesThePeriodTheBillIDCarries(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	eastOfUTC := time.FixedZone("UTC+2", 2*60*60)
	localSeptember := time.Date(2026, 9, 1, 0, 30, 0, 0, eastOfUTC)

	bill := openBill("cust_42", localSeptember, openedAt)
	mustUpsert(t, s, bill, nil)

	const wantPeriod = "2026-08"
	if got := readRow(t, db, bill.BillID).Period; got != wantPeriod {
		t.Errorf("period = %q, want %q — the same month the bill id carries", got, wantPeriod)
	}
}

func TestUpsertSealsTheInvoice(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, sealed(bill, 2150), succeeded("ch_1"))

	row := readRow(t, db, bill.BillID)
	if row.Status != StatusClosed {
		t.Errorf("status = %q, want %q", row.Status, StatusClosed)
	}
	if row.TotalMinorUnits != 2150 {
		t.Errorf("total = %d, want 2150", row.TotalMinorUnits)
	}
	if row.CloseReason != string(workflow.CloseReasonManual) {
		t.Errorf("close_reason = %q, want %q", row.CloseReason, workflow.CloseReasonManual)
	}
	if row.ClosedAt == nil || !row.ClosedAt.Equal(closedAt) {
		t.Errorf("closed_at = %v, want %v", row.ClosedAt, closedAt)
	}
	if !row.HasInvoice {
		t.Error("invoice is NULL, want the sealed invoice stored")
	}
}

// The property the ON CONFLICT guard exists for, and the one nothing else in
// the app can catch.
//
// Activity attempts overlap: the open write can be retried after the bill has
// already closed, and it carries the figures the bill had at creation — status
// open, no close, a zero total. Without the guard that late attempt would win
// last-write-wins and revert a sealed bill to an empty open one, and the only
// symptom would be a customer's invoice disappearing from a listing.
//
// updated_at is the assertion that makes this exact. Every other column could
// match by luck; an unchanged updated_at means the row was not written at all.
func TestUpsertRefusesToReopenAClosedBill(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, sealed(bill, 2150), succeeded("ch_1"))

	before := readRow(t, db, bill.BillID)

	// The late retry of the open write, exactly as the activity would replay it.
	mustUpsert(t, s, bill, nil)

	after := readRow(t, db, bill.BillID)
	if after.Status != StatusClosed {
		t.Errorf("status = %q, want the bill still %q", after.Status, StatusClosed)
	}
	if after.TotalMinorUnits != 2150 {
		t.Errorf("total = %d, want the sealed 2150 rather than the open write's zero",
			after.TotalMinorUnits)
	}
	if after.CloseReason != before.CloseReason {
		t.Errorf("close_reason = %q, want the sealed %q", after.CloseReason, before.CloseReason)
	}
	if after.ClosedAt == nil || !after.ClosedAt.Equal(closedAt) {
		t.Errorf("closed_at = %v, want the sealed %v", after.ClosedAt, closedAt)
	}
	if !after.HasInvoice {
		t.Error("invoice is NULL, want the sealed invoice untouched")
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("updated_at moved from %v to %v: the row was written when the guard "+
			"should have refused the write outright", before.UpdatedAt, after.UpdatedAt)
	}
}

// The other arm of the guard's OR, and the reason it is not simply "never touch
// a closed row".
//
// The write that seals the invoice is retried like any other activity, and it
// arrives at a row that is already closed. It has to land: an activity is
// at-least-once, and a store that refused the second attempt would turn an
// ordinary retry into a workflow that can never finish.
func TestUpsertStillAppliesTheSealedWriteToAClosedBill(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, sealed(bill, 2150), succeeded("ch_1"))

	// The retry. A replayed activity carries the same input it did the first
	// time, so the invoice it presents is the one already stored.
	mustUpsert(t, s, sealed(bill, 2150), succeeded("ch_1"))

	if got := readRow(t, db, bill.BillID).TotalMinorUnits; got != 2150 {
		t.Errorf("total = %d, want the resent 2150: a sealed write must reach a closed row", got)
	}

	inv, found, err := s.Invoice(context.Background(), bill.BillID)
	if err != nil {
		t.Fatalf("Invoice: %v", err)
	}
	if !found {
		t.Fatal("Invoice not found after the sealed write was reapplied")
	}
	if inv.Charge.Reference != "ch_1" {
		t.Errorf("charge reference = %q, want the resent ch_1", inv.Charge.Reference)
	}
}

// A sealed invoice is immutable, and this is the only place that can be enforced
// against every writer.
//
// The create path no longer reads this table, and Temporal cannot tell a run
// terminated *after* its invoice committed from one terminated before: the row
// commits before the workflow completes, so both read as terminated and the
// reuse policy permits a second bill under the same id. That second bill closes
// with an invoice of its own, and without this guard it would overwrite one that
// has already been charged — the original gone, and no error anywhere.
//
// The refusal is an error rather than a silent no-op because the persist
// activity retries without limit: the second bill parks in `closing` and stays
// visibly stuck, which is the same trade made everywhere else here. A bill
// someone has to come and look at beats a charged invoice quietly replaced.
func TestUpsertRefusesToOverwriteASealedInvoice(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, sealed(bill, 2150), succeeded("ch_1"))

	before := readRow(t, db, bill.BillID)

	// A second run under the same id, closing with its own figures.
	err := s.Upsert(context.Background(), sealed(bill, 2400), succeeded("ch_2"))
	if err == nil {
		t.Fatal("Upsert accepted a second invoice for a bill that already has one")
	}
	if !strings.Contains(err.Error(), bill.BillID) {
		t.Errorf("error = %q, want it to name the bill it refused", err)
	}

	// The first invoice, untouched. updated_at is the exact assertion: every
	// other column could match by luck, but an unchanged updated_at means the
	// row was never written.
	after := readRow(t, db, bill.BillID)
	if after.TotalMinorUnits != 2150 {
		t.Errorf("total = %d, want the first invoice's 2150", after.TotalMinorUnits)
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("updated_at moved from %v to %v: the row was written when the guard "+
			"should have refused the write outright", before.UpdatedAt, after.UpdatedAt)
	}

	inv, found, err := s.Invoice(context.Background(), bill.BillID)
	if err != nil || !found {
		t.Fatalf("Invoice: %v (found %v)", err, found)
	}
	if inv.Charge.Reference != "ch_1" {
		t.Errorf("charge reference = %q, want the original ch_1 preserved", inv.Charge.Reference)
	}
}

// The COALESCE behind the guard, which is what keeps the invoice from being
// nulled by a write that does not carry one.
//
// Upsert cannot reach this state on its own today — the guard turns every open
// write to a closed row away before the SET list runs, and no other path leaves
// an open row holding an invoice. That is precisely why it is worth pinning: the
// COALESCE is the second line of defence, and a second line of defence with no
// test is indistinguishable from a leftover. The row is set up in SQL because
// nothing in the store can produce it.
func TestUpsertNeverDropsAnInvoiceItAlreadyHas(t *testing.T) {
	t.Parallel()
	s, db := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	if _, err := db.Exec(context.Background(), `
		INSERT INTO bills (id, customer_id, currency, period, status,
		                   period_start, period_end, opened_at, invoice)
		VALUES ($1, $2, 'USD', '2026-08', $3, $4, $5, $6, '{"bill":{}}'::jsonb)
	`, bill.BillID, bill.CustomerID, StatusOpen,
		bill.PeriodStart, bill.PeriodEnd, bill.OpenedAt); err != nil {
		t.Fatalf("seed an open row holding an invoice: %v", err)
	}

	// An open write, whose invoice parameter is NULL.
	mustUpsert(t, s, bill, nil)

	if !readRow(t, db, bill.BillID).HasInvoice {
		t.Error("invoice was nulled by a write that did not carry one, " +
			"want COALESCE to have kept the stored one")
	}
}

// -- Invoice ----------------------------------------------------------------

// found is false for a bill with no sealed invoice, which is the caller's cue to
// ask Temporal instead. Reporting an error, or a zero Invoice with found true,
// would both send it down the wrong branch.
func TestInvoiceIsAbsentUntilTheBillCloses(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	open := openBill("cust_42", augustStart, openedAt)
	mustUpsert(t, s, open, nil)

	for name, id := range map[string]string{
		"an open bill":                     open.BillID,
		"a bill this store has never seen": billID("cust_nobody", augustStart),
	} {
		t.Run(name, func(t *testing.T) {
			inv, found, err := s.Invoice(context.Background(), id)
			if err != nil {
				t.Fatalf("Invoice: %v", err)
			}
			if found {
				t.Errorf("found = true for %s, want false: %+v", name, inv)
			}
		})
	}
}

// The invoice is the reason this table outlives the workflow's history, so what
// comes back has to be what went in — line items included, not just the total
// the row denormalises.
func TestInvoiceRoundTripsTheSealedBill(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	bill := openBill("cust_42", augustStart, openedAt)
	final := sealed(bill, 2150)
	mustUpsert(t, s, bill, nil)
	mustUpsert(t, s, final, succeeded("ch_1"))

	inv, found, err := s.Invoice(context.Background(), bill.BillID)
	if err != nil {
		t.Fatalf("Invoice: %v", err)
	}
	if !found {
		t.Fatal("Invoice not found for a closed bill")
	}

	if inv.Bill.BillID != final.BillID || inv.Bill.CustomerID != final.CustomerID {
		t.Errorf("bill identity = %q/%q, want %q/%q",
			inv.Bill.BillID, inv.Bill.CustomerID, final.BillID, final.CustomerID)
	}
	if inv.Bill.Total != final.Total {
		t.Errorf("total = %+v, want %+v", inv.Bill.Total, final.Total)
	}
	if inv.Bill.Status != workflow.StatusClosed {
		t.Errorf("status = %q, want %q", inv.Bill.Status, workflow.StatusClosed)
	}
	if inv.Bill.ClosedAt == nil || !inv.Bill.ClosedAt.Equal(closedAt) {
		t.Errorf("closed_at = %v, want %v", inv.Bill.ClosedAt, closedAt)
	}
	if len(inv.Bill.LineItems) != len(final.LineItems) {
		t.Fatalf("line items = %d, want %d", len(inv.Bill.LineItems), len(final.LineItems))
	}
	if got, want := inv.Bill.LineItems[0], final.LineItems[0]; got.ID != want.ID ||
		got.Amount != want.Amount || !got.AddedAt.Equal(want.AddedAt) {
		t.Errorf("line item = %+v, want %+v", got, want)
	}
	if inv.Charge.Status != workflow.ChargeSucceeded || inv.Charge.Reference != "ch_1" {
		t.Errorf("charge = %+v, want a succeeded ch_1", inv.Charge)
	}
}

// -- List, and the keyset comparison that decides where a page resumes -------

// ids is the listing as the assertions read it.
func ids(rows []Row) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.ID)
	}
	return out
}

// pageThrough walks the whole listing and returns every id it saw, in order,
// with the number of pages it took.
//
// The page cap turns a cursor that fails to advance into a named failure rather
// than a test that never finishes.
func pageThrough(t *testing.T, s *Store, q Query) (seen []string, pages int) {
	t.Helper()

	var after Cursor
	for {
		rows, next, err := s.List(context.Background(), q, after)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		pages++
		seen = append(seen, ids(rows)...)

		if next.IsZero() {
			return seen, pages
		}
		if pages > 50 {
			t.Fatalf("cursor is not advancing: %d pages and still going, at %+v", pages, next)
		}
		after = next
	}
}

func TestListOrdersNewestFirstBreakingTiesByID(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	// cust_b and cust_c share an opened_at, so only the id can order them.
	tied := openedAt
	bills := []workflow.BillState{
		openBill("cust_a", augustStart, openedAt.Add(-time.Hour)),
		openBill("cust_b", augustStart, tied),
		openBill("cust_c", augustStart, tied),
		openBill("cust_d", augustStart, openedAt.Add(time.Hour)),
	}
	for _, b := range bills {
		mustUpsert(t, s, b, nil)
	}

	rows, next, err := s.List(context.Background(), Query{Limit: 10}, Cursor{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if !next.IsZero() {
		t.Errorf("next cursor = %+v, want zero: every row fit on the page", next)
	}

	want := []string{
		billID("cust_d", augustStart), // newest
		billID("cust_c", augustStart), // tied, higher id first
		billID("cust_b", augustStart),
		billID("cust_a", augustStart), // oldest
	}
	if got := ids(rows); !slices.Equal(got, want) {
		t.Errorf("listing = %v, want %v", got, want)
	}
}

// The row-wise comparison, tested where it is the only thing standing between a
// correct listing and a broken one: a run of bills that all share an opened_at.
//
// (opened_at, id) < (cursor.opened_at, cursor.id) compares the pair. The two
// obvious hand-written alternatives both fail here, in opposite directions:
// `opened_at < cursor` drops every remaining row of the tied run, so the listing
// ends early and bills vanish; `opened_at <= cursor` re-serves the rows already
// returned, so bills repeat forever. Paging one row at a time over a run of five
// is what tells all three apart.
func TestListPagesThroughBillsSharingAnOpenedAt(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	// One opened_at for all five. Ties are not exotic here: opened_at is the
	// workflow's clock, the column keeps microseconds, and bills opened together
	// in a backfill land on the same instant.
	customers := []string{"cust_01", "cust_02", "cust_03", "cust_04", "cust_05"}
	for _, c := range customers {
		mustUpsert(t, s, openBill(c, augustStart, openedAt), nil)
	}

	seen, pages := pageThrough(t, s, Query{Limit: 1})

	want := []string{
		billID("cust_05", augustStart),
		billID("cust_04", augustStart),
		billID("cust_03", augustStart),
		billID("cust_02", augustStart),
		billID("cust_01", augustStart),
	}
	if !slices.Equal(seen, want) {
		t.Errorf("listing = %v, want every bill exactly once, id-descending: %v", seen, want)
	}
	// Five rows one at a time, and no sixth request: the row read beyond the page
	// is what lets the last page carry the final row and end the listing at once.
	if pages != len(want) {
		t.Errorf("pages = %d, want %d", pages, len(want))
	}
}

// The reason List asks for one row beyond the page: a listing that ends exactly
// on a page boundary must say so, rather than hand out a cursor whose only
// purpose is to fetch nothing.
func TestListDoesNotHandOutACursorForAnEmptyPage(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	for i, c := range []string{"cust_a", "cust_b", "cust_c", "cust_d"} {
		mustUpsert(t, s, openBill(c, augustStart, openedAt.Add(time.Duration(i)*time.Minute)), nil)
	}

	t.Run("one full page and no more", func(t *testing.T) {
		rows, next, err := s.List(context.Background(), Query{Limit: 4}, Cursor{})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(rows) != 4 {
			t.Errorf("rows = %d, want all 4", len(rows))
		}
		if !next.IsZero() {
			t.Errorf("next cursor = %+v, want zero: there is no fifth bill", next)
		}
	})

	t.Run("two full pages and no more", func(t *testing.T) {
		seen, pages := pageThrough(t, s, Query{Limit: 2})
		if len(seen) != 4 {
			t.Errorf("saw %d bills, want 4: %v", len(seen), seen)
		}
		if pages != 2 {
			t.Errorf("pages = %d, want 2 with no empty third", pages)
		}
	})
}

// What keyset pagination buys over an offset, made testable: a bill opened while
// a client is midway through a listing shifts every offset by one, which either
// repeats a row or skips one. A cursor is a position in the data, so the new
// bill simply sits above it and the rest of the listing is undisturbed.
func TestListIsUndisturbedByABillOpenedMidListing(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	for i, c := range []string{"cust_a", "cust_b", "cust_c", "cust_d"} {
		mustUpsert(t, s, openBill(c, augustStart, openedAt.Add(time.Duration(i)*time.Minute)), nil)
	}

	q := Query{Limit: 2}
	first, next, err := s.List(context.Background(), q, Cursor{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if next.IsZero() {
		t.Fatal("next cursor is zero after the first of two pages")
	}

	// A bill opens between the two requests, newer than anything already listed.
	mustUpsert(t, s, openBill("cust_new", augustStart, openedAt.Add(time.Hour)), nil)

	second, _, err := s.List(context.Background(), q, next)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	seen := append(ids(first), ids(second)...)
	want := []string{
		billID("cust_d", augustStart),
		billID("cust_c", augustStart),
		billID("cust_b", augustStart),
		billID("cust_a", augustStart),
	}
	if !slices.Equal(seen, want) {
		t.Errorf("listing = %v, want the four bills that existed when it started, "+
			"each once: %v", seen, want)
	}
}

// The cursor and the filters have to hold at the same time. The rows the filter
// excludes still sit between the cursor and the next matching row, so a cursor
// that resumed on position alone — or a filter that were only applied to the
// first page — would show up here as a customer's bills going missing.
func TestListKeepsItsFiltersAcrossPages(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	// Two customers interleaved by opened_at, so every page boundary for cust_a
	// has a cust_b bill immediately below it.
	months := []time.Time{
		time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	}
	for i, month := range months {
		at := openedAt.Add(time.Duration(i) * time.Hour)
		mustUpsert(t, s, openBill("cust_b", month, at), nil)
		mustUpsert(t, s, openBill("cust_a", month, at.Add(time.Minute)), nil)
	}

	seen, _ := pageThrough(t, s, Query{CustomerID: "cust_a", Limit: 1})

	want := []string{
		billID("cust_a", months[2]),
		billID("cust_a", months[1]),
		billID("cust_a", months[0]),
	}
	if !slices.Equal(seen, want) {
		t.Errorf("listing = %v, want only cust_a's bills, newest first: %v", seen, want)
	}
}

// FromMonth and ToMonth bound the period inclusively, which is what lets a
// caller ask for a single month by naming it twice. They compare as strings,
// so this is also the test that the zero-padded YYYY-MM ordering holds.
func TestListBoundsThePeriodInclusively(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	months := []time.Time{
		time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC),
	}
	for i, month := range months {
		mustUpsert(t, s, openBill("cust_a", month, openedAt.Add(time.Duration(i)*time.Hour)), nil)
	}

	tests := map[string]struct {
		from, to string
		want     []string
	}{
		"both bounds": {"2026-05", "2026-06", []string{
			billID("cust_a", months[2]), billID("cust_a", months[1])}},
		"one month, named twice": {"2026-05", "2026-05", []string{
			billID("cust_a", months[1])}},
		"from only": {"2026-06", "", []string{
			billID("cust_a", months[3]), billID("cust_a", months[2])}},
		"to only": {"", "2026-05", []string{
			billID("cust_a", months[1]), billID("cust_a", months[0])}},
		"unbounded": {"", "", []string{
			billID("cust_a", months[3]), billID("cust_a", months[2]),
			billID("cust_a", months[1]), billID("cust_a", months[0])}},
		"a range with nothing in it": {"2026-08", "2026-09", nil},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rows, _, err := s.List(context.Background(),
				Query{FromMonth: tt.from, ToMonth: tt.to, Limit: 10}, Cursor{})
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if got := ids(rows); !slices.Equal(got, tt.want) {
				t.Errorf("listing = %v, want %v", got, tt.want)
			}
		})
	}
}

// An empty Status means both, which is what lets one statement serve every
// combination. The projected vocabulary is only open and closed — a bill whose
// charge is still running reads as open — so there is no third value to leak.
func TestListFiltersByStatus(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	open := openBill("cust_a", augustStart, openedAt)
	closing := openBill("cust_b", augustStart, openedAt.Add(time.Minute))
	done := openBill("cust_c", augustStart, openedAt.Add(2*time.Minute))

	mustUpsert(t, s, open, nil)
	mustUpsert(t, s, done, nil)
	mustUpsert(t, s, sealed(done, 2150), succeeded("ch_1"))

	// A bill mid-charge is persisted with the workflow's transient closing
	// status, and must project as open rather than as a status nobody filters on.
	closing.Status = workflow.StatusClosing
	mustUpsert(t, s, closing, nil)

	tests := map[string]struct {
		status string
		want   []string
	}{
		StatusOpen:   {StatusOpen, []string{closing.BillID, open.BillID}},
		StatusClosed: {StatusClosed, []string{done.BillID}},
		"both":       {"", []string{done.BillID, closing.BillID, open.BillID}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rows, _, err := s.List(context.Background(),
				Query{Status: tt.status, Limit: 10}, Cursor{})
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if got := ids(rows); !slices.Equal(got, tt.want) {
				t.Errorf("listing = %v, want %v", got, tt.want)
			}
		})
	}
}

// A closed bill's total rides on the row so a listing can show it without
// parsing the invoice JSON, and an open bill's is still zero because the
// projection does not learn the running total until the bill seals.
func TestListCarriesTheDenormalisedTotal(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)

	open := openBill("cust_a", augustStart, openedAt)
	done := openBill("cust_b", augustStart, openedAt.Add(time.Minute))
	mustUpsert(t, s, open, nil)
	mustUpsert(t, s, done, nil)
	mustUpsert(t, s, sealed(done, 2150), succeeded("ch_1"))

	rows, _, err := s.List(context.Background(), Query{Limit: 10}, Cursor{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}

	closedRow, openRow := rows[0], rows[1]
	if closedRow.ID != done.BillID {
		closedRow, openRow = openRow, closedRow
	}

	if closedRow.TotalMinorUnits != 2150 {
		t.Errorf("closed bill total = %d, want 2150", closedRow.TotalMinorUnits)
	}
	if closedRow.ClosedAt == nil || !closedRow.ClosedAt.Equal(closedAt) {
		t.Errorf("closed bill closed_at = %v, want %v", closedRow.ClosedAt, closedAt)
	}
	if openRow.ClosedAt != nil {
		t.Errorf("open bill closed_at = %v, want unset", openRow.ClosedAt)
	}
	if !openRow.OpenedAt.Equal(openedAt) {
		t.Errorf("open bill opened_at = %v, want the workflow's clock %v", openRow.OpenedAt, openedAt)
	}
	if openRow.Currency != string(money.USD) || openRow.Period != "2026-08" {
		t.Errorf("open bill = %s/%s, want USD/2026-08", openRow.Currency, openRow.Period)
	}
}
