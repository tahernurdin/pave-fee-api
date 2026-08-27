package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"encore.app/billing/money"
)

// These tests run entirely inside Temporal's in-memory test environment: no
// Temporal server, no Encore service, no network. The mock clock means a
// month-long durable timer fires instantly.

const (
	testBillID     = "bill::cust_42::USD::2026-01"
	testCustomerID = "cust_42"
)

var (
	testPeriodStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	testPeriodEnd   = time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
)

func newTestEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(BillWorkflow)
	env.RegisterActivity(ChargeBill)

	// The projection activity is implemented in the service package, which this
	// one deliberately cannot import. Registering a stub under the same name is
	// what lets the workflow be tested with no database and no Encore runtime —
	// the same reason it is called by name in the first place.
	env.RegisterActivityWithOptions(
		func(context.Context, PersistBillRequest) error { return nil },
		activity.RegisterOptions{Name: PersistBillActivity},
	)

	env.SetStartTime(testPeriodStart)
	return env
}

// persistWith replaces the projection stub with fn. It must be called before
// any activity is mocked: the test environment refuses a registration that
// follows an OnActivity call.
func persistWith(env *testsuite.TestWorkflowEnvironment, fn func(PersistBillRequest) error) {
	env.RegisterActivityWithOptions(
		func(_ context.Context, req PersistBillRequest) error { return fn(req) },
		activity.RegisterOptions{Name: PersistBillActivity},
	)
}

// persisted records the projection writes the workflow makes, in order.
func persisted(env *testsuite.TestWorkflowEnvironment) *[]PersistBillRequest {
	var writes []PersistBillRequest
	persistWith(env, func(req PersistBillRequest) error {
		writes = append(writes, req)
		return nil
	})
	return &writes
}

func testInput(currency money.Currency) BillInput {
	return BillInput{
		BillID:      testBillID,
		CustomerID:  testCustomerID,
		Currency:    currency,
		PeriodStart: testPeriodStart,
		PeriodEnd:   testPeriodEnd,
	}
}

func usd(minorUnits int64) money.Money {
	return money.Money{Amount: minorUnits, Currency: money.USD}
}

func gel(minorUnits int64) money.Money {
	return money.Money{Amount: minorUnits, Currency: money.GEL}
}

// signalAt schedules a signal on the test environment's mock clock.
func signalAt(env *testsuite.TestWorkflowEnvironment, after time.Duration, name string, payload any) {
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(name, payload)
	}, after)
}

// expectCharge mocks ChargeBill to succeed, capturing the request it was given.
func expectCharge(env *testsuite.TestWorkflowEnvironment, captured *ChargeRequest) {
	env.OnActivity(ChargeBill, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req ChargeRequest) (*ChargeReceipt, error) {
			*captured = req
			return &ChargeReceipt{Reference: "ch_test"}, nil
		})
}

func completedInvoice(t *testing.T, env *testsuite.TestWorkflowEnvironment) Invoice {
	t.Helper()

	require.True(t, env.IsWorkflowCompleted(), "workflow did not complete")
	require.NoError(t, env.GetWorkflowError())

	var inv Invoice
	require.NoError(t, env.GetWorkflowResult(&inv))
	return inv
}

// Requirements 2, 3a and 3b: items accrue, and closing yields the total being
// charged along with every line item being charged.
func TestBillWorkflow_AccruesItemsAndClosesWithFullInvoice(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	items := []AddLineItemRequest{
		{ID: "item-1", Description: "API calls", Amount: usd(1999)},
		{ID: "item-2", Description: "Storage", Amount: usd(250)},
		{ID: "item-3", Description: "Loyalty credit", Amount: usd(-99)},
	}
	for i, item := range items {
		signalAt(env, time.Duration(i+1)*time.Hour, AddLineItemSignal, item)
	}
	signalAt(env, 4*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, StatusClosed, inv.Bill.Status)
	require.Equal(t, CloseReasonManual, inv.Bill.CloseReason)
	require.NotNil(t, inv.Bill.ClosedAt)

	// 3a: the total being charged. 1999 + 250 - 99.
	require.Equal(t, usd(2150), inv.Bill.Total)

	// 3b: every line item being charged, in accrual order.
	require.Len(t, inv.Bill.LineItems, 3)
	for i, want := range items {
		got := inv.Bill.LineItems[i]
		require.Equal(t, want.ID, got.ID)
		require.Equal(t, want.Description, got.Description)
		require.Equal(t, want.Amount, got.Amount)
		require.False(t, got.AddedAt.IsZero(), "AddedAt should be set from workflow time")
	}

	// The charge activity saw the sealed bill, not a stale snapshot.
	require.Equal(t, testBillID, charged.BillID)
	require.Equal(t, testCustomerID, charged.CustomerID)
	require.Equal(t, usd(2150), charged.Total)
	require.Equal(t, 3, charged.ItemCount)

	require.Equal(t, ChargeSucceeded, inv.Charge.Status)
	require.Equal(t, "ch_test", inv.Charge.Reference)
	require.NotNil(t, inv.Charge.AttemptedAt)

	env.AssertExpectations(t)
}

// Requirement 5: an open bill can be queried, and reports its running total.
func TestBillWorkflow_QueryReportsRunningTotalWhileOpen(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-2", Description: "Storage", Amount: usd(250)})

	var midFlight BillState
	env.RegisterDelayedCallback(func() {
		encoded, err := env.QueryWorkflow(GetBillQuery)
		require.NoError(t, err)
		require.NoError(t, encoded.Get(&midFlight))
	}, 3*time.Hour)

	signalAt(env, 4*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	completedInvoice(t, env)

	require.Equal(t, StatusOpen, midFlight.Status)
	require.Equal(t, money.USD, midFlight.Currency)
	require.Equal(t, usd(2249), midFlight.Total)
	require.Len(t, midFlight.LineItems, 2)
	require.Nil(t, midFlight.ClosedAt)
}

// Signal delivery is at-least-once, so the same add can arrive twice. The
// idempotency key must collapse it to one line item.
func TestBillWorkflow_DedupesRepeatedLineItemID(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	item := AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)}
	signalAt(env, 1*time.Hour, AddLineItemSignal, item)
	signalAt(env, 2*time.Hour, AddLineItemSignal, item)
	// Same ID, different amount: still a duplicate, and must not be re-added.
	signalAt(env, 3*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls (retry)", Amount: usd(5000)})
	signalAt(env, 4*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Len(t, inv.Bill.LineItems, 1)
	require.Equal(t, usd(1999), inv.Bill.Total)
	require.Equal(t, "API calls", inv.Bill.LineItems[0].Description)
}

// Requirement 6: a bill is denominated in one currency, and an item in another
// currency is not silently converted or silently added.
func TestBillWorkflow_DropsCurrencyMismatchedItem(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-usd", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-gel", Description: "Tbilisi surcharge", Amount: gel(500)})
	signalAt(env, 3*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Len(t, inv.Bill.LineItems, 1)
	require.Equal(t, "item-usd", inv.Bill.LineItems[0].ID)
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// An add without an idempotency key cannot be deduped, so it is refused rather
// than accepted on a best-effort basis.
func TestBillWorkflow_RejectsLineItemWithoutID(t *testing.T) {
	env := newTestEnv(t)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{Description: "mystery fee", Amount: usd(1000)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Empty(t, inv.Bill.LineItems)
	require.True(t, inv.Bill.Total.IsZero())
}

// The end of the billing period can arrive from time itself: the durable timer
// closes the bill with reason period_end and no external signal.
func TestBillWorkflow_TimerClosesBillAtPeriodEnd(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 24*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, CloseReasonPeriodEnd, inv.Bill.CloseReason)
	require.Equal(t, StatusClosed, inv.Bill.Status)
	require.Equal(t, usd(1999), inv.Bill.Total)
	require.NotNil(t, inv.Bill.ClosedAt)
	require.Equal(t, testPeriodEnd, inv.Bill.ClosedAt.UTC())
}

// Requirement 4, the in-workflow layer: a bill whose period has already ended
// closes immediately, and line items buffered on the signal channel are drained
// and rejected rather than accrued onto a sealed bill.
func TestBillWorkflow_RejectsItemsBufferedOnAnAlreadyEndedPeriod(t *testing.T) {
	env := newTestEnv(t)

	in := testInput(money.USD)
	in.PeriodStart = testPeriodStart.AddDate(0, -1, 0)
	in.PeriodEnd = testPeriodStart.Add(-time.Hour) // already over at start

	signalAt(env, 0, AddLineItemSignal,
		AddLineItemRequest{ID: "item-late", Description: "too late", Amount: usd(1999)})

	env.ExecuteWorkflow(BillWorkflow, in)
	inv := completedInvoice(t, env)

	require.Equal(t, CloseReasonPeriodEnd, inv.Bill.CloseReason)
	require.Empty(t, inv.Bill.LineItems, "a sealed bill must not accrue buffered items")
	require.True(t, inv.Bill.Total.IsZero())
	require.Equal(t, ChargeSkipped, inv.Charge.Status)
}

// A bill with nothing on it should not be handed to a payment processor.
func TestBillWorkflow_SkipsChargeOnZeroTotal(t *testing.T) {
	env := newTestEnv(t)

	signalAt(env, 1*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.GEL))
	inv := completedInvoice(t, env)

	require.Equal(t, ChargeSkipped, inv.Charge.Status)
	require.Empty(t, inv.Charge.Reference)
	require.Nil(t, inv.Charge.AttemptedAt)
	require.Equal(t, money.Zero(money.GEL), inv.Bill.Total)

	env.AssertNotCalled(t, "ChargeBill", mock.Anything, mock.Anything)
}

// Finalising an invoice and capturing the payment are separate facts. A
// declined card must not destroy a correctly totalled, sealed bill.
func TestBillWorkflow_FailedChargeStillYieldsAClosedBill(t *testing.T) {
	env := newTestEnv(t)

	env.OnActivity(ChargeBill, mock.Anything, mock.Anything).
		Return(nil, errors.New("card declined"))

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, StatusClosed, inv.Bill.Status)
	require.Equal(t, usd(1999), inv.Bill.Total)
	require.Len(t, inv.Bill.LineItems, 1)

	require.Equal(t, ChargeFailed, inv.Charge.Status)
	require.Contains(t, inv.Charge.Error, "card declined")
	require.NotNil(t, inv.Charge.AttemptedAt)
}

// A close signal racing another close must not rewrite the reason.
func TestBillWorkflow_IgnoresRepeatedCloseSignal(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonPeriodEnd})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, CloseReasonManual, inv.Bill.CloseReason)
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// A close signal with no reason defaults to manual rather than to the zero
// string, so the invoice always says how the period ended.
func TestBillWorkflow_CloseWithoutReasonDefaultsToManual(t *testing.T) {
	env := newTestEnv(t)

	signalAt(env, 1*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, CloseReasonManual, inv.Bill.CloseReason)
}

func TestBillWorkflow_RejectsInvalidInput(t *testing.T) {
	t.Parallel()

	tests := map[string]func(*BillInput){
		"missing bill id":      func(in *BillInput) { in.BillID = "" },
		"missing customer id":  func(in *BillInput) { in.CustomerID = "" },
		"unsupported currency": func(in *BillInput) { in.Currency = money.Currency("EUR") },
		"inverted period":      func(in *BillInput) { in.PeriodEnd = in.PeriodStart.Add(-time.Hour) },
	}

	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			in := testInput(money.USD)
			mutate(&in)

			env.ExecuteWorkflow(BillWorkflow, in)

			require.True(t, env.IsWorkflowCompleted())
			require.Error(t, env.GetWorkflowError())
		})
	}
}

// Requirement 4, the second in-workflow layer. Collecting the money can take
// seconds and several retries, and an add arriving in that window must be
// rejected rather than left unread on the channel and silently discarded when
// the workflow completes.
func TestBillWorkflow_RejectsItemsArrivingDuringTheCharge(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	// Only when the *charge* starts. The projection write is an activity too,
	// and the first one runs while the bill is still legitimately open.
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name != "ChargeBill" {
			return
		}
		env.SignalWorkflow(AddLineItemSignal, AddLineItemRequest{
			ID: "item-mid-charge", Description: "far too late", Amount: usd(9999),
		})
	})

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Len(t, inv.Bill.LineItems, 1, "an item arriving mid-charge must not land on the bill")
	require.Equal(t, usd(1999), inv.Bill.Total)
	require.Equal(t, usd(1999), charged.Total, "the charge must be for the sealed total")
}

// The projection is what outlives Temporal's retention window, so the workflow
// must write the sealed invoice before it completes — not after, and not only
// when the bill opens.
func TestBillWorkflow_ProjectsTheBillWhenOpenedAndWhenSealed(t *testing.T) {
	env := newTestEnv(t)
	writes := persisted(env)

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Len(t, *writes, 2, "one write when the bill opens, one when it is sealed")

	opened := (*writes)[0]
	require.Nil(t, opened.Charge, "the opening write has no charge outcome yet")
	require.Equal(t, StatusOpen, opened.Bill.Status)
	require.Equal(t, testBillID, opened.Bill.BillID)
	require.Empty(t, opened.Bill.LineItems)

	sealed := (*writes)[1]
	require.NotNil(t, sealed.Charge, "the final write carries the charge outcome")
	require.Equal(t, ChargeSucceeded, sealed.Charge.Status)
	require.Equal(t, StatusClosed, sealed.Bill.Status)
	require.Equal(t, usd(1999), sealed.Bill.Total)
	require.Len(t, sealed.Bill.LineItems, 1)
	require.Equal(t, inv.Bill.Total, sealed.Bill.Total,
		"the projected invoice and the returned invoice must be the same bill")
}

// OpenedAt is the bill's creation time, which is not its period start: the
// period begins on the 1st, the bill is opened whenever the request arrived.
// Listings are ordered by it, so it has to come from the workflow's clock.
func TestBillWorkflow_RecordsWhenTheBillWasOpened(t *testing.T) {
	env := newTestEnv(t)

	signalAt(env, 1*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, testPeriodStart, inv.Bill.OpenedAt.UTC())
}

// A projection write that never succeeds must not let the workflow complete:
// completing starts the retention clock on the only other copy of the invoice.
func TestBillWorkflow_DoesNotCompleteWhenTheInvoiceCannotBePersisted(t *testing.T) {
	env := newTestEnv(t)

	// Registered before the charge is mocked: the test environment refuses an
	// activity registration that follows one.
	persistWith(env, func(req PersistBillRequest) error {
		if req.Charge == nil {
			return nil // the opening write is allowed through
		}
		return errors.New("database is down")
	})

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError(),
		"the workflow must fail rather than complete without a durable invoice")
}

// Losing the opening write costs a bill its place in listings until it closes.
// That is not worth failing a bill over, and the sealing write repairs it.
func TestBillWorkflow_SurvivesAFailedOpeningProjection(t *testing.T) {
	env := newTestEnv(t)

	var sealed *PersistBillRequest
	persistWith(env, func(req PersistBillRequest) error {
		if req.Charge == nil {
			return errors.New("database is down")
		}
		sealed = &req
		return nil
	})

	var charged ChargeRequest
	expectCharge(env, &charged)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, usd(1999), inv.Bill.Total, "the bill still bills correctly")
	require.NotNil(t, sealed, "and the sealing write still lands, repairing the row")
	require.Equal(t, StatusClosed, sealed.Bill.Status)
}
