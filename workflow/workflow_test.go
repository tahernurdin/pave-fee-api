package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"encore.app/money"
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

// addOutcome records what an update did: accrued the item, or refused it.
//
// Exactly one of item or err is set, which is the distinction the signal path
// could never surface — it had only a log line either way.
type addOutcome struct {
	item     LineItem
	err      error
	accepted bool
}

// errType reports the ApplicationError type a refusal carried, which is what
// the billing service switches on to pick an HTTP status. Empty when the update
// was not refused, or was refused by something that is not an application error.
func (o addOutcome) errType() string {
	var appErr *temporal.ApplicationError
	if errors.As(o.err, &appErr) {
		return appErr.Type()
	}
	return ""
}

// addAt schedules an add-line-item update on the mock clock, the way signalAt
// schedules a signal, and returns where its outcome will be recorded.
//
// The pointer is filled in when the update runs rather than when this returns,
// so read it only after ExecuteWorkflow.
func addAt(env *testsuite.TestWorkflowEnvironment, after time.Duration, updateID string, req AddLineItemRequest) *addOutcome {
	var out addOutcome
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(AddLineItemUpdate, updateID, &testsuite.TestUpdateCallback{
			OnAccept: func() { out.accepted = true },
			OnReject: func(err error) { out.err = err },
			OnComplete: func(result any, err error) {
				if err != nil {
					out.err = err
					return
				}
				// The test environment hands the handler's return value straight
				// through rather than encoding it, so this is the concrete type
				// the handler declared. A real server would encode it; nothing
				// under test depends on which.
				item, ok := result.(LineItem)
				if !ok {
					out.err = fmt.Errorf("update returned %T, want LineItem", result)
					return
				}
				out.item = item
			},
		}, req)
	}, after)
	return &out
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

// The update path accrues exactly as the signal path does, and additionally
// hands the caller back what it accrued. AddedAt is the interesting field: it
// is the workflow's clock, so it is something the API could not have invented.
func TestBillWorkflow_UpdateAccruesAndReturnsTheItem(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	added := addAt(env, 1*time.Hour, "update-1",
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.True(t, added.accepted, "update was not accepted")
	require.NoError(t, added.err)
	require.Equal(t, "item-1", added.item.ID)
	require.Equal(t, usd(1999), added.item.Amount)
	require.Equal(t, testPeriodStart.Add(1*time.Hour), added.item.AddedAt)

	require.Len(t, inv.Bill.LineItems, 1)
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// A key already on the bill is refused, and the refusal names the amount
// already accrued, because that is the one thing the caller cannot see from the
// error alone.
//
// This is the workflow's own backstop, not what an API retry meets: the service
// sends an item's key as the update's id, so the Temporal server replays the
// first result and the repeat never arrives here. Each add below carries its
// own update id, which is precisely the case the server cannot collapse — an
// operator resending by hand, or an add that crossed from the signal transport.
//
// It holds whether or not the repeat agrees about the amount: the key is what
// identifies the item, so both are the same mistake and both are told about.
func TestBillWorkflow_UpdateRefusesAKeyAlreadyOnTheBill(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	item := AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)}
	first := addAt(env, 1*time.Hour, "update-1", item)
	repeat := addAt(env, 2*time.Hour, "update-2", item)
	reused := addAt(env, 3*time.Hour, "update-3",
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(5000)})
	signalAt(env, 4*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.True(t, first.accepted, "the first add must be accepted")
	require.Equal(t, usd(1999), first.item.Amount)

	for name, out := range map[string]*addOutcome{"repeat": repeat, "reused key": reused} {
		require.False(t, out.accepted, "%s must not be accepted", name)
		require.Equal(t, ErrTypeDuplicateItem, out.errType(), "%s", name)
		require.Contains(t, out.err.Error(), "19.99 USD",
			"%s: the refusal must name the amount already on the bill", name)
	}

	// The refusals changed nothing: one item, and the amount from the first add.
	require.Len(t, inv.Bill.LineItems, 1)
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// Requirement 4, and the reason this path exists at all: between the seal and
// the workflow completing, the bill is the only thing that knows it is closing.
// The validator refuses the add and the caller is told why, where a signal could
// only have been logged.
func TestBillWorkflow_UpdateRejectsAClosedBill(t *testing.T) {
	env := newTestEnv(t)

	// Hold the charge open so the update lands while the bill is closing rather
	// than after the workflow has completed.
	env.OnActivity(ChargeBill, mock.Anything, mock.Anything).Return(
		func(ctx context.Context, req ChargeRequest) (*ChargeReceipt, error) {
			return &ChargeReceipt{Reference: "ch_test"}, nil
		}).After(2 * time.Hour)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{})
	late := addAt(env, 3*time.Hour, "update-late",
		AddLineItemRequest{ID: "item-2", Description: "Too late", Amount: usd(500)})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.False(t, late.accepted, "a late add must not be accepted")
	require.Error(t, late.err)
	require.Equal(t, ErrTypeClosedBill, late.errType())

	require.Len(t, inv.Bill.LineItems, 1, "the late item must not be on the invoice")
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// Requirement 6 over the update path: the mismatch is refused before anything
// reaches history, and the caller is told which currency the bill is in.
func TestBillWorkflow_UpdateRejectsACurrencyMismatch(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	addAt(env, 1*time.Hour, "update-1",
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	mismatched := addAt(env, 2*time.Hour, "update-2",
		AddLineItemRequest{ID: "item-2", Description: "Tbilisi support", Amount: gel(5000)})
	signalAt(env, 3*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.False(t, mismatched.accepted)
	require.Equal(t, ErrTypeCurrencyMismatch, mismatched.errType())

	require.Len(t, inv.Bill.LineItems, 1)
	require.Equal(t, usd(1999), inv.Bill.Total)
}

// An add with no idempotency key cannot be deduped, so it is refused rather than
// accrued under a key that would collide with the next one.
func TestBillWorkflow_UpdateRejectsAMissingID(t *testing.T) {
	env := newTestEnv(t)

	var charged ChargeRequest
	expectCharge(env, &charged)

	keyless := addAt(env, 1*time.Hour, "update-1",
		AddLineItemRequest{Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.False(t, keyless.accepted)
	require.Equal(t, ErrTypeInvalidItem, keyless.errType())
	require.Empty(t, inv.Bill.LineItems)
}

// The bounds that keep a bill's history finite are the workflow's to enforce,
// not the API's.
//
// They used to live only in billing/validate.go, which meant they held on every
// path except the one they exist to protect: an add sent straight to Temporal
// with the CLI never passes through the endpoint, and history growth is what
// eventually gets a bill terminated. Each of these arrives as an update so the
// refusal is observable; the same validator runs on the signal path.
func TestBillWorkflow_UpdateRejectsUnusableItemFields(t *testing.T) {
	env := newTestEnv(t)

	refusals := map[string]*addOutcome{
		"overlong description": addAt(env, 1*time.Hour, "update-1", AddLineItemRequest{
			ID:          "item-1",
			Description: strings.Repeat("x", MaxDescriptionLen+1),
			Amount:      usd(1999),
		}),
		"blank description": addAt(env, 2*time.Hour, "update-2", AddLineItemRequest{
			ID: "item-2", Description: "   ", Amount: usd(1999),
		}),
		"overlong id": addAt(env, 3*time.Hour, "update-3", AddLineItemRequest{
			ID: strings.Repeat("k", MaxItemIDLen+1), Description: "API calls", Amount: usd(1999),
		}),
		"id with whitespace": addAt(env, 4*time.Hour, "update-4", AddLineItemRequest{
			ID: "key with spaces", Description: "API calls", Amount: usd(1999),
		}),
		"zero amount": addAt(env, 5*time.Hour, "update-5", AddLineItemRequest{
			ID: "item-5", Description: "API calls", Amount: usd(0),
		}),
	}

	signalAt(env, 6*time.Hour, CloseBillSignal, CloseBillRequest{})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	for name, out := range refusals {
		t.Run(name, func(t *testing.T) {
			require.False(t, out.accepted, "should not have reached history")
			require.Equal(t, ErrTypeInvalidItem, out.errType())
		})
	}

	// Nothing got through, so the bill closes empty — and a rejected update
	// writes no events at all, which is what stops a client hammering a bill
	// with junk from growing its history.
	require.Empty(t, inv.Bill.LineItems)
	require.True(t, inv.Bill.Total.IsZero())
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

// Credits are ordinary line items, so a bill's total can end up below zero. The
// processor must never be handed that total: charging a negative amount is a
// refund, and this workflow does not get to issue one by arithmetic.
func TestBillWorkflow_SkipsChargeOnCreditBalance(t *testing.T) {
	env := newTestEnv(t)

	signalAt(env, 1*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-1", Description: "API calls", Amount: usd(1999)})
	signalAt(env, 2*time.Hour, AddLineItemSignal,
		AddLineItemRequest{ID: "item-2", Description: "Goodwill credit", Amount: usd(-2500)})
	signalAt(env, 3*time.Hour, CloseBillSignal, CloseBillRequest{Reason: CloseReasonManual})

	env.ExecuteWorkflow(BillWorkflow, testInput(money.USD))
	inv := completedInvoice(t, env)

	require.Equal(t, usd(-501), inv.Bill.Total, "the credit stays on the sealed invoice")
	require.Equal(t, ChargeSkipped, inv.Charge.Status)
	require.Empty(t, inv.Charge.Reference)
	require.Nil(t, inv.Charge.AttemptedAt)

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
