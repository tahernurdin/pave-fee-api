package billing

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"

	"encore.app/money"
	"encore.app/workflow"
	"encore.dev/beta/errs"
)

// Endpoint tests over a fake Temporal client.
//
// What these reach that an integration test cannot reach on demand: a signal
// landing on a workflow that completed a millisecond ago, a bill whose workflow
// was terminated by an operator, a Temporal frontend that is refusing calls.
// Those are the branches carrying the most error-mapping logic and the least
// chance of being exercised by hand, and until temporalClient existed they were
// only reachable by luck.
//
// The Service is constructed directly rather than resolved through Encore, so
// initService never runs and no Temporal server is dialled.

// testBillID is the bill a create would open right now.
//
// It is derived from the clock rather than written out, because both endpoints
// that take an id from the URL refuse any period but the month in progress: a
// literal id would pass for the month it was written in and start failing the
// next one.
var testBillID = BillID("cust_42", money.USD, monthStart(time.Now()))

// fakeTemporal implements temporalClient with a function per method. A test
// wires only the calls it expects; anything else fails where it happens, so a
// wrong call site is named rather than arriving as a nil dereference.
type fakeTemporal struct {
	t *testing.T

	executeWorkflow func(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error)
	getWorkflow     func(context.Context, string, string) client.WorkflowRun
	signalWorkflow  func(context.Context, string, string, string, any) error
	updateWorkflow  func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
	queryWorkflow   func(context.Context, string, string, string, ...any) (converter.EncodedValue, error)
	describe        func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	describeQueue   func(context.Context, string, enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error)
	describeNS      func(context.Context, string) (*workflowservice.DescribeNamespaceResponse, error)
}

// updateResult is the fake's stand-in for an update outcome: a handle whose Get
// either decodes item into the caller's pointer or returns err.
//
// Real rejections arrive from the server through the handle rather than from
// UpdateWorkflow itself, so a test that wants to exercise a validator's refusal
// has to put the error here — which is also what the endpoint has to get right.
type updateResult struct {
	item workflow.LineItem
	err  error
}

func (u updateResult) WorkflowID() string { return testBillID }
func (u updateResult) RunID() string      { return "run-1" }
func (u updateResult) UpdateID() string   { return "update-1" }

func (u updateResult) Get(_ context.Context, valuePtr any) error {
	if u.err != nil {
		return u.err
	}
	if out, ok := valuePtr.(*workflow.LineItem); ok {
		*out = u.item
	}
	return nil
}

var _ client.WorkflowUpdateHandle = updateResult{}

// updatesWith wires the fake to return one outcome for any update.
func updatesWith(result updateResult) func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	return func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
		return result, nil
	}
}

// describedAs wires the fake to report one execution status for any Describe.
//
// The status is the bill's state as the write paths read it, so it is the field
// worth writing out per test; the response wrapping it never varies.
func describedAs(status enums.WorkflowExecutionStatus) func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status},
		}, nil
	}
}

var _ temporalClient = (*fakeTemporal)(nil)

func (f *fakeTemporal) ExecuteWorkflow(ctx context.Context, opts client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	if f.executeWorkflow == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to ExecuteWorkflow")
	}
	return f.executeWorkflow(ctx, opts, wf, args...)
}

func (f *fakeTemporal) GetWorkflow(ctx context.Context, workflowID, runID string) client.WorkflowRun {
	if f.getWorkflow == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to GetWorkflow")
	}
	return f.getWorkflow(ctx, workflowID, runID)
}

func (f *fakeTemporal) SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error {
	if f.signalWorkflow == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to SignalWorkflow")
	}
	return f.signalWorkflow(ctx, workflowID, runID, signalName, arg)
}

func (f *fakeTemporal) UpdateWorkflow(ctx context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	if f.updateWorkflow == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to UpdateWorkflow")
	}
	return f.updateWorkflow(ctx, opts)
}

func (f *fakeTemporal) QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (converter.EncodedValue, error) {
	if f.queryWorkflow == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to QueryWorkflow")
	}
	return f.queryWorkflow(ctx, workflowID, runID, queryType, args...)
}

func (f *fakeTemporal) DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if f.describe == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to DescribeWorkflowExecution")
	}
	return f.describe(ctx, workflowID, runID)
}

func (f *fakeTemporal) DescribeTaskQueue(ctx context.Context, taskqueue string, taskqueueType enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	if f.describeQueue == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to DescribeTaskQueue")
	}
	return f.describeQueue(ctx, taskqueue, taskqueueType)
}

func (f *fakeTemporal) DescribeNamespace(ctx context.Context, namespace string) (*workflowservice.DescribeNamespaceResponse, error) {
	if f.describeNS == nil {
		f.t.Helper()
		f.t.Fatal("unexpected call to DescribeNamespace")
	}
	return f.describeNS(ctx, namespace)
}

func (f *fakeTemporal) Close() {}

// serviceWith returns a Service backed by fake.
func serviceWith(t *testing.T, fake *fakeTemporal) *Service {
	t.Helper()
	fake.t = t
	return &Service{client: fake}
}

// fakeRun is a client.WorkflowRun whose result is whatever get writes.
type fakeRun struct {
	get func(valuePtr any) error
}

var _ client.WorkflowRun = fakeRun{}

func (fakeRun) GetID() string                  { return testBillID }
func (fakeRun) GetRunID() string               { return "run-1" }
func (fakeRun) GetFirstExecutionRunID() string { return "run-1" }

func (r fakeRun) Get(_ context.Context, valuePtr any) error { return r.get(valuePtr) }

func (r fakeRun) GetWithOptions(_ context.Context, valuePtr any, _ client.WorkflowRunGetOptions) error {
	return r.get(valuePtr)
}

// encodedState is a converter.EncodedValue over an already-decoded BillState,
// so a test can hand queryBill live state without going through payload
// serialisation.
type encodedState struct {
	state workflow.BillState
}

var _ converter.EncodedValue = encodedState{}

func (encodedState) HasValue() bool { return true }

func (e encodedState) Get(valuePtr any) error {
	target, ok := valuePtr.(*workflow.BillState)
	if !ok {
		return fmt.Errorf("encodedState: cannot decode into %T", valuePtr)
	}
	*target = e.state
	return nil
}

// openBill is the live state of an ordinary open USD bill.
func openBill() workflow.BillState {
	return workflow.BillState{
		BillID:     testBillID,
		CustomerID: "cust_42",
		Currency:   money.USD,
		Status:     workflow.StatusOpen,
		LineItems:  []workflow.LineItem{},
		Total:      money.Zero(money.USD),
	}
}

// createInput resolves the bill a create for this customer would open, so a
// test can seed the projection under the id the endpoint is about to derive
// from the clock rather than hard-coding a month that goes stale.
func createInput(t *testing.T, customerID string) workflow.BillInput {
	t.Helper()

	in, err := ParseCreateBill(&CreateBillParams{CustomerID: customerID, Currency: "USD"},
		time.Now(), maxPeriod)
	if err != nil {
		t.Fatalf("resolve the bill input for %s: %v", customerID, err)
	}
	return in
}

// sealedCharge is the settled outcome carried by every sealed fixture below.
var sealedCharge = workflow.ChargeResult{
	Status:    workflow.ChargeSucceeded,
	Reference: "ch_sealed",
}

// sealedBill is the state a bill workflow hands the projection at close: a
// total, a reason and a closing timestamp, ready to be stored as an invoice.
//
// The period is passed in rather than fixed, because CloseBill now refuses any
// month but the one in progress and a fixture pinned to a literal month would
// pass only until that month ended.
func sealedBill(billID, customerID string, periodStart time.Time) workflow.BillState {
	closedAt := periodStart.AddDate(0, 0, 2)
	return workflow.BillState{
		BillID:      billID,
		CustomerID:  customerID,
		Currency:    money.USD,
		Status:      workflow.StatusClosed,
		CloseReason: workflow.CloseReasonManual,
		PeriodStart: periodStart,
		PeriodEnd:   periodStart.AddDate(0, 1, 0),
		OpenedAt:    periodStart,
		ClosedAt:    &closedAt,
		LineItems:   []workflow.LineItem{},
		Total:       money.Money{Amount: 2150, Currency: money.USD},
	}
}

// projectedBill is the state a bill workflow hands the projection when it opens:
// identity and period, nothing accrued.
func projectedBill(in workflow.BillInput) workflow.BillState {
	return workflow.BillState{
		BillID:      in.BillID,
		CustomerID:  in.CustomerID,
		Currency:    in.Currency,
		Status:      workflow.StatusOpen,
		PeriodStart: in.PeriodStart,
		PeriodEnd:   in.PeriodEnd,
		OpenedAt:    in.PeriodStart,
		LineItems:   []workflow.LineItem{},
		Total:       money.Zero(in.Currency),
	}
}

func validItem() *AddLineItemParams {
	return &AddLineItemParams{
		ID:               "item-1",
		Description:      "API calls",
		AmountMinorUnits: 1999,
		Currency:         "USD",
	}
}

// Every Temporal failure the service can see, and the HTTP code it becomes.
//
// The distinction that matters is the last two groups. A workflow that
// terminated is a permanent state — there is no invoice and there never will be
// one — so it must not come back as 503, which invites a client to retry
// forever. Anything genuinely unknown must.
func TestTemporalErrorMapping(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err  error
		want errs.ErrCode
	}{
		"unknown workflow":       {serviceerror.NewNotFound("no such execution"), errs.NotFound},
		"rejected by temporal":   {serviceerror.NewInvalidArgument("bad request"), errs.InvalidArgument},
		"terminated by hand":     {&temporal.TerminatedError{}, errs.Internal},
		"cancelled":              {temporal.NewCanceledError(), errs.Internal},
		"timed out":              {temporal.NewTimeoutError(enums.TIMEOUT_TYPE_START_TO_CLOSE, nil), errs.Internal},
		"workflow itself failed": {&temporal.WorkflowExecutionError{}, errs.Internal},
		"frontend unreachable":   {errors.New("connection refused"), errs.Unavailable},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			requireCode(t, temporalError(tt.err, testBillID), tt.want)
		})
	}
}

// A second create for the same customer, currency and period is refused by the
// Temporal server. The endpoint has to turn that into 409 rather than letting
// it fall through to the generic 503 mapping.
// A projection read that failed must not be laundered into a confident 404.
//
// GetBill asks Postgres first and Temporal second, and Temporal forgets a closed
// bill once retention lapses — which is the exact case the projection covers. So
// "Temporal has never heard of it" plus "Postgres could not be read" is not
// evidence the bill is absent; it is evidence nobody managed to look. Telling a
// caller 404 about a bill sitting in a table is worse than admitting the read
// failed, because a 404 is an answer they will believe.
func TestUnreadableBillDoesNotTurnAFailedReadIntoA404(t *testing.T) {
	t.Parallel()

	storeErr := errs.B().Code(errs.Internal).Msg("could not read the stored invoice").Err()
	gone := serviceerror.NewNotFound("no such execution")

	if got := errs.Code(unreadableBill(gone, testBillID, storeErr)); got != errs.Internal {
		t.Errorf("code = %v, want internal when the projection could not be read", got)
	}

	// The projection answered perfectly well and had nothing. The bill is
	// genuinely gone, and 404 is the truth.
	if got := errs.Code(unreadableBill(gone, testBillID, nil)); got != errs.NotFound {
		t.Errorf("code = %v, want not_found when both copies were consulted", got)
	}

	// Anything that is not a 404 is its own answer: a Temporal that is refusing
	// calls is unavailable whether or not Postgres was up.
	if got := errs.Code(unreadableBill(errors.New("connection refused"), testBillID, storeErr)); got != errs.Unavailable {
		t.Errorf("code = %v, want unavailable", got)
	}
}

func TestCreateBillRejectsADuplicatePeriod(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		executeWorkflow: func(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error) {
			return nil, serviceerror.NewWorkflowExecutionAlreadyStarted(
				"already started", "start-req-1", "run-1")
		},
	})

	_, err := svc.CreateBill(context.Background(),
		&CreateBillParams{CustomerID: "cust_42", Currency: "USD"})

	requireCode(t, err, errs.AlreadyExists)
	if meta := errs.Meta(err); meta["currency"] != "USD" {
		t.Errorf("error metadata = %v, want the currency recorded", meta)
	}
}

// A create consults Temporal and nothing else.
//
// The reuse and conflict policies are the whole of the duplicate guard now, and
// they can be because a create only ever addresses the month in progress: the
// period comes from the clock, so the execution record being arbitrated against
// is at most a month old and still inside the retention window. Nothing here
// reads the projection, and a sealed row for this very month must not change
// the answer — the store's own write-once guard covers the one id Temporal
// wrongly permits, which is billstore's test to make, not this one's.
func TestCreateBillDoesNotConsultTheProjection(t *testing.T) {
	t.Parallel()

	in := createInput(t, "cust_sealed")
	closedAt := in.PeriodStart.Add(24 * time.Hour)

	sealed := projectedBill(in)
	sealed.Status = workflow.StatusClosed
	sealed.CloseReason = workflow.CloseReasonManual
	sealed.ClosedAt = &closedAt
	sealed.Total = money.Money{Amount: 2150, Currency: money.USD}

	charge := workflow.ChargeResult{Status: workflow.ChargeSucceeded, Reference: "ch_sealed"}
	if err := store.Upsert(context.Background(), sealed, &charge); err != nil {
		t.Fatalf("seed the projection: %v", err)
	}

	var started bool
	svc := serviceWith(t, &fakeTemporal{
		executeWorkflow: func(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error) {
			started = true
			return fakeRun{}, nil
		},
	})

	if _, err := svc.CreateBill(context.Background(),
		&CreateBillParams{CustomerID: "cust_sealed", Currency: "USD"}); err != nil {
		t.Fatalf("CreateBill: %v", err)
	}
	if !started {
		t.Error("the create was decided without reaching Temporal, want the policies to arbitrate it")
	}
}

// The recovery that costs nothing to allow: a run that died without sealing —
// terminated by an operator unwedging it, or by Temporal's history cap — left an
// open row and no invoice. The month was never billed, so the create must be
// able to start a fresh run under the same id, which is only possible because
// the reuse policy stops at completed runs.
func TestCreateBillReopensAMonthWhoseRunDiedUnsealed(t *testing.T) {
	t.Parallel()

	in := createInput(t, "cust_terminated")

	if err := store.Upsert(context.Background(), projectedBill(in), nil); err != nil {
		t.Fatalf("seed the projection: %v", err)
	}

	var started client.StartWorkflowOptions
	svc := serviceWith(t, &fakeTemporal{
		executeWorkflow: func(_ context.Context, opts client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
			started = opts
			return fakeRun{}, nil
		},
	})

	resp, err := svc.CreateBill(context.Background(),
		&CreateBillParams{CustomerID: "cust_terminated", Currency: "USD"})
	if err != nil {
		t.Fatalf("CreateBill: %v", err)
	}
	if resp.HTTPStatus != http.StatusCreated {
		t.Errorf("status = %d, want %d", resp.HTTPStatus, http.StatusCreated)
	}

	// The two settings that decide what a duplicate id means, pinned here
	// because a revert to REJECT_DUPLICATE is invisible until an operator
	// terminates a bill and finds the customer-month unbillable.
	if got := started.WorkflowIDReusePolicy; got != enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY {
		t.Errorf("reuse policy = %v, want ALLOW_DUPLICATE_FAILED_ONLY so a dead run's id can be reused", got)
	}
	if got := started.WorkflowIDConflictPolicy; got != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
		t.Errorf("conflict policy = %v, want FAIL so a bill that is still running is refused", got)
	}
}

// An add aimed at a month that has ended is refused before Temporal is asked —
// the same bound CloseBill has, and the last write path to get it.
//
// What it buys here is one answer instead of two. That bill was closed by its
// period-end timer, so the add was always going to be refused; left to Temporal
// the refusal *changes with time* — 409 while the execution record survives,
// then 404 once retention purges it — for a request that never changed, and the
// 404 contradicts GET /bills/:id, which goes on serving that bill from the
// projection long after Temporal has forgotten it.
//
// The fake has no methods wired, so this passes only if the refusal reached no
// Temporal call at all: the period and the clock decide it.
func TestAddLineItemRefusesAPeriodThatHasEnded(t *testing.T) {
	t.Parallel()

	lastMonth := monthStart(time.Now()).AddDate(0, -1, 0)
	billID := BillID("cust_42", money.USD, lastMonth)

	svc := serviceWith(t, &fakeTemporal{})

	_, err := svc.AddLineItem(context.Background(), billID, validItem())

	// 409, as for a close: the request is well-formed and the caller is
	// permitted, but the month it names is over.
	requireCode(t, err, errs.Aborted)

	// And it says where the bill is, or the caller retries the add.
	if msg := err.Error(); !strings.Contains(msg, "GET /bills/"+billID) {
		t.Errorf("error = %q, want it to point at the endpoint that serves the bill", msg)
	}
}

// An add for a month that has not started is malformed rather than conflicting,
// for the same reason a close is: the period is derived from the clock at create
// time, so no such bill can exist to accrue onto.
func TestAddLineItemRefusesAPeriodThatHasNotStarted(t *testing.T) {
	t.Parallel()

	nextMonth := monthStart(time.Now()).AddDate(0, 1, 0)
	billID := BillID("cust_42", money.USD, nextMonth)

	svc := serviceWith(t, &fakeTemporal{})

	_, err := svc.AddLineItem(context.Background(), billID, validItem())
	requireCode(t, err, errs.InvalidArgument)
}

// Requirement 4, as the bill itself reports it: sealed and still collecting, so
// the update's validator refuses it and the endpoint has to turn that refusal
// into 409 rather than letting it fall through to the generic 500.
func TestAddLineItemRejectsASealedBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: updatesWith(updateResult{
			err: temporal.NewApplicationError(
				"bill is closing and can no longer accept line items",
				workflow.ErrTypeClosedBill),
		}),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())

	requireCode(t, err, errs.Aborted)

	// The bill's own words reach the caller verbatim. The endpoint does not
	// restate the status as metadata, because this refusal covers closing *and*
	// closed — the seal lands before the workflow completes — and a fixed answer
	// would be wrong for one of them.
	if msg := err.Error(); !strings.Contains(msg, "can no longer accept line items") {
		t.Errorf("error = %q, want the workflow's own refusal", msg)
	}
}

// The other way a closed bill refuses an add, and the one no validator can
// report: the workflow has *completed*, so there is nothing left to run one and
// Temporal answers NotFound — the same error an unknown bill gives. Describe
// tells them apart, and a *completed* execution is what closure means. 409, not
// 404.
func TestAddLineItemRejectsACompletedBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, serviceerror.NewNotFound("workflow execution already completed")
		},
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())

	requireCode(t, err, errs.Aborted)
	if meta := errs.Meta(err); meta["status"] != string(workflow.StatusClosed) {
		t.Errorf("error metadata = %v, want the bill reported closed", meta)
	}
}

// A terminated bill is not a closed one, and the difference is the whole of
// what this branch has to get right. Closed means invoiced and immutable;
// terminated means no invoice was ever produced and the month is re-creatable —
// CreateBill will open a replacement, which is what ALLOW_DUPLICATE_FAILED_ONLY
// is for. Answering 409 "closed and can no longer accept line items" would tell
// the caller to stop doing the one thing that would get the fee billed.
//
// It is also the answer GetBill and CloseBill already give for this execution,
// so the three endpoints stop describing one dead bill three different ways.
func TestAddLineItemReportsABillThatEndedWithoutAnInvoice(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, serviceerror.NewNotFound("workflow execution already completed")
		},
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_TERMINATED),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())

	requireCode(t, err, errs.Internal)
	if meta := errs.Meta(err); meta["workflow_status"] == "" {
		t.Errorf("error metadata = %v, want the workflow status recorded", meta)
	}
	if msg := err.Error(); strings.Contains(msg, "no longer accept line items") {
		t.Errorf("error = %q, want a terminated bill not reported as closed", msg)
	}
}

// The race that terminated state opens up: the run the update was aimed at had
// ended, and a replacement create opened a new one for the same id before
// Describe was asked. The item is not on the bill that is open now, and
// re-sending it would put it there, so the caller is told to retry rather than
// that the bill is closed or dead.
func TestAddLineItemReportsABillReopenedMidRequest(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, serviceerror.NewNotFound("workflow execution already completed")
		},
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_RUNNING),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())
	requireCode(t, err, errs.Unavailable)
}

// A bill that genuinely does not exist must stay a 404, so the Describe above
// has to be believed in both directions.
func TestAddLineItemReportsAnUnknownBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, serviceerror.NewNotFound("no such execution")
		},
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return nil, serviceerror.NewNotFound("no such execution")
		},
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())
	requireCode(t, err, errs.NotFound)
}

// An update that fails for any other reason is infrastructure, not state: the
// item was never recorded, so the caller should retry rather than be told the
// bill is closed.
func TestAddLineItemReportsAnUnreachableTemporal(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, errors.New("connection refused")
		},
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())
	requireCode(t, err, errs.Unavailable)
}

// The property that pays for this endpoint's shape: the bill's currency comes
// out of its id, so adding an item costs exactly one call to Temporal.
//
// The fake fails on any call a test has not wired, so leaving queryWorkflow nil
// is the assertion — a reintroduced read-before-write fails here by name rather
// than by a latency regression nobody measures.
func TestAddLineItemDoesNotQueryTheBill(t *testing.T) {
	t.Parallel()

	accrued := workflow.LineItem{
		ID:          "item-1",
		Description: "API calls",
		Amount:      money.Money{Amount: 1999, Currency: money.USD},
		AddedAt:     time.Date(2026, 8, 26, 2, 27, 0, 0, time.UTC),
	}

	var sent client.UpdateWorkflowOptions
	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(_ context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			sent = opts
			return updateResult{item: accrued}, nil
		},
	})

	resp, err := svc.AddLineItem(context.Background(), testBillID, validItem())
	if err != nil {
		t.Fatalf("AddLineItem: %v", err)
	}

	if sent.WorkflowID != testBillID || sent.UpdateName != workflow.AddLineItemUpdate {
		t.Errorf("update = %q on %q, want %q on %q",
			sent.UpdateName, sent.WorkflowID, workflow.AddLineItemUpdate, testBillID)
	}
	if sent.WaitForStage != client.WorkflowUpdateStageCompleted {
		t.Errorf("WaitForStage = %v, want Completed: anything earlier returns before "+
			"the item is on the bill", sent.WaitForStage)
	}

	// The response carries what the workflow accrued, not the request echoed
	// back. AddedAt is the proof: it is the workflow's clock, and the service
	// never had it to invent.
	if resp.Item.AddedAt != accrued.AddedAt {
		t.Errorf("Item.AddedAt = %v, want the workflow's clock %v", resp.Item.AddedAt, accrued.AddedAt)
	}
	if resp.ItemID != accrued.ID {
		t.Errorf("ItemID = %q, want %q", resp.ItemID, accrued.ID)
	}
}

// The one field that makes a retried add free rather than merely harmless: the
// item's idempotency key travels as the update's id, so the Temporal server
// recognises the repeat and answers it with the first update's result instead
// of delivering it again.
//
// Dropping the field breaks nothing else here. The item still accrues, and the
// retry still cannot double-charge, because the workflow's own dedupe catches
// it. What is lost is the answer that retry gets — 409 with its figures in a
// prose string, rather than 200 with them in fields — and no other test can see
// that, so it is pinned by name.
//
// The assertion is against the key in the payload rather than the one in the
// request, which is the stronger claim: the server dedupes on exactly the
// string the workflow dedupes on, whitespace already trimmed off both. Two
// clients spelling one key "item-1" and " item-1 " must collapse to one fee.
func TestAddLineItemSendsTheItemIDAsTheUpdateID(t *testing.T) {
	t.Parallel()

	var sent client.UpdateWorkflowOptions
	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(_ context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			sent = opts
			return updateResult{item: workflow.LineItem{ID: "item-1"}}, nil
		},
	})

	params := validItem()
	params.ID = "  item-1  "
	if _, err := svc.AddLineItem(context.Background(), testBillID, params); err != nil {
		t.Fatalf("AddLineItem: %v", err)
	}

	if len(sent.Args) != 1 {
		t.Fatalf("update carried %d args, want the line item", len(sent.Args))
	}
	req, ok := sent.Args[0].(workflow.AddLineItemRequest)
	if !ok {
		t.Fatalf("update arg is %T, want workflow.AddLineItemRequest", sent.Args[0])
	}

	if sent.UpdateID != req.ID {
		t.Errorf("UpdateID = %q, want the item's idempotency key %q: without it "+
			"Temporal cannot recognise a retry, and the caller is refused instead "+
			"of being handed the item it first accrued", sent.UpdateID, req.ID)
	}
}

// An id already on the bill is 409 already_exists. A retry through this endpoint
// does not produce it — the item id is the update id, so Temporal replays the
// original result — which leaves the transports crossing: an item signalled in
// and then added again over an update, or resent by hand under a different
// update id. Two requests genuinely claiming one key, and the caller is told
// which. The message carries the accrued amount, because Encore's error metadata
// does not reach the client.
func TestAddLineItemRefusesAnIDAlreadyOnTheBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: updatesWith(updateResult{
			err: temporal.NewApplicationError(
				`line item "item-1" is already on bill "`+testBillID+`" for 19.99 USD`,
				workflow.ErrTypeDuplicateItem),
		}),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())

	requireCode(t, err, errs.AlreadyExists)
	if msg := err.Error(); !strings.Contains(msg, "19.99 USD") {
		t.Errorf("error = %q, want the accrued amount named", msg)
	}
}

// A currency the bill does not use is refused by the workflow, and reaches the
// caller as 400 rather than as an opaque failure.
func TestAddLineItemMapsACurrencyMismatch(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: updatesWith(updateResult{
			err: temporal.NewApplicationError(
				"bill is denominated in USD; cannot add a GEL line item",
				workflow.ErrTypeCurrencyMismatch),
		}),
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())
	requireCode(t, err, errs.InvalidArgument)
}

// Closing an already-closed bill is the same request arriving twice, and must
// return the original invoice rather than an error.
//
// The endpoint asks Describe what the bill is before acting, so a completed one
// is recognised as closed and its result read straight back. signalWorkflow is
// left unwired deliberately: the fake fails any call a test has not set up, so
// this also pins the absence — a closed bill is not signalled, and a revert to
// signal-first would fail here by name rather than as an RPC nobody counts.
func TestCloseBillIsIdempotentOnAnAlreadyClosedBill(t *testing.T) {
	t.Parallel()

	closedAt := time.Date(2026, 8, 26, 2, 27, 0, 0, time.UTC)
	sealed := openBill()
	sealed.Status = workflow.StatusClosed
	sealed.CloseReason = workflow.CloseReasonManual
	sealed.ClosedAt = &closedAt
	sealed.Total = money.Money{Amount: 2150, Currency: money.USD}

	var describeCalls int
	svc := serviceWith(t, &fakeTemporal{
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			describeCalls++
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				},
			}, nil
		},
		getWorkflow: func(context.Context, string, string) client.WorkflowRun {
			return fakeRun{get: func(valuePtr any) error {
				inv, ok := valuePtr.(*workflow.Invoice)
				if !ok {
					return fmt.Errorf("unexpected result target %T", valuePtr)
				}
				*inv = workflow.Invoice{
					Bill:   sealed,
					Charge: workflow.ChargeResult{Status: workflow.ChargeSucceeded, Reference: "ch_test"},
				}
				return nil
			}}
		},
	})

	resp, err := svc.CloseBill(context.Background(), testBillID)
	if err != nil {
		t.Fatalf("CloseBill: %v", err)
	}

	if describeCalls != 1 {
		t.Errorf("Describe called %d times, want exactly 1 to read the bill's state", describeCalls)
	}
	if got := resp.Invoice.Bill.Total.MinorUnits; got != 2150 {
		t.Errorf("total = %d, want the original invoice's 2150", got)
	}
	if resp.Invoice.Charge.Status != string(workflow.ChargeSucceeded) {
		t.Errorf("charge = %q, want the original outcome", resp.Invoice.Charge.Status)
	}
}

// A close consults Temporal and nothing else.
//
// A sealed row under the very id being closed must not short-circuit the
// endpoint: the period check upstream has already established that this bill's
// month is still in progress, so its execution record is there to be signalled
// and Temporal is the thing that owns whether it can be. A projection read here
// would be a second opinion on a question the system of record can answer.
//
// The fake wires only the signal, so any *other* call into Temporal fails at
// its call site — and a projection consulted first would return before the
// signal was ever sent.
func TestCloseBillDoesNotConsultTheProjection(t *testing.T) {
	t.Parallel()

	periodStart := monthStart(time.Now())
	billID := BillID("cust_sealed_row", money.USD, periodStart)

	if err := store.Upsert(context.Background(),
		sealedBill(billID, "cust_sealed_row", periodStart), &sealedCharge); err != nil {
		t.Fatalf("seed the projection: %v", err)
	}

	var asked bool
	svc := serviceWith(t, &fakeTemporal{
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			asked = true
			return nil, serviceerror.NewNotFound("workflow execution not found")
		},
	})

	_, err := svc.CloseBill(context.Background(), billID)

	if !asked {
		t.Fatal("the close was answered without asking Temporal, want the projection out of this path")
	}
	// Temporal reporting the bill gone is now the whole answer, sealed row or not.
	requireCode(t, err, errs.NotFound)
}

// GetBill still reads the projection first, and that is the one read the table
// exists for.
//
// It is what makes a closed bill readable for as long as the business needs it
// rather than for as long as Temporal keeps the history — the create and close
// paths gave their reads up, this one cannot. The fake has no methods wired, so
// any call into Temporal fails at the call site: the answer came from Postgres
// and nowhere else.
func TestGetBillServesASealedInvoiceFromTheProjection(t *testing.T) {
	t.Parallel()

	periodStart := monthStart(time.Now())
	billID := BillID("cust_purged", money.USD, periodStart)

	if err := store.Upsert(context.Background(),
		sealedBill(billID, "cust_purged", periodStart), &sealedCharge); err != nil {
		t.Fatalf("seed the projection: %v", err)
	}

	svc := serviceWith(t, &fakeTemporal{})

	got, err := svc.GetBill(context.Background(), billID)
	if err != nil {
		t.Fatalf("GetBill: %v", err)
	}

	if want := int64(2150); got.Bill.Total.MinorUnits != want {
		t.Errorf("total = %d, want the sealed invoice's %d", got.Bill.Total.MinorUnits, want)
	}
	if got.Bill.Status != string(workflow.StatusClosed) {
		t.Errorf("status = %q, want closed", got.Bill.Status)
	}
	if got.Charge == nil || got.Charge.Reference != "ch_sealed" {
		t.Errorf("charge = %+v, want the sealed ch_sealed", got.Charge)
	}
}

// A close aimed at a month that has ended is refused before either store is
// consulted.
//
// The bill for a past period was closed by the period-end timer, so there is
// nothing for this endpoint to do but repeat an answer GET /bills/:id already
// gives — and refusing from the id and the clock alone is what keeps this
// endpoint addressing the same span of months CreateBill does. Both then reach
// only bills whose execution record is still inside Temporal's retention
// window, which is the assumption the rest of this endpoint now rests on.
//
// The fake has no methods wired and the projection is never seeded, so this
// passes only if the refusal cost no I/O at all: a call into Temporal fails at
// its call site, and a bill found in Postgres would answer 200 instead.
func TestCloseBillRefusesAPeriodThatHasEnded(t *testing.T) {
	t.Parallel()

	lastMonth := monthStart(time.Now()).AddDate(0, -1, 0)
	billID := BillID("cust_42", money.USD, lastMonth)

	svc := serviceWith(t, &fakeTemporal{})

	_, err := svc.CloseBill(context.Background(), billID)

	// 409: the request is well-formed and the caller is permitted, but it
	// conflicts with the state the timer has already put the bill in.
	requireCode(t, err, errs.Aborted)

	// The caller has to be told where the invoice is, or they retry the close.
	if msg := err.Error(); !strings.Contains(msg, "GET /bills/"+billID) {
		t.Errorf("error = %q, want it to point at the endpoint that serves the invoice", msg)
	}
}

// A close for a month that has not started is a malformed request rather than a
// conflict: the period is derived from the clock at create time, so no such
// bill can exist to be closed.
func TestCloseBillRefusesAPeriodThatHasNotStarted(t *testing.T) {
	t.Parallel()

	nextMonth := monthStart(time.Now()).AddDate(0, 1, 0)
	billID := BillID("cust_42", money.USD, nextMonth)

	svc := serviceWith(t, &fakeTemporal{})

	_, err := svc.CloseBill(context.Background(), billID)
	requireCode(t, err, errs.InvalidArgument)
}

// A bill Temporal has never heard of is a 404, and nothing is signalled on the
// way to finding that out — signalWorkflow is unwired, so a close that tried
// would fail at the call site.
func TestCloseBillReportsAnUnknownBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return nil, serviceerror.NewNotFound("no such execution")
		},
	})

	_, err := svc.CloseBill(context.Background(), testBillID)
	requireCode(t, err, errs.NotFound)
}

// A run that ended without completing has no invoice and never will, so closing
// it is a 500 naming the state rather than a wait on a result that will never
// arrive. GetBill reaches the same answer from the same input, and both go
// through endedWithoutInvoice so the two cannot come to word it differently.
func TestCloseBillRefusesABillThatEndedWithoutAnInvoice(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_TERMINATED),
	})

	_, err := svc.CloseBill(context.Background(), testBillID)

	requireCode(t, err, errs.Internal)
	if meta := errs.Meta(err); meta["workflow_status"] == "" {
		t.Errorf("error metadata = %v, want the workflow status recorded", meta)
	}
}

// The race the Describe-first shape has to survive: the bill completes between
// being described as running and being signalled — the period-end timer firing,
// or a concurrent close. That is not a failure. The bill is closed, which is
// what the request wanted, so its invoice is read back as usual.
//
// A second Describe would be wasted work here: the first already established the
// execution exists, so this NotFound cannot mean an unknown bill.
func TestCloseBillToleratesABillThatClosesMidRequest(t *testing.T) {
	t.Parallel()

	sealed := openBill()
	sealed.Status = workflow.StatusClosed
	sealed.Total = money.Money{Amount: 2150, Currency: money.USD}

	var describeCalls int
	svc := serviceWith(t, &fakeTemporal{
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			describeCalls++
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
				},
			}, nil
		},
		signalWorkflow: func(context.Context, string, string, string, any) error {
			return serviceerror.NewNotFound("workflow execution already completed")
		},
		getWorkflow: func(context.Context, string, string) client.WorkflowRun {
			return fakeRun{get: func(valuePtr any) error {
				inv, ok := valuePtr.(*workflow.Invoice)
				if !ok {
					return fmt.Errorf("unexpected result target %T", valuePtr)
				}
				*inv = workflow.Invoice{
					Bill:   sealed,
					Charge: workflow.ChargeResult{Status: workflow.ChargeSucceeded, Reference: "ch_race"},
				}
				return nil
			}}
		},
	})

	resp, err := svc.CloseBill(context.Background(), testBillID)
	if err != nil {
		t.Fatalf("CloseBill: %v", err)
	}
	if describeCalls != 1 {
		t.Errorf("Describe called %d times, want 1: the signal's NotFound needs no second lookup",
			describeCalls)
	}
	if got := resp.Invoice.Bill.Total.MinorUnits; got != 2150 {
		t.Errorf("total = %d, want the invoice of the bill that closed underneath us", got)
	}
}

// A bill whose workflow was terminated or timed out has no invoice and never
// will. Reporting it as open or closed would both be untrue, so the endpoint
// says so plainly rather than inventing a state.
func TestGetBillRefusesAWorkflowInAnUnexpectedState(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_TERMINATED),
	})

	// A bill id the projection has never seen, so GetBill falls through to
	// Temporal rather than serving a stored invoice.
	_, err := svc.GetBill(context.Background(), "bill::cust_terminated::USD::2026-08")

	requireCode(t, err, errs.Internal)
	if meta := errs.Meta(err); meta["workflow_status"] == "" {
		t.Errorf("error metadata = %v, want the workflow status recorded", meta)
	}
}

// An open bill is read live from the workflow's query handler, not from the
// projection, so the figures a caller sees are the ones the workflow holds.
func TestGetBillReadsAnOpenBillFromTheWorkflow(t *testing.T) {
	t.Parallel()

	live := openBill()
	live.BillID = "bill::cust_live::USD::2026-08"
	live.Total = money.Money{Amount: 1999, Currency: money.USD}
	live.LineItems = []workflow.LineItem{{
		ID:          "item-1",
		Description: "API calls",
		Amount:      money.Money{Amount: 1999, Currency: money.USD},
	}}

	svc := serviceWith(t, &fakeTemporal{
		describe: describedAs(enums.WORKFLOW_EXECUTION_STATUS_RUNNING),
		queryWorkflow: func(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
			return encodedState{state: live}, nil
		},
	})

	resp, err := svc.GetBill(context.Background(), live.BillID)
	if err != nil {
		t.Fatalf("GetBill: %v", err)
	}

	if resp.Bill.Status != string(workflow.StatusOpen) {
		t.Errorf("status = %q, want open", resp.Bill.Status)
	}
	if resp.Bill.Total.Display != "19.99" {
		t.Errorf("total = %q, want the live 19.99", resp.Bill.Total.Display)
	}
	if len(resp.Bill.LineItems) != 1 {
		t.Errorf("line items = %d, want 1", len(resp.Bill.LineItems))
	}
	if resp.Charge != nil {
		t.Errorf("charge = %+v, want none on an open bill", resp.Charge)
	}
}
