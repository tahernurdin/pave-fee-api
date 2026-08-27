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

const testBillID = "bill::cust_42::USD::2026-08"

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

// A month whose invoice is already sealed does not reopen — and the check that
// says so has to be the projection rather than the reuse policy. The policy is
// enforced against Temporal's execution record, which retention eventually
// takes; once it is gone a create for the same month would start a fresh run
// under the same id, and that run's close would overwrite an invoice that has
// already been charged.
//
// The fake has no methods wired, so any call into Temporal fails the test at the
// call site: this asserts the create was refused before it ever got there.
func TestCreateBillRefusesAMonthWhoseInvoiceIsSealed(t *testing.T) {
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

	svc := serviceWith(t, &fakeTemporal{})

	_, err := svc.CreateBill(context.Background(),
		&CreateBillParams{CustomerID: "cust_sealed", Currency: "USD"})

	requireCode(t, err, errs.AlreadyExists)
	if meta := errs.Meta(err); meta["status"] != string(workflow.StatusClosed) {
		t.Errorf("error metadata = %v, want the bill reported closed", meta)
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
	if meta := errs.Meta(err); meta["status"] != string(workflow.StatusClosing) {
		t.Errorf("error metadata = %v, want the bill reported closing", meta)
	}
}

// The other way a closed bill refuses an add, and the one no validator can
// report: the workflow has *completed*, so there is nothing left to run one and
// Temporal answers NotFound — the same error an unknown bill gives. Describe
// tells them apart, and a bill that exists can only mean it closed. 409, not
// 404.
func TestAddLineItemRejectsACompletedBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		updateWorkflow: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			return nil, serviceerror.NewNotFound("workflow execution already completed")
		},
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{}, nil
		},
	})

	_, err := svc.AddLineItem(context.Background(), testBillID, validItem())

	requireCode(t, err, errs.Aborted)
	if meta := errs.Meta(err); meta["status"] != string(workflow.StatusClosed) {
		t.Errorf("error metadata = %v, want the bill reported closed", meta)
	}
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

// An id already on the bill is 409 already_exists — the same code, and the same
// rule, as a second create for a bill that already exists. The message carries
// the accrued amount, because Encore's error metadata does not reach the client
// and a caller that retried after a timeout needs to know what it is looking at.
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
// This is the NotFound/Describe dance: Temporal reports a signal to a completed
// workflow and a signal to a workflow that never existed identically, so the
// endpoint asks Describe which it is. Describe succeeding means the execution
// exists and is simply finished, and the invoice is still readable.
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
		signalWorkflow: func(context.Context, string, string, string, any) error {
			return serviceerror.NewNotFound("workflow execution already completed")
		},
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
		t.Errorf("Describe called %d times, want exactly 1 to disambiguate the NotFound", describeCalls)
	}
	if got := resp.Invoice.Bill.Total.MinorUnits; got != 2150 {
		t.Errorf("total = %d, want the original invoice's 2150", got)
	}
	if resp.Invoice.Charge.Status != string(workflow.ChargeSucceeded) {
		t.Errorf("charge = %q, want the original outcome", resp.Invoice.Charge.Status)
	}
}

// The dance above works only while the history is still there. Once retention
// has taken it, there is no execution to signal and none to describe, and the
// endpoint has to answer from the sealed invoice instead — the same copy GetBill
// serves, so the two cannot come to disagree about one closed bill.
//
// The fake has no methods wired, so any call into Temporal fails the test at the
// call site: this asserts the answer came from the projection and nowhere else.
func TestCloseBillAnswersAPurgedBillFromTheProjection(t *testing.T) {
	t.Parallel()

	const billID = "bill::cust_purged::USD::2026-08"

	periodStart := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	closedAt := time.Date(2026, 8, 26, 2, 27, 0, 0, time.UTC)

	sealed := openBill()
	sealed.BillID = billID
	sealed.CustomerID = "cust_purged"
	sealed.Status = workflow.StatusClosed
	sealed.CloseReason = workflow.CloseReasonManual
	sealed.PeriodStart = periodStart
	sealed.PeriodEnd = periodStart.AddDate(0, 1, 0)
	sealed.OpenedAt = periodStart
	sealed.ClosedAt = &closedAt
	sealed.Total = money.Money{Amount: 2150, Currency: money.USD}

	charge := workflow.ChargeResult{Status: workflow.ChargeSucceeded, Reference: "ch_sealed"}
	if err := store.Upsert(context.Background(), sealed, &charge); err != nil {
		t.Fatalf("seed the projection: %v", err)
	}

	svc := serviceWith(t, &fakeTemporal{})

	resp, err := svc.CloseBill(context.Background(), billID)
	if err != nil {
		t.Fatalf("CloseBill: %v", err)
	}

	if got := resp.Invoice.Bill.Total.MinorUnits; got != 2150 {
		t.Errorf("total = %d, want the sealed invoice's 2150", got)
	}
	if got := resp.Invoice.Bill.Status; got != string(workflow.StatusClosed) {
		t.Errorf("status = %q, want closed", got)
	}
	if got := resp.Invoice.Charge.Reference; got != "ch_sealed" {
		t.Errorf("charge reference = %q, want the sealed ch_sealed", got)
	}

	// The promise this exists to keep: both endpoints, one answer.
	gotBill, err := svc.GetBill(context.Background(), billID)
	if err != nil {
		t.Fatalf("GetBill: %v", err)
	}
	if gotBill.Bill.Total.MinorUnits != resp.Invoice.Bill.Total.MinorUnits {
		t.Errorf("GetBill total = %d, CloseBill total = %d, want the same closed bill",
			gotBill.Bill.Total.MinorUnits, resp.Invoice.Bill.Total.MinorUnits)
	}
}

// The other half of the same dance. Describe also failing with NotFound means
// the bill genuinely does not exist, which is a 404 rather than a successful
// idempotent close.
func TestCloseBillReportsAnUnknownBill(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		signalWorkflow: func(context.Context, string, string, string, any) error {
			return serviceerror.NewNotFound("no such execution")
		},
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return nil, serviceerror.NewNotFound("no such execution")
		},
	})

	_, err := svc.CloseBill(context.Background(), testBillID)
	requireCode(t, err, errs.NotFound)
}

// A bill whose workflow was terminated or timed out has no invoice and never
// will. Reporting it as open or closed would both be untrue, so the endpoint
// says so plainly rather than inventing a state.
func TestGetBillRefusesAWorkflowInAnUnexpectedState(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED,
				},
			}, nil
		},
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
		describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			return &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
				},
			}, nil
		},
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
