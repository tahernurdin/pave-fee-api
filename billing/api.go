package billing

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"encore.app/money"
	"encore.app/workflow"
	"encore.dev/beta/errs"
	"encore.dev/rlog"
)

// CreateBill opens a bill for a customer's billing period.
//
// The bill's id doubles as its Temporal workflow id, so "one bill per customer
// per currency per period" is arbitrated by the Temporal server rather than by
// a uniqueness check that could race. A second create for the same three is
// refused with 409 rather than quietly reopening a period that may already have
// been charged.
//
// Temporal can be the whole of that guarantee because a create only ever
// addresses the month in progress — the period comes from the clock below, never
// from the request — so the record it is arbitrated against is at most a month
// old and well inside the retention window. See checkRetention.
//
// Currency is part of that identity, which is what lets a customer be billed in
// USD and GEL over the same month: two bills, each with one unambiguous total,
// rather than one bill whose total is a vector.
//
//encore:api public method=POST path=/bills
func (s *Service) CreateBill(ctx context.Context, params *CreateBillParams) (*CreateBillResponse, error) {
	in, err := ParseCreateBill(params, time.Now(), maxPeriod)
	if err != nil {
		return nil, err
	}

	opts := client.StartWorkflowOptions{
		ID:        in.BillID,
		TaskQueue: taskQueue,

		// All three are load-bearing for "a duplicate create is a 409":
		// ConflictPolicy covers a bill still running under this id, ReusePolicy
		// one that has closed, and without the third ExecuteWorkflow just returns
		// a handle to the existing run and the create answers 201.
		//
		// ALLOW_DUPLICATE_FAILED_ONLY refuses reuse after a run that completed —
		// how every bill closes, the invoice being the return value — but permits
		// it after one that failed or was terminated. Those produced no invoice,
		// and the id is derived, so REJECT_DUPLICATE would leave an operator
		// unwedging a stuck bill no second address to retry at.
		//
		// It permits one id it should not: a run terminated *after* its invoice
		// committed reads identically to one terminated before. Only the store
		// holding that invoice can tell those apart, which is why
		// billstore.Upsert makes the invoice column write-once instead.
		WorkflowIDReusePolicy:                    enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		WorkflowIDConflictPolicy:                 enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}

	run, err := s.client.ExecuteWorkflow(ctx, opts, workflow.BillWorkflow, in)
	if err != nil {
		var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &alreadyStarted) {
			return nil, errs.B().Code(errs.AlreadyExists).
				Meta("bill_id", in.BillID, "currency", string(in.Currency)).
				Msgf("a %s bill already exists for customer %q in period %s",
					in.Currency, in.CustomerID, in.PeriodStart.Format(periodLayout)).Err()
		}
		return nil, temporalError(err, in.BillID)
	}

	rlog.Info("bill opened",
		"bill_id", in.BillID, "run_id", run.GetRunID(),
		"customer_id", in.CustomerID, "currency", in.Currency,
		"period_start", in.PeriodStart, "period_end", in.PeriodEnd)

	return &CreateBillResponse{
		Bill: Bill{
			ID:          in.BillID,
			CustomerID:  in.CustomerID,
			Currency:    string(in.Currency),
			Status:      string(workflow.StatusOpen),
			PeriodStart: in.PeriodStart,
			PeriodEnd:   in.PeriodEnd,
			LineItems:   []LineItem{},
			Total:       toAmount(money.Zero(in.Currency)),
		},
		HTTPStatus: http.StatusCreated,
	}, nil
}

// GetBill returns a bill, open or closed, with its line items and running total.
//
// An open bill is read from the workflow's query handler, so the figures are
// live. A closed bill is read from the workflow's result, which is the invoice
// itself — the same numbers the charge was made against, not a re-derivation.
//
//encore:api public method=GET path=/bills/:id
func (s *Service) GetBill(ctx context.Context, id string) (*GetBillResponse, error) {
	if _, _, _, err := ParseBillID(id); err != nil {
		return nil, err
	}

	// The projection first: a closed bill's invoice is stored there before the
	// workflow completes, so this answers without replaying history and outlives
	// Temporal's retention window. It matches only a closed row carrying an
	// invoice, so an open bill — whose row holds identity and status alone —
	// falls through to the live query below, where its figures actually are.
	//
	// A read that fails is carried rather than returned, which is the point of
	// asking Temporal second: an open bill's figures were never in Postgres, so a
	// database outage must not take out reads of every bill currently accruing.
	// The error surfaces only if Temporal then reports the bill missing — see
	// unreadableBill.
	stored, found, storeErr := storedInvoice(ctx, id)
	if storeErr == nil && found {
		charge := stored.Charge
		return &GetBillResponse{Bill: stored.Bill, Charge: &charge}, nil
	}

	desc, err := s.client.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		return nil, unreadableBill(err, id, storeErr)
	}

	switch status := desc.GetWorkflowExecutionInfo().GetStatus(); status {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		state, err := s.queryBill(ctx, id)
		if err != nil {
			return nil, err
		}
		return &GetBillResponse{Bill: toBill(state)}, nil

	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		invoice, err := s.invoice(ctx, id)
		if err != nil {
			return nil, err
		}
		charge := invoice.Charge
		return &GetBillResponse{Bill: invoice.Bill, Charge: &charge}, nil

	default:
		return nil, endedWithoutInvoice(id, status)
	}
}

// endedWithoutInvoice reports a workflow that is neither running nor completed:
// terminated, cancelled, timed out or failed. There is no invoice and there
// never will be one.
//
// GetBill, CloseBill and a refused add all reach this conclusion from an
// execution status, and temporalError phrases the same news for the fourth route
// to it — waiting on such a run's result — so a dead bill reads identically
// however the caller finds out.
func endedWithoutInvoice(billID string, status enums.WorkflowExecutionStatus) error {
	return errs.B().Code(errs.Internal).
		Meta("bill_id", billID, "workflow_status", status.String()).
		Msgf("bill %q ended without producing an invoice", billID).Err()
}

// AddLineItem accrues a fee onto an open bill.
//
// The item is delivered as a Temporal Update, so the workflow itself accepts or
// refuses it and this call returns once it has been applied: a closed bill or a
// currency mismatch is decided by the bill rather than guessed at from a reading
// taken beforehand, and the response carries the item as the bill now holds it.
//
// Like a close, an add reaches only the month in progress, and needs the bound
// for the same reason: the id arrives in the path, so without one it can name
// any month that ever existed.
//
// id is required, and is what makes retries safe: it travels as the update's own
// id, so the Temporal server answers a retried add with the first update's
// result rather than delivering it twice. See AddLineItemParams.ID.
//
//encore:api public method=POST path=/bills/:id/items
func (s *Service) AddLineItem(ctx context.Context, id string, params *AddLineItemParams) (*AddLineItemResponse, error) {
	// The bill's currency comes out of its own id, which is where CreateBill put
	// it, so this endpoint needs no read: the one bill fact it wants is already
	// in the path parameter.
	_, currency, period, err := ParseBillID(id)
	if err != nil {
		return nil, err
	}

	// The period is in that id too, and only the month in progress can accept an
	// item. An add to an earlier month was refused either way — the period-end
	// timer closed that bill — but left to Temporal the refusal drifts from 409
	// to 404 as retention lapses, and the 404 contradicts the GET that still
	// serves the bill from the projection. Deciding it here gives one answer.
	if err := EnsureCurrentPeriod(id, period, time.Now()); err != nil {
		return nil, err
	}

	item, err := ParseLineItem(params, currency)
	if err != nil {
		return nil, err
	}

	handle, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: id,
		UpdateName: workflow.AddLineItemUpdate,
		Args:       []any{item},

		// The one field that makes a retry replay rather than fail. An update id
		// is unique within a workflow, so the server answers a resent add with
		// the first one's outcome instead of delivering it again — and a retry
		// landing mid-flight attaches to it rather than racing it. The scope
		// needs no arranging: the workflow is the bill, and an item id is unique
		// per bill.
		//
		// What the server cannot dedupe is an add sent over the signal transport
		// or resent under a fresh update id. The workflow's own dedupe refuses
		// those, and is the only source of the 409 now.
		UpdateID: item.ID,

		// Wait for the handler, not merely for the server to admit the update.
		// Returning at Accepted would leave the outcome unknown, which is the
		// entire reason for using an update here.
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return nil, s.addLineItemError(ctx, err, id)
	}

	var applied workflow.LineItem
	if err := handle.Get(ctx, &applied); err != nil {
		return nil, s.addLineItemError(ctx, err, id)
	}

	rlog.Info("line item accrued",
		"bill_id", id, "item_id", applied.ID, "amount", applied.Amount.String())

	return &AddLineItemResponse{
		BillID: id,
		ItemID: applied.ID,
		Item:   toLineItem(applied),
	}, nil
}

// CloseBill ends the billing period and returns the final invoice: the total
// being charged and every line item being charged.
//
// It is idempotent within the period it can address. Closing a bill that is
// already closed is the same request arriving twice, not an error, and returns
// the invoice produced the first time. Once the month has ended the bill is
// closed by the period-end timer and no longer reachable here at all — that is
// a 409 pointing at GET /bills/:id, which is the endpoint that keeps serving
// the invoice for as long as it exists.
//
//encore:api public method=POST path=/bills/:id/close
func (s *Service) CloseBill(ctx context.Context, id string) (*CloseBillResponse, error) {
	_, _, period, err := ParseBillID(id)
	if err != nil {
		return nil, err
	}

	// A close names a month, and only the month in progress can still need one:
	// the period-end timer has already closed anything earlier, so GET /bills/:id
	// is where its invoice is. Refusing it here, before any I/O, keeps this
	// endpoint addressing the same span of months CreateBill does.
	if err := EnsureCurrentPeriod(id, period, time.Now()); err != nil {
		return nil, err
	}

	// Ask what the bill is before telling it to do anything, the same shape
	// GetBill uses and for the same reason: the execution status is the bill's
	// state, so branching on it directly says what this endpoint does instead of
	// leaving a reader to infer it from which error came back. It also gives a
	// terminated bill a branch of its own, rather than a diagnosis inferred from
	// the error of waiting on its result.
	desc, err := s.client.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		return nil, temporalError(err, id)
	}

	switch status := desc.GetWorkflowExecutionInfo().GetStatus(); status {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		// Open, or sealed and still collecting — both are RUNNING here, and the
		// workflow refuses a second close itself, so this is safe either way.
		if err := s.client.SignalWorkflow(ctx, id, "", workflow.CloseBillSignal,
			workflow.CloseBillRequest{Reason: workflow.CloseReasonManual}); err != nil {
			// The bill completed between the two calls — the period-end timer
			// firing, or a concurrent close. Nothing was lost: it is closed, which
			// is what this request wanted, and its result is read below. Describe
			// has already established the execution exists, so a NotFound here
			// cannot mean an unknown bill and needs no second lookup.
			var notFound *serviceerror.NotFound
			if !errors.As(err, &notFound) {
				return nil, errs.WrapCode(err, errs.Unavailable, "could not close bill")
			}
		}

	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		// Already closed. There is nothing to signal — the invoice is the
		// workflow's return value and is read below, which is what makes a
		// repeated close the same answer rather than an error.

	default:
		return nil, endedWithoutInvoice(id, status)
	}

	// Block on the workflow's result. This is the point of modelling the bill
	// as a workflow: the invoice is the workflow's return value, so there is no
	// polling loop and no eventually-consistent read.
	invoice, err := s.invoice(ctx, id)
	if err != nil {
		return nil, err
	}

	rlog.Info("bill closed",
		"bill_id", id, "total", invoice.Bill.Total.Display,
		"currency", invoice.Bill.Currency, "charge", invoice.Charge.Status)

	return &CloseBillResponse{Invoice: invoice}, nil
}

// ListBills lists open and closed bills.
//
// This reads the projection the bill workflows maintain, so every filter runs
// in SQL and a page is exactly a page. A summary carries the total but not the
// line items — fetch a bill by id for those.
//
// A listing can be narrowed by status, by customer and by period: from=2026-01
// with to=2026-06 is the first half of that year, from equal to to is a single
// month, and either bound stands on its own.
//
//encore:api public method=GET path=/bills
func (s *Service) ListBills(ctx context.Context, params *ListBillsParams) (*ListBillsResponse, error) {
	q, err := ParseListParams(params)
	if err != nil {
		return nil, err
	}

	cursor, err := decodePageToken(params.PageToken)
	if err != nil {
		return nil, err
	}

	bills, next, err := listBills(ctx, q, cursor)
	if err != nil {
		return nil, err
	}

	return &ListBillsResponse{
		Bills:         bills,
		NextPageToken: encodePageToken(next),
	}, nil
}

// queryBill reads live state from the workflow's query handler. Temporal serves
// queries against closed workflows too, by replaying their history, so this
// works for a closed bill as well as an open one.
func (s *Service) queryBill(ctx context.Context, billID string) (workflow.BillState, error) {
	encoded, err := s.client.QueryWorkflow(ctx, billID, "", workflow.GetBillQuery)
	if err != nil {
		return workflow.BillState{}, temporalError(err, billID)
	}

	var state workflow.BillState
	if err := encoded.Get(&state); err != nil {
		return workflow.BillState{}, errs.WrapCode(err, errs.Internal, "could not decode bill state")
	}
	return state, nil
}

// invoice waits for the bill's workflow to complete and returns its result.
func (s *Service) invoice(ctx context.Context, billID string) (Invoice, error) {
	var result workflow.Invoice
	if err := s.client.GetWorkflow(ctx, billID, "").Get(ctx, &result); err != nil {
		return Invoice{}, temporalError(err, billID)
	}
	return Invoice{Bill: toBill(result.Bill), Charge: toCharge(result.Charge)}, nil
}

// addLineItemError maps a refused add onto the status it deserves.
//
// The rules live in the workflow that owns them; this only translates the error
// type the validator chose, so there is one copy of "when may an item be added"
// rather than one here and one there. Anything that is not a refusal is
// infrastructure and falls through to the shared Temporal mapping.
func (s *Service) addLineItemError(ctx context.Context, err error, billID string) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		switch appErr.Type() {
		case workflow.ErrTypeClosedBill:
			// Requirement 4, decided by the bill itself: well-formed, permitted,
			// and in conflict with the resource's state, which is what 409 is
			// for. The status is deliberately not repeated as metadata — this
			// branch covers both closing and closed, so a fixed value would be
			// wrong some of the time, and the workflow's message names the state
			// it was actually in.
			return errs.B().Code(errs.Aborted).
				Meta("bill_id", billID).
				Msg(appErr.Message()).Err()

		case workflow.ErrTypeDuplicateItem:
			// A key the bill already holds, arriving by a route the server could
			// not dedupe — signalled in and then updated, or resent under a fresh
			// update id. A plain retry never lands here, since the item id is the
			// update id. The fee is not accrued twice and the caller is told
			// which key it collided with.
			return errs.B().Code(errs.AlreadyExists).
				Meta("bill_id", billID).Msg(appErr.Message()).Err()

		case workflow.ErrTypeCurrencyMismatch, workflow.ErrTypeInvalidItem:
			// Encore's errs has no 422, so these are 400 invalid_argument.
			return errs.B().Code(errs.InvalidArgument).
				Meta("bill_id", billID).Msg(appErr.Message()).Err()
		}
	}

	// The other way a closed bill refuses an add, and the one the workflow never
	// sees: once it has *completed* there is no validator left to run, so
	// Temporal reports the update exactly as it reports one aimed at a bill that
	// never existed — NotFound. Describe tells the two apart.
	//
	// What it answers with decides this, not the bare fact that it answered. Only
	// COMPLETED means closed. A run terminated or timed out produced no invoice
	// and left the month re-creatable — the point of ALLOW_DUPLICATE_FAILED_ONLY
	// above — so calling it closed would stop the caller doing the one thing that
	// would get the fee billed.
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		if desc, describeErr := s.client.DescribeWorkflowExecution(ctx, billID, ""); describeErr == nil {
			switch status := desc.GetWorkflowExecutionInfo().GetStatus(); status {
			case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
				return errs.B().Code(errs.Aborted).
					Meta("bill_id", billID, "status", string(workflow.StatusClosed)).
					Msgf("bill %q is %s and can no longer accept line items",
						billID, workflow.StatusClosed).Err()

			case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
				// A replacement create landed between the refusal and this
				// lookup, which only a run that ended without an invoice permits.
				// The item is not on the bill now open, so this is a retry rather
				// than a refusal.
				return errs.B().Code(errs.Unavailable).Meta("bill_id", billID).
					Msgf("bill %q was reopened while the item was being added", billID).Err()

			default:
				return endedWithoutInvoice(billID, status)
			}
		}
	}

	return temporalError(err, billID)
}

// unreadableBill maps a Temporal failure that followed a projection read which
// itself failed.
//
// A 404 is the truth only when both copies of the bill were actually consulted.
// Temporal forgets a closed bill when retention lapses, which is exactly the
// case the projection exists to cover — so with Postgres unreadable, "not found"
// would be a confident lie about a bill that is sitting in a table nobody could
// reach. The projection's own error surfaces instead, and the caller gets a 500
// it should retry rather than a 404 it would believe.
//
// Any other Temporal failure is its own answer and stands: a terminated bill is
// terminated whether or not the database was up.
func unreadableBill(err error, billID string, storeErr error) error {
	mapped := temporalError(err, billID)
	if storeErr != nil && errs.Code(mapped) == errs.NotFound {
		return storeErr
	}
	return mapped
}

// temporalError maps a Temporal client error onto an Encore error code.
func temporalError(err error, billID string) error {
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return errs.B().Code(errs.NotFound).Meta("bill_id", billID).
			Msgf("bill %q not found", billID).Err()
	}

	var invalidArgument *serviceerror.InvalidArgument
	if errors.As(err, &invalidArgument) {
		return errs.WrapCode(err, errs.InvalidArgument, "temporal rejected the request")
	}

	// A terminated, cancelled, timed-out or failed workflow is a permanent
	// state: there is no invoice and there never will be one. Reporting it as
	// Unavailable would invite the client to retry forever. GetBill reaches the
	// same conclusion from the execution status; this is the path taken when
	// the news arrives as an error from waiting on the result instead.
	var (
		terminated   *temporal.TerminatedError
		canceled     *temporal.CanceledError
		timedOut     *temporal.TimeoutError
		workflowFail *temporal.WorkflowExecutionError
	)
	if errors.As(err, &terminated) || errors.As(err, &canceled) ||
		errors.As(err, &timedOut) || errors.As(err, &workflowFail) {
		return errs.B().Code(errs.Internal).Cause(err).Meta("bill_id", billID).
			Msgf("bill %q ended without producing an invoice", billID).Err()
	}

	return errs.WrapCode(err, errs.Unavailable, "temporal request failed")
}

func toAmount(m money.Money) Amount {
	return Amount{
		MinorUnits: m.Amount,
		Display:    m.Decimal(),
		Currency:   string(m.Currency),
	}
}

// toLineItem renders one accrued item. AddLineItem returns a single item and
// toBill returns a bill's worth, and both go through here so the two spellings
// of the same object cannot drift.
func toLineItem(item workflow.LineItem) LineItem {
	return LineItem{
		ID:          item.ID,
		Description: item.Description,
		Amount:      toAmount(item.Amount),
		AddedAt:     item.AddedAt,
	}
}

func toBill(state workflow.BillState) Bill {
	items := make([]LineItem, len(state.LineItems))
	for i, item := range state.LineItems {
		items[i] = toLineItem(item)
	}

	return Bill{
		ID:          state.BillID,
		CustomerID:  state.CustomerID,
		Currency:    string(state.Currency),
		Status:      string(state.Status),
		PeriodStart: state.PeriodStart,
		PeriodEnd:   state.PeriodEnd,
		LineItems:   items,
		Total:       toAmount(state.Total),
		ClosedAt:    state.ClosedAt,
		CloseReason: string(state.CloseReason),
	}
}

func toCharge(result workflow.ChargeResult) Charge {
	return Charge{
		Status:      string(result.Status),
		Reference:   result.Reference,
		Error:       result.Error,
		AttemptedAt: result.AttemptedAt,
	}
}

// moneyDisplay renders a projected total, whose currency arrives as the plain
// string the row carries rather than as a typed Currency. An unrecognised code
// falls back to raw minor units rather than inventing a decimal point.
func moneyDisplay(minorUnits int64, currency string) string {
	return money.Money{Amount: minorUnits, Currency: money.Currency(currency)}.Decimal()
}
