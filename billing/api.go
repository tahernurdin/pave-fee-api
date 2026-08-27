package billing

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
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
// Temporal cannot be the whole of that guarantee, though, because it enforces
// it against the execution record and that record is on a retention clock. The
// half that has to outlive retention — a month whose invoice is already issued
// does not reopen — is read from the projection below, which is the same copy
// GetBill and CloseBill answer from.
//
// Currency is part of that identity, which is what lets a customer be billed in
// USD and GEL over the same month: two bills, each with one currency and one
// unambiguous total, rather than one bill whose total is a vector.
//
// The period is not a parameter: a bill covers the UTC calendar month it is
// created in. Development environments can cap it via Config.MaxPeriodSeconds
// so the period-end timer can be watched firing.
//
//encore:api public method=POST path=/bills
func (s *Service) CreateBill(ctx context.Context, params *CreateBillParams) (*CreateBillResponse, error) {
	in, err := ParseCreateBill(params, time.Now(), maxPeriod)
	if err != nil {
		return nil, err
	}

	// An issued invoice is immutable, and this is the check that says so for
	// longer than Temporal remembers the bill. A row with an invoice on it means
	// the month was sealed and its charge settled, so the period is finished
	// whatever the reuse policy below still knows about the run.
	//
	// An open bill has a row here too, with no invoice on it, so it falls
	// through to the start below and is refused there as a running duplicate.
	if _, sealed, err := storedInvoice(ctx, in.BillID); err != nil {
		return nil, err
	} else if sealed {
		return nil, errs.B().Code(errs.AlreadyExists).
			Meta("bill_id", in.BillID, "currency", string(in.Currency),
				"status", string(workflow.StatusClosed)).
			Msgf("the %s bill for customer %q in period %s is closed; a billed period does not reopen",
				in.Currency, in.CustomerID, in.PeriodStart.Format(periodLayout)).Err()
	}

	opts := client.StartWorkflowOptions{
		ID:        in.BillID,
		TaskQueue: taskQueue,

		// Three settings are needed to make a duplicate create a 409, and all
		// three are easy to miss.
		//
		// ConflictPolicy governs a *running* bill with this id: FAIL is what
		// makes a create for a month that is still open a 409 instead of a
		// second handle on the run already serving it.
		//
		// ReusePolicy governs a bill with this id that has *closed*.
		// ALLOW_DUPLICATE_FAILED_ONLY refuses reuse after a run that completed —
		// which is how every bill closes, the invoice being the workflow's
		// return value — and permits it after one that failed, timed out or was
		// terminated. Those runs produced no invoice, and the id is derived from
		// customer, currency and month, so there is no second address to retry
		// at: under REJECT_DUPLICATE an operator terminating a bill wedged on a
		// database outage would burn that customer-month for good. The stricter
		// policy protects nothing the completed case does not already cover, and
		// spends the only recovery route there is to do it.
		//
		// Neither policy is enough on its own, because ExecuteWorkflow defaults
		// to *not* reporting the collision: without the third setting it returns
		// a handle to the existing run and the call looks like a success, so a
		// repeated create would answer 201 and the caller would never learn the
		// bill was already open.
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

	// The projection first. A closed bill's invoice is stored there by the
	// workflow before it completes, so this answers without replaying history
	// and keeps answering after Temporal's retention window has taken the
	// history away.
	//
	// An open bill has a row too, written when it opened, but that row carries
	// only identity, period and status — its items and running total are still
	// accruing inside the workflow and reach the projection when the bill seals.
	// storedInvoice matches only a closed row with an invoice, so an open bill
	// finds nothing here and falls through to the live query below, which is the
	// only place its current figures exist.
	if invoice, found, err := storedInvoice(ctx, id); err != nil {
		return nil, err
	} else if found {
		charge := invoice.Charge
		return &GetBillResponse{Bill: invoice.Bill, Charge: &charge}, nil
	}

	desc, err := s.client.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		return nil, temporalError(err, id)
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
		// Terminated, timed out, or failed. There is no invoice to report and
		// pretending otherwise would be worse than saying so plainly.
		return nil, errs.B().Code(errs.Internal).
			Meta("bill_id", id, "workflow_status", status.String()).
			Msgf("bill %q is in an unexpected state", id).Err()
	}
}

// AddLineItem accrues a fee onto an open bill.
//
// The item is delivered as a Temporal Update, so the workflow itself accepts or
// refuses it and this call returns once it has been applied. A closed bill and a
// currency mismatch come back as the status they deserve, decided by the bill
// rather than guessed at from a reading taken beforehand — and the response
// carries the line item as the bill now holds it.
//
// Supply id to make retries safe. The workflow dedupes on that key, so a
// retried add cannot double-charge — the repeat is refused with 409, naming the
// amount already on the bill, the same way a second create for an existing bill
// is refused. A client retrying after a timeout should read that as "already
// applied" rather than as a failure. Without an id the server generates one per
// call, which makes a retry a second item.
//
//encore:api public method=POST path=/bills/:id/items
func (s *Service) AddLineItem(ctx context.Context, id string, params *AddLineItemParams) (*AddLineItemResponse, error) {
	// The bill's currency comes out of its own id, which is where CreateBill put
	// it. That is what retires the query this endpoint used to make: the only
	// bill fact it needed was already in the path parameter, and a query — unlike
	// an update — cannot be answered at all unless a worker is polling.
	_, currency, _, err := ParseBillID(id)
	if err != nil {
		return nil, err
	}

	item, err := ParseLineItem(params, currency, uuid.NewString())
	if err != nil {
		return nil, err
	}

	handle, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: id,
		UpdateName: workflow.AddLineItemUpdate,
		Args:       []any{item},

		// Wait for the handler to finish rather than merely for the server to
		// admit the update. Returning at Accepted would put us back where the
		// signal was — durably recorded, outcome unknown — and the outcome is
		// the entire reason for using an update here.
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
// It is idempotent. Closing a bill that is already closed is the same request
// arriving twice, not an error, and returns the invoice that was produced the
// first time — for as long as the invoice exists, not for as long as Temporal
// keeps the history.
//
//encore:api public method=POST path=/bills/:id/close
func (s *Service) CloseBill(ctx context.Context, id string) (*CloseBillResponse, error) {
	if _, _, _, err := ParseBillID(id); err != nil {
		return nil, err
	}

	// The projection first, exactly as GetBill does it and for the same reason.
	// Without this the idempotency promised above would outlive only the
	// retention window: once the history is purged there is no execution left to
	// signal and none to describe, so a second close would answer 404 for a bill
	// GetBill is still returning happily. Two endpoints, two answers about one
	// closed bill.
	//
	// An open bill has a row here too, but no invoice on it, so it finds nothing
	// and falls through to the close below. Finding one means the bill is sealed
	// and its charge already settled — the workflow writes the invoice before it
	// completes — so there is nothing left to do but repeat the answer.
	if invoice, found, err := storedInvoice(ctx, id); err != nil {
		return nil, err
	} else if found {
		return &CloseBillResponse{Invoice: invoice}, nil
	}

	err := s.client.SignalWorkflow(ctx, id, "", workflow.CloseBillSignal,
		workflow.CloseBillRequest{Reason: workflow.CloseReasonManual})
	if err != nil {
		// Temporal reports a signal to an unknown workflow and a signal to a
		// completed one identically, as NotFound. Describe tells them apart: if
		// the execution exists it is simply already closed, which is fine.
		var notFound *serviceerror.NotFound
		if !errors.As(err, &notFound) {
			return nil, errs.WrapCode(err, errs.Unavailable, "could not close bill")
		}
		if _, describeErr := s.client.DescribeWorkflowExecution(ctx, id, ""); describeErr != nil {
			return nil, temporalError(describeErr, id)
		}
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
// The rules live in the workflow, which is the thing that owns them; this
// translates the error type the validator chose. That split is the point: there
// is one copy of "when may an item be added", not a copy here and a copy there
// that can drift apart.
//
// Anything that is not a refusal is infrastructure, and falls through to the
// shared Temporal mapping.
func (s *Service) addLineItemError(ctx context.Context, err error, billID string) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		switch appErr.Type() {
		case workflow.ErrTypeClosedBill:
			// Requirement 4, decided by the bill itself: it was sealed and still
			// collecting when the update arrived. The request is well-formed and
			// the caller is permitted; it conflicts with the resource's state,
			// which is what 409 is for. errs.Aborted maps to it.
			return errs.B().Code(errs.Aborted).
				Meta("bill_id", billID, "status", string(workflow.StatusClosing)).
				Msg(appErr.Message()).Err()

		case workflow.ErrTypeDuplicateItem:
			// The same answer CreateBill gives for a bill that already exists.
			// One rule across the API: if the thing is already there, you are
			// told so rather than handed a success you have to inspect.
			return errs.B().Code(errs.AlreadyExists).
				Meta("bill_id", billID).Msg(appErr.Message()).Err()

		case workflow.ErrTypeCurrencyMismatch, workflow.ErrTypeInvalidItem:
			// Encore's errs has no 422, so these are 400 invalid_argument.
			return errs.B().Code(errs.InvalidArgument).
				Meta("bill_id", billID).Msg(appErr.Message()).Err()
		}
	}

	// The other way a closed bill refuses an add, and the one the workflow never
	// sees: once it has *completed* there is nothing left to run a validator, so
	// Temporal reports the update the same way it reports an update to a bill
	// that never existed — NotFound. Describe tells the two apart. This is the
	// same dance CloseBill does, and it costs a round trip only on the error
	// path.
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		if _, describeErr := s.client.DescribeWorkflowExecution(ctx, billID, ""); describeErr == nil {
			return errs.B().Code(errs.Aborted).
				Meta("bill_id", billID, "status", string(workflow.StatusClosed)).
				Msgf("bill %q is %s and can no longer accept line items",
					billID, workflow.StatusClosed).Err()
		}
	}

	return temporalError(err, billID)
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
