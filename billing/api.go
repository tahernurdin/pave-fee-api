package billing

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"encore.app/billing/money"
	"encore.app/billing/workflow"
	"encore.dev/beta/errs"
	"encore.dev/rlog"
)

// CreateBill opens a bill for a customer's billing period.
//
// The bill's id doubles as its Temporal workflow id, so "one bill per customer
// per currency per period" is enforced by the Temporal server rather than by a
// uniqueness check we have to remember to perform. A second create for the same
// three is refused with 409 rather than quietly reopening a period that may
// already have been charged.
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

	opts := client.StartWorkflowOptions{
		ID:        in.BillID,
		TaskQueue: taskQueue,

		// Three settings are needed to make a duplicate create a 409, and all
		// three are easy to miss.
		//
		// ReusePolicy governs a *closed* bill with this id: REJECT_DUPLICATE
		// means a month that has already been charged can never be reopened.
		// ConflictPolicy governs a *running* bill with this id.
		//
		// Neither is enough on its own, because ExecuteWorkflow defaults to
		// *not* reporting the collision: without the third setting it returns a
		// handle to the existing run and the call looks like a success, so a
		// repeated create would answer 201 and the caller would never learn the
		// bill was already open.
		WorkflowIDReusePolicy:                    enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy:                 enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}
	if s.searchAttributes {
		opts.TypedSearchAttributes = temporal.NewSearchAttributes(
			temporal.NewSearchAttributeKeyKeyword(CustomerIDSearchAttribute).ValueSet(in.CustomerID),
		)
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
// The item is delivered to the bill's workflow as a Temporal signal, which the
// server durably records before this call returns — hence 202 Accepted rather
// than 201 Created. The item is guaranteed to be applied, but a GET issued in
// the same instant may not show it yet.
//
// Supply id to make retries safe. Signal delivery is at-least-once and the
// workflow dedupes on that key, so a retried add cannot double-charge. Without
// one the server generates a fresh id per call, which makes a retry a second
// item.
//
//encore:api public method=POST path=/bills/:id/items
func (s *Service) AddLineItem(ctx context.Context, id string, params *AddLineItemParams) (*AddLineItemResponse, error) {
	if _, _, _, err := ParseBillID(id); err != nil {
		return nil, err
	}

	// Query first, for two reasons: it tells us the bill's currency, which the
	// item has to match, and it turns "the bill is already closed" into a clean
	// 409 instead of a signal that silently lands nowhere.
	state, err := s.queryBill(ctx, id)
	if err != nil {
		return nil, err
	}
	if state.Status != workflow.StatusOpen {
		return nil, closedBillError(id, state.Status)
	}

	item, err := ParseLineItem(params, state.Currency, uuid.NewString())
	if err != nil {
		return nil, err
	}

	if err := s.client.SignalWorkflow(ctx, id, "", workflow.AddLineItemSignal, item); err != nil {
		// The bill can close between the query above and this signal. Temporal
		// reports a signal to a completed workflow as NotFound, and we have
		// just seen this bill exist, so that means it closed underneath us.
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, closedBillError(id, workflow.StatusClosed)
		}
		return nil, errs.WrapCode(err, errs.Unavailable, "could not add line item")
	}

	rlog.Info("line item accepted",
		"bill_id", id, "item_id", item.ID, "amount", item.Amount.String())

	return &AddLineItemResponse{
		BillID:     id,
		ItemID:     item.ID,
		HTTPStatus: http.StatusAccepted,
	}, nil
}

// CloseBill ends the billing period and returns the final invoice: the total
// being charged and every line item being charged.
//
// It is idempotent. Closing a bill that is already closed is the same request
// arriving twice, not an error, and returns the invoice that was produced the
// first time.
//
//encore:api public method=POST path=/bills/:id/close
func (s *Service) CloseBill(ctx context.Context, id string) (*CloseBillResponse, error) {
	if _, _, _, err := ParseBillID(id); err != nil {
		return nil, err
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
// This reads Temporal's visibility index rather than a read model of our own.
// The index knows a workflow's identity, timing and status but not its internal
// state, so a summary carries no line items or total — fetch a bill by id for
// those.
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

	token, err := decodePageToken(params.PageToken)
	if err != nil {
		return nil, err
	}

	// Filter by customer at the server when the search attribute registered
	// successfully; otherwise fall back to filtering the page here.
	serverSideCustomerID := ""
	if s.searchAttributes {
		serverSideCustomerID = q.CustomerID
	}

	// The filters that run here rather than at the server — the customer, when
	// the search attribute is missing, and the period, always — can empty a
	// whole Temporal page. Returning that as an empty page with a continuation
	// token would make the caller drive the paging loop, so keep fetching until
	// the page has something in it — bounded, so one request can never turn
	// into an unbounded scan of the archive.
	bills := make([]BillSummary, 0, q.PageSize)
	nextToken := token

	for range maxListFetches {
		resp, err := s.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         visibilityQuery(q.Status, serverSideCustomerID, q.Months),
			PageSize:      int32(q.PageSize),
			NextPageToken: nextToken,
		})
		if err != nil {
			return nil, errs.WrapCode(err, errs.Unavailable, "could not list bills")
		}

		for _, execution := range resp.GetExecutions() {
			summary, ok := toBillSummary(execution)
			switch {
			case !ok:
				continue
			case serverSideCustomerID == "" && q.CustomerID != "" && summary.CustomerID != q.CustomerID:
				continue
			case !q.Months.Contains(summary.Period):
				// The server was asked for a slightly wider StartTime window
				// than the range; this is the exact answer, by the period the
				// bill carries in its own id.
				continue
			}
			bills = append(bills, summary)
		}

		nextToken = resp.GetNextPageToken()
		if len(bills) >= q.PageSize || len(nextToken) == 0 {
			break
		}
	}

	return &ListBillsResponse{
		Bills:         bills,
		NextPageToken: encodePageToken(nextToken),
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

// closedBillError is requirement 4: a closed bill has been charged, so it can no
// longer accept line items. errs.Aborted maps to 409 Conflict.
func closedBillError(billID string, status workflow.Status) error {
	return errs.B().Code(errs.Aborted).
		Meta("bill_id", billID, "status", string(status)).
		Msgf("bill %q is %s and can no longer accept line items", billID, status).Err()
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

func toBill(state workflow.BillState) Bill {
	items := make([]LineItem, len(state.LineItems))
	for i, item := range state.LineItems {
		items[i] = LineItem{
			ID:          item.ID,
			Description: item.Description,
			Amount:      toAmount(item.Amount),
			AddedAt:     item.AddedAt,
		}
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

// toBillSummary projects a visibility record onto a summary, reporting false
// for anything that is not one of our bills.
func toBillSummary(execution *workflowpb.WorkflowExecutionInfo) (BillSummary, bool) {
	id := execution.GetExecution().GetWorkflowId()
	customerID, currency, period, err := ParseBillID(id)
	if err != nil {
		// Should not happen given the WorkflowType filter, but skipping one row
		// beats failing the whole listing.
		return BillSummary{}, false
	}

	summary := BillSummary{
		ID:         id,
		CustomerID: customerID,
		Currency:   string(currency),
		Period:     period,
		Status:     summaryStatus(execution.GetStatus()),
		StartedAt:  execution.GetStartTime().AsTime(),
	}
	if closeTime := execution.GetCloseTime(); closeTime != nil {
		at := closeTime.AsTime()
		summary.ClosedAt = &at
	}
	return summary, true
}

// summaryStatus maps a workflow execution status onto the bill vocabulary.
func summaryStatus(status enums.WorkflowExecutionStatus) string {
	switch status {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		return string(workflow.StatusOpen)
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return string(workflow.StatusClosed)
	default:
		// Terminated, failed, timed out: report it rather than forcing it into
		// open or closed, both of which would be untrue.
		return strings.ToLower(strings.TrimPrefix(status.String(), "WORKFLOW_EXECUTION_STATUS_"))
	}
}

func encodePageToken(token []byte) string {
	if len(token) == 0 {
		return ""
	}
	return base64.URLEncoding.EncodeToString(token)
}

func decodePageToken(token string) ([]byte, error) {
	if token == "" {
		return nil, nil
	}
	decoded, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return nil, errs.B().Code(errs.InvalidArgument).Msg("malformed page_token").Err()
	}
	return decoded, nil
}
