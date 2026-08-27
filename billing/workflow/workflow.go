// Package workflow holds the deterministic core of the fees API: a monthly
// bill modelled as a single Temporal workflow.
//
// Nothing in this package imports encore.dev. Workflow code must be
// deterministic and replayable, which rules out wall-clock reads, random
// sources, and calls into the Encore runtime. Keeping that rule at the package
// boundary makes it enforceable by inspection, and it is also what lets these
// tests run with neither a Temporal server nor an Encore service present.
package workflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"encore.app/billing/money"
)

// chargeActivityOptions govern the payment collection at close.
//
// A payment processor is the classic case for Temporal's retries: transient
// failures are common and worth retrying, so we back off up to a bounded number
// of attempts rather than giving up on the first timeout.
var chargeActivityOptions = workflow.ActivityOptions{
	StartToCloseTimeout: 30 * time.Second,
	RetryPolicy: &temporal.RetryPolicy{
		InitialInterval:    time.Second,
		BackoffCoefficient: 2,
		MaximumInterval:    time.Minute,
		MaximumAttempts:    5,
	},
}

// Projection writes have two retry policies, because the two writes have very
// different stakes.
var (
	// openProjectionOptions govern the write that announces an open bill. Losing
	// it costs a bill its place in listings until it closes, so it is retried
	// for a while and then given up on rather than holding up the bill.
	openProjectionOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    5,
		},
	}

	// invoiceProjectionOptions govern the write that seals the invoice. This one
	// is the durability guarantee that outlives Temporal's retention, so it does
	// not have a maximum attempt count: giving up would complete the workflow
	// and start the clock on the only remaining copy.
	invoiceProjectionOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
			MaximumAttempts:    0, // unlimited
		},
	}
)

// persist upserts the bill into the SQL projection. charge is nil while the
// bill is open and set once it is sealed, which is what tells the projection
// which of the two writes this is.
//
// The activity is referenced by name because it lives in the service package,
// where the database is: this package stays free of Encore imports and of
// anything else that would make it non-replayable.
func persist(ctx workflow.Context, opts workflow.ActivityOptions, state *BillState, charge *ChargeResult) error {
	actx := workflow.WithActivityOptions(ctx, opts)
	req := PersistBillRequest{Bill: state.clone(), Charge: charge}
	return workflow.ExecuteActivity(actx, PersistBillActivity, req).Get(actx, nil)
}

// BillWorkflow is one customer's bill for one billing period.
//
// The workflow *is* the bill: its state is the line items accrued so far, and
// there is no database row shadowing it. It stays open, accepting
// AddLineItemSignal, until either CloseBillSignal arrives or the durable timer
// reaches the end of the period. It then seals the bill, attempts to collect
// the money, and completes with the Invoice as its result.
//
// Completing on close is what gives requirement 4 — rejecting line items on a
// closed bill — almost for free: signalling a completed workflow fails at the
// Temporal server, so a late add can never be silently swallowed.
func BillWorkflow(ctx workflow.Context, in BillInput) (*Invoice, error) {
	logger := workflow.GetLogger(ctx)

	if err := in.validate(); err != nil {
		// Retrying will not make the currency valid, so fail permanently
		// rather than burning the workflow retry budget.
		return nil, temporal.NewNonRetryableApplicationError(
			"invalid bill input", "InvalidBillInput", err)
	}

	state := &BillState{
		BillID:      in.BillID,
		CustomerID:  in.CustomerID,
		Currency:    in.Currency,
		Status:      StatusOpen,
		PeriodStart: in.PeriodStart,
		PeriodEnd:   in.PeriodEnd,
		OpenedAt:    workflow.Now(ctx),
		LineItems:   []LineItem{},
		Total:       money.Zero(in.Currency),
	}

	// seen holds the idempotency keys of accepted line items. Signal delivery
	// is at-least-once, so the same add can arrive more than once.
	seen := make(map[string]struct{})

	// The query handler is registered before anything that can block, so the
	// bill answers GetBillQuery from the instant it exists. Registering it after
	// the projection write below would leave a window — as long as that write's
	// retries — where a perfectly ordinary read fails with "unknown queryType".
	if err := workflow.SetQueryHandler(ctx, GetBillQuery, func() (BillState, error) {
		return state.clone(), nil
	}); err != nil {
		return nil, fmt.Errorf("register %q query handler: %w", GetBillQuery, err)
	}

	// Project the open bill so a listing can see it. This is best-effort: a bill
	// whose row is missing still bills correctly, and the write at close upserts
	// the same row, so the projection repairs itself.
	if err := persist(ctx, openProjectionOptions, state, nil); err != nil {
		logger.Warn("could not project the open bill; it will appear in listings once it closes",
			"bill_id", state.BillID, "error", err)
	}

	addCh := workflow.GetSignalChannel(ctx, AddLineItemSignal)
	closeCh := workflow.GetSignalChannel(ctx, CloseBillSignal)

	// One selector, built once and reused: a future that has already fired does
	// not fire again, while the receive channels stay armed across iterations.
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(addCh, func(c workflow.ReceiveChannel, _ bool) {
		var req AddLineItemRequest
		c.Receive(ctx, &req)
		applyLineItem(ctx, state, seen, req)
	})
	sel.AddReceive(closeCh, func(c workflow.ReceiveChannel, _ bool) {
		var req CloseBillRequest
		c.Receive(ctx, &req)
		reason := req.Reason
		if reason == "" {
			reason = CloseReasonManual
		}
		beginClosing(ctx, state, reason)
	})

	// The end of the billing period is a durable timer, not a cron job or an
	// external scheduler: "the end of the month has been reached" can come from
	// time itself as well as from an upstream signal.
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()

	if remaining := in.PeriodEnd.Sub(workflow.Now(ctx)); remaining > 0 {
		sel.AddFuture(workflow.NewTimer(timerCtx, remaining), func(f workflow.Future) {
			if err := f.Get(timerCtx, nil); err != nil {
				// Cancelled because the bill was closed another way.
				return
			}
			beginClosing(ctx, state, CloseReasonPeriodEnd)
		})
	} else {
		logger.Info("billing period already ended at start; closing immediately",
			"bill_id", state.BillID, "period_end", in.PeriodEnd)
		beginClosing(ctx, state, CloseReasonPeriodEnd)
	}

	for state.Status == StatusOpen {
		sel.Select(ctx)
	}

	// The bill is sealed. Release the timer and clear anything already buffered
	// on the signal channels: late adds are rejected here rather than dropped,
	// which is both the honest behaviour and what stops Temporal warning about
	// unhandled signals when the workflow completes.
	cancelTimer()
	drainSignals(ctx, state, addCh, closeCh)

	charge := collect(ctx, state)

	// Items can also arrive *during* the charge, which can take several
	// seconds and several retries. Drain again so those are rejected and
	// logged too, rather than sitting unread on the channel and being
	// discarded when the workflow completes.
	drainSignals(ctx, state, addCh, closeCh)

	state.Status = StatusClosed

	// Seal the invoice into the projection *before* completing. This ordering is
	// the whole point: once the workflow completes its history is on a retention
	// clock, so the durable copy has to exist first. The activity retries
	// indefinitely, which means a database outage leaves the bill closing rather
	// than completing — visibly stuck, rather than quietly unrecoverable.
	if err := persist(ctx, invoiceProjectionOptions, state, &charge); err != nil {
		logger.Error("could not persist the sealed invoice",
			"bill_id", state.BillID, "error", err)
		return nil, fmt.Errorf("persist invoice for %s: %w", state.BillID, err)
	}

	logger.Info("bill closed",
		"bill_id", state.BillID,
		"reason", state.CloseReason,
		"items", len(state.LineItems),
		"total", state.Total.String(),
		"charge", charge.Status)

	return &Invoice{Bill: state.clone(), Charge: charge}, nil
}

// applyLineItem accrues one line item, or explains why it did not.
//
// Every rule is re-checked here even though the API layer validates first: a
// signal can be sent straight to Temporal with the CLI, bypassing the API
// entirely, and the workflow is the thing that owns the invariants.
func applyLineItem(ctx workflow.Context, state *BillState, seen map[string]struct{}, req AddLineItemRequest) {
	logger := workflow.GetLogger(ctx)

	switch {
	case state.Status != StatusOpen:
		logger.Warn("rejected line item: bill is no longer open",
			"bill_id", state.BillID, "item_id", req.ID, "status", state.Status)
		return
	case req.ID == "":
		logger.Warn("rejected line item: missing idempotency key", "bill_id", state.BillID)
		return
	case req.Amount.Currency != state.Currency:
		logger.Warn("rejected line item: currency mismatch",
			"bill_id", state.BillID, "item_id", req.ID,
			"bill_currency", state.Currency, "item_currency", req.Amount.Currency)
		return
	}

	if _, duplicate := seen[req.ID]; duplicate {
		// At-least-once delivery, or a client retry. Either way this item is
		// already on the bill and must not be counted twice.
		logger.Info("ignored duplicate line item", "bill_id", state.BillID, "item_id", req.ID)
		return
	}

	total, err := state.Total.Add(req.Amount)
	if err != nil {
		logger.Error("rejected line item: cannot add to running total",
			"bill_id", state.BillID, "item_id", req.ID, "error", err)
		return
	}

	seen[req.ID] = struct{}{}
	state.LineItems = append(state.LineItems, LineItem{
		ID:          req.ID,
		Description: req.Description,
		Amount:      req.Amount,
		AddedAt:     workflow.Now(ctx),
	})
	state.Total = total

	logger.Info("accrued line item",
		"bill_id", state.BillID, "item_id", req.ID,
		"amount", req.Amount.String(), "total", total.String())
}

// beginClosing moves an open bill into StatusClosing. It is a no-op on a bill
// that is already closing, so a duplicate close signal racing the timer cannot
// rewrite the reason or the timestamp.
func beginClosing(ctx workflow.Context, state *BillState, reason CloseReason) {
	if state.Status != StatusOpen {
		return
	}
	at := workflow.Now(ctx)
	state.Status = StatusClosing
	state.CloseReason = reason
	state.ClosedAt = &at

	workflow.GetLogger(ctx).Info("closing bill",
		"bill_id", state.BillID, "reason", reason,
		"items", len(state.LineItems), "total", state.Total.String())
}

// drainSignals empties both signal channels after the bill has been sealed.
func drainSignals(ctx workflow.Context, state *BillState, addCh, closeCh workflow.ReceiveChannel) {
	logger := workflow.GetLogger(ctx)

	var item AddLineItemRequest
	for addCh.ReceiveAsync(&item) {
		logger.Warn("rejected line item: bill was already closing",
			"bill_id", state.BillID, "item_id", item.ID)
	}

	var closeReq CloseBillRequest
	for closeCh.ReceiveAsync(&closeReq) {
		logger.Info("ignored close signal: bill was already closing", "bill_id", state.BillID)
	}
}

// collect runs the charge activity and reports the outcome.
//
// A failed charge does not fail the workflow. Finalising an invoice and
// capturing the payment are separate facts: the bill is correctly totalled and
// sealed either way, and destroying that record because a card was declined
// would be the wrong trade. The failure is recorded on the invoice instead, and
// is visible in the workflow history for an operator to act on.
func collect(ctx workflow.Context, state *BillState) ChargeResult {
	logger := workflow.GetLogger(ctx)

	if state.Total.IsZero() {
		logger.Info("skipped charge: bill totals zero", "bill_id", state.BillID)
		return ChargeResult{Status: ChargeSkipped}
	}

	attemptedAt := workflow.Now(ctx)
	actx := workflow.WithActivityOptions(ctx, chargeActivityOptions)

	var receipt ChargeReceipt
	err := workflow.ExecuteActivity(actx, ChargeBill, ChargeRequest{
		BillID:     state.BillID,
		CustomerID: state.CustomerID,
		Total:      state.Total,
		ItemCount:  len(state.LineItems),
	}).Get(actx, &receipt)
	if err != nil {
		logger.Error("charge failed; bill is closed but uncollected",
			"bill_id", state.BillID, "total", state.Total.String(), "error", err)
		return ChargeResult{
			Status:      ChargeFailed,
			Error:       err.Error(),
			AttemptedAt: &attemptedAt,
		}
	}

	return ChargeResult{
		Status:      ChargeSucceeded,
		Reference:   receipt.Reference,
		AttemptedAt: &attemptedAt,
	}
}
