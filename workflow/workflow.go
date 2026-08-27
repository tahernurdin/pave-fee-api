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
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"encore.app/money"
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
// there is no database row shadowing it. It stays open, accepting adds through
// AddLineItemUpdate (or the older AddLineItemSignal), until either
// CloseBillSignal arrives or the durable timer reaches the end of the period. It
// then seals the bill, attempts to collect the money, and completes with the
// Invoice as its result.
//
// Completing on close is what gives requirement 4 — rejecting line items on a
// closed bill — almost for free: an update or signal aimed at a completed
// workflow fails at the Temporal server, so a late add can never be silently
// swallowed. Between the seal and that completion the workflow answers for
// itself, which is what the update validator is for.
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

	// seen indexes accepted line items by idempotency key, into state.LineItems.
	// Delivery is at-least-once on both transports, so the same add can arrive
	// more than once and has to collapse to one item.
	//
	// It is the backstop rather than the first line of defence. The service
	// sends an item's key as the update's id, so an ordinary retry is recognised
	// by the Temporal server and never reaches this workflow at all. What does
	// reach it is an add that crossed transports — signalled once and updated
	// again, or resent under a different update id — and that is what this map
	// catches.
	//
	// An index rather than a bare marker, because the refusal names the amount
	// already accrued — and an index rather than a copy of that item, because
	// the bill is already holding it.
	seen := make(map[string]int)

	// The query handler is registered before anything that can block, so the
	// bill answers GetBillQuery from the instant it exists. Registering it after
	// the projection write below would leave a window — as long as that write's
	// retries — where a perfectly ordinary read fails with "unknown queryType".
	if err := workflow.SetQueryHandler(ctx, GetBillQuery, func() (BillState, error) {
		return state.clone(), nil
	}); err != nil {
		return nil, fmt.Errorf("register %q query handler: %w", GetBillQuery, err)
	}

	// The update handler is registered here for the same reason, and it matters
	// more: an update that arrives before its handler exists is rejected by the
	// server outright, and the caller is holding an open request.
	if err := workflow.SetUpdateHandlerWithOptions(ctx, AddLineItemUpdate,
		func(ctx workflow.Context, req AddLineItemRequest) (LineItem, error) {
			return applyLineItem(ctx, state, seen, req)
		},
		workflow.UpdateHandlerOptions{
			// The validator is what a signal never had: a place to refuse an add
			// before it reaches history, with the reason going back to whoever
			// sent it. A rejection here is not recorded at all, so a client
			// hammering a closed bill cannot grow the history.
			Validator: func(_ workflow.Context, req AddLineItemRequest) error {
				return validateLineItem(state, seen, req)
			},
		},
	); err != nil {
		return nil, fmt.Errorf("register %q update handler: %w", AddLineItemUpdate, err)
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

		// Validate then apply, in the order the update path runs them, so the
		// two transports cannot come to enforce different rules. A signal has
		// nobody to answer, so a rejection can only be logged — which is the
		// asymmetry the update path exists to remove.
		if err := validateLineItem(state, seen, req); err != nil {
			logger.Warn("rejected line item",
				"bill_id", state.BillID, "item_id", req.ID, "error", err)
			return
		}
		if _, err := applyLineItem(ctx, state, seen, req); err != nil {
			logger.Error("could not accrue line item",
				"bill_id", state.BillID, "item_id", req.ID, "error", err)
		}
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

	// An update accepted just before the seal may still be running its handler.
	// Completing underneath it would strand a caller who is holding an open
	// request waiting for their line item, and Temporal would warn about the
	// unfinished handler on the way out. The validator refuses anything new by
	// now, so this waits only on what is already in flight.
	_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })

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

// validateLineItem applies every rule that can refuse an add, and mutates
// nothing.
//
// It is separate from applyLineItem because an update validator is required not
// to touch workflow state — no assignment, no activities, no side effects — and
// because both transports call it, which is what stops a rule from being
// enforced on one path and not the other.
//
// Every rule is re-checked here even though the API layer validates first: an
// add can be sent straight to Temporal with the CLI, bypassing the API entirely,
// and the workflow is the thing that owns the invariants. That includes the
// size and shape bounds, which the API used to hold alone — they exist to keep
// a bill's history from growing without limit, and history is this package's
// problem, not the endpoint's.
//
// It does not normalise. The API trims and lower-cases on the way in; this
// refuses what is unusable and stores the rest as sent, because a validator
// that rewrote its input would be one more place the two paths could disagree.
//
// The errors are ApplicationErrors with a type rather than plain ones, because
// on the update path they travel back to the caller and the service turns that
// type into an HTTP status.
func validateLineItem(state *BillState, seen map[string]int, req AddLineItemRequest) error {
	switch {
	case state.Status != StatusOpen:
		// Phrased as the whole sentence, bill id included, because the service
		// passes it to the caller verbatim rather than composing its own.
		return temporal.NewApplicationError(
			fmt.Sprintf("bill %q is %s and can no longer accept line items",
				state.BillID, state.Status),
			ErrTypeClosedBill)
	case req.ID == "":
		return temporal.NewApplicationError(
			"id is required", ErrTypeInvalidItem)
	case !ItemIDPattern.MatchString(req.ID):
		return temporal.NewApplicationError(
			fmt.Sprintf("id must be at most %d characters of [A-Za-z0-9._:@/-]", MaxItemIDLen),
			ErrTypeInvalidItem)
	case strings.TrimSpace(req.Description) == "":
		return temporal.NewApplicationError(
			"description is required", ErrTypeInvalidItem)
	case len(req.Description) > MaxDescriptionLen:
		return temporal.NewApplicationError(
			fmt.Sprintf("description must be at most %d bytes", MaxDescriptionLen),
			ErrTypeInvalidItem)
	case req.Amount.Currency != state.Currency:
		return temporal.NewApplicationError(
			fmt.Sprintf("bill is denominated in %s; cannot add a %s line item",
				state.Currency, req.Amount.Currency),
			ErrTypeCurrencyMismatch)
	case req.Amount.IsZero():
		// Nothing to accrue. Recording it would cost four history events and
		// move no money, which is a line on the invoice that means nothing.
		return temporal.NewApplicationError(
			"amount must not be zero", ErrTypeInvalidItem)
	}

	// A key already on the bill is refused. This is not what an API retry meets
	// — there the item id is the update id and the Temporal server replays the
	// first result — so what lands here is an add that took a route the server
	// cannot dedupe: signalled in and then updated, or resent under a fresh
	// update id. Two different requests genuinely claiming one key, in other
	// words, and the honest answer is to say which key rather than to accrue a
	// second fee or to hand back figures the caller did not send.
	//
	// The message names the accrued amount, because that is what a caller needs
	// to know and Encore's error metadata does not reach it.
	if i, ok := seen[req.ID]; ok {
		existing := state.LineItems[i]
		return temporal.NewApplicationError(
			fmt.Sprintf("line item %q is already on bill %q for %s",
				req.ID, state.BillID, existing.Amount.String()),
			ErrTypeDuplicateItem)
	}

	// Checked here so the caller is told, rather than discovering that the bill
	// stopped totalling. Cheap, because Add does not mutate.
	if _, err := state.Total.Add(req.Amount); err != nil {
		return temporal.NewApplicationError(
			fmt.Sprintf("cannot add to the running total: %v", err), ErrTypeInvalidItem)
	}
	return nil
}

// applyLineItem accrues one line item and returns what was accrued.
//
// It assumes validateLineItem has already passed. On the update path the SDK
// runs validator and handler in one workflow task with no yield between them, so
// nothing can change underneath it; on the signal path the two are called in
// order a few lines apart.
func applyLineItem(ctx workflow.Context, state *BillState, seen map[string]int, req AddLineItemRequest) (LineItem, error) {
	logger := workflow.GetLogger(ctx)

	// Unreachable: validateLineItem refuses a key that is already on the bill,
	// and both entry points run it first. Reported rather than absorbed so that
	// a caller which skips validation is told, instead of quietly accruing the
	// same fee twice — which is the one mistake here that costs a customer money.
	if _, ok := seen[req.ID]; ok {
		return LineItem{}, temporal.NewApplicationError(
			fmt.Sprintf("line item %q is already on bill %q", req.ID, state.BillID),
			ErrTypeDuplicateItem)
	}

	total, err := state.Total.Add(req.Amount)
	if err != nil {
		// Unreachable: the validator ran this same addition. Reported rather
		// than swallowed so that a future caller who skips validation fails
		// loudly, instead of leaving the total behind the line items.
		return LineItem{}, temporal.NewApplicationError(
			fmt.Sprintf("cannot add to the running total: %v", err), ErrTypeInvalidItem)
	}

	item := LineItem{
		ID:          req.ID,
		Description: req.Description,
		Amount:      req.Amount,
		AddedAt:     workflow.Now(ctx),
	}
	seen[req.ID] = len(state.LineItems)
	state.LineItems = append(state.LineItems, item)
	state.Total = total

	logger.Info("accrued line item",
		"bill_id", state.BillID, "item_id", req.ID,
		"amount", req.Amount.String(), "total", total.String())
	return item, nil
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

	// Nothing goes to the payment processor unless there is money to take. Zero
	// is the empty bill. Negative is a bill whose credits came to more than its
	// fees, and passing that total on would ask the processor to move the money
	// the other way — a refund arrived at by arithmetic, which is not a thing
	// this workflow should be able to do. The credit is left on the sealed
	// invoice as a negative total for a human to settle: carrying it forward or
	// refunding it are business decisions, and neither is collection.
	switch {
	case state.Total.Amount < 0:
		logger.Warn("skipped charge: bill is in credit and needs settling by hand",
			"bill_id", state.BillID, "total", state.Total.String())
		return ChargeResult{Status: ChargeSkipped}
	case state.Total.IsZero():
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
