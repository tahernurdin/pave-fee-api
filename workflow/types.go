package workflow

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"encore.app/money"
)

// Signal and query names. They are part of the workflow's contract with the
// outside world, so they are exported and referenced by name rather than
// duplicated as string literals in the service package.
const (
	// AddLineItemSignal carries an AddLineItemRequest.
	//
	// Superseded by AddLineItemUpdate, and kept for two reasons: bills opened
	// before the update handler existed may still be signalled by a caller that
	// has not moved, and an operator signalling the workflow directly with the
	// Temporal CLI is a supported way in.
	AddLineItemSignal = "add-line-item"

	// AddLineItemUpdate carries the same AddLineItemRequest as an update rather
	// than a signal, and returns the LineItem that was accrued.
	//
	// The difference that matters is that an update can refuse. Its validator
	// runs before anything is written to history, so a closed bill or a currency
	// mismatch reaches the caller as an error instead of a log line nobody
	// reads. A signal is acknowledged by the server before the workflow has
	// looked at it, and by then there is no one left to answer.
	//
	// It shares the signal's name deliberately: signal and update names are
	// separate namespaces at the Temporal server, and this is one operation with
	// two transports rather than two operations.
	AddLineItemUpdate = AddLineItemSignal

	// CloseBillSignal carries a CloseBillRequest.
	CloseBillSignal = "close-bill"
	// GetBillQuery returns the live BillState.
	GetBillQuery = "get-bill"
)

// Why an add can be refused.
//
// These are the ApplicationError types the update validator returns, and the
// billing service maps them onto HTTP status codes — which makes them part of
// the API's contract rather than log strings, and is why they are exported and
// named here rather than spelled inline at the point of failure.
//
// The rules themselves stay in this package, in the workflow that owns the
// invariants. The service translates the answer; it does not reach its own.
const (
	// ErrTypeClosedBill means the bill was no longer open. Requirement 4.
	ErrTypeClosedBill = "ClosedBill"
	// ErrTypeCurrencyMismatch means the item's currency was not the bill's.
	ErrTypeCurrencyMismatch = "CurrencyMismatch"
	// ErrTypeDuplicateItem means the bill already has a line item under this
	// idempotency key, and the add reached the workflow by a route the Temporal
	// server could not dedupe — a plain retry through the API is replayed by the
	// server instead, because the key is the update's id. The item is not
	// accrued twice and the caller is told, rather than handed a success
	// carrying figures it did not send.
	ErrTypeDuplicateItem = "DuplicateLineItem"
	// ErrTypeInvalidItem covers the request being unusable on its own terms: no
	// idempotency key, or an amount that cannot be added to the running total.
	ErrTypeInvalidItem = "InvalidLineItem"
)

// WorkflowType is the registered name of BillWorkflow.
const WorkflowType = "BillWorkflow"

// PeriodLayout renders a billing period as YYYY-MM.
//
// It lives here because the period is part of a bill's identity — the bill id
// embeds it — so the API that builds ids and the projection that indexes them
// have to spell it the same way.
const PeriodLayout = "2006-01"

// TaskQueue is the queue a bill's workflow and activities are dispatched on,
// scoped to an environment so that environments sharing a Temporal cluster
// cannot poll each other's tasks. Locally this also keeps a worker started by
// `encore test` from stealing work from `encore run`.
//
// It is derived here, from a package both sides import, rather than configured
// per-service like the namespace and the address, because its disagreement
// would be the silent one: the API would keep opening bills onto a queue nobody
// polls, answering 201 the whole time. Deriving it removes that failure instead
// of detecting it. The two settings that are still configured twice keep the
// exposure, which is what billing.WorkerHealth is for.
func TaskQueue(envName string) string { return envName + "-billing" }

// PersistBillActivity is the registered name of the activity that maintains the
// SQL projection of a bill.
//
// It is referenced by name rather than by function value because the
// implementation writes to an Encore database and therefore lives in the
// service package. Naming it here keeps the dependency pointing one way: the
// service imports this package, this package imports nothing.
const PersistBillActivity = "PersistBill"

// PersistBillRequest is the PersistBillActivity argument: the bill as the
// workflow currently sees it, plus the charge outcome once there is one.
//
// The whole bill is sent every time rather than a delta, which is what makes
// the activity a plain idempotent upsert — the right shape for something
// Temporal may run more than once.
type PersistBillRequest struct {
	Bill BillState `json:"bill"`
	// Charge is set only on the final write, when the bill is sealed. Its
	// presence is what tells the projection to record the bill as closed and to
	// store the invoice.
	Charge *ChargeResult `json:"charge,omitempty"`
}

// Status is the lifecycle state of a bill.
type Status string

const (
	// StatusOpen means the bill accepts new line items.
	StatusOpen Status = "open"
	// StatusClosing means a close has been requested and the charge is in
	// flight. New line items are rejected from this point on.
	StatusClosing Status = "closing"
	// StatusClosed means the bill is sealed and the workflow has completed.
	StatusClosed Status = "closed"
)

// CloseReason records what ended the billing period.
type CloseReason string

const (
	// CloseReasonManual means an operator or upstream service signalled close.
	CloseReasonManual CloseReason = "manual"
	// CloseReasonPeriodEnd means the durable timer reached period end.
	CloseReasonPeriodEnd CloseReason = "period_end"
)

// ChargeStatus is the outcome of collecting the money for a closed bill.
//
// It is deliberately separate from Status: finalising an invoice and capturing
// payment are two different facts, and a failed capture must not destroy a
// correctly totalled bill.
type ChargeStatus string

const (
	// ChargeSucceeded means the payment processor accepted the charge.
	ChargeSucceeded ChargeStatus = "succeeded"
	// ChargeSkipped means there was nothing to collect, so no charge was
	// attempted: the bill totalled zero, or its credits came to more than its
	// fees and the balance is owed the other way.
	ChargeSkipped ChargeStatus = "skipped"
	// ChargeFailed means the charge activity exhausted its retries.
	ChargeFailed ChargeStatus = "failed"
)

// BillInput starts a BillWorkflow. It is fully validated by the API layer
// before the workflow is started; the workflow re-checks the essentials so a
// bill can never be created in an unusable state.
type BillInput struct {
	BillID      string         `json:"bill_id"`
	CustomerID  string         `json:"customer_id"`
	Currency    money.Currency `json:"currency"`
	PeriodStart time.Time      `json:"period_start"`
	PeriodEnd   time.Time      `json:"period_end"`
}

// validate checks the invariants a bill cannot function without. The API layer
// validates first and returns a proper HTTP error; this is the backstop for a
// workflow started by any other route.
func (in BillInput) validate() error {
	switch {
	case in.BillID == "":
		return errors.New("bill_id is required")
	case in.CustomerID == "":
		return errors.New("customer_id is required")
	case !in.Currency.Valid():
		return fmt.Errorf("unsupported currency %q", in.Currency)
	case in.PeriodEnd.Before(in.PeriodStart):
		return errors.New("period_end must not precede period_start")
	}
	return nil
}

// Bounds on the client-supplied parts of a line item.
//
// They live here, in the package that owns the bill's invariants, rather than
// in the API layer that first meets them, because the thing they protect is the
// workflow. A bill's history is append-only and finite, so an unbounded
// description or idempotency key is what eventually pushes a bill past
// Temporal's history limit and gets it terminated — and an add sent straight to
// Temporal with the CLI never passes through the API at all. A bound enforced
// only at the edge is not a bound on the thing at risk.
const (
	// MaxDescriptionLen bounds a line item's description, in bytes.
	MaxDescriptionLen = 512
	// MaxItemIDLen bounds the idempotency key, in bytes.
	MaxItemIDLen = 128
)

// ItemIDPattern bounds the shape of an idempotency key. It is deliberately
// permissive about form — a UUID, a ULID and an upstream invoice reference all
// pass — but not about size or whitespace.
var ItemIDPattern = regexp.MustCompile(
	fmt.Sprintf(`^[A-Za-z0-9._:@/-]{1,%d}$`, MaxItemIDLen))

// AddLineItemRequest is the add-line-item payload, for both the signal and the
// update.
//
// ID is a required idempotency key, and required of every caller: delivery is
// at-least-once on either transport, so the same add can arrive twice. The
// billing service sends it as the update's id, which is what lets the Temporal
// server answer a retry with the original result; the workflow dedupes on this
// field as well, for the repeats the server never sees — over the signal, where
// there is nobody to answer, such a repeat is logged and dropped.
//
// The key is never generated on the caller's behalf. A key the server invents
// is a different key on every retry, which makes a retried fee a second fee —
// the one mistake in this API that costs a customer money.
type AddLineItemRequest struct {
	ID          string      `json:"id"`
	Description string      `json:"description"`
	Amount      money.Money `json:"amount"`
}

// CloseBillRequest is the close-bill signal payload.
type CloseBillRequest struct {
	Reason CloseReason `json:"reason"`
}

// LineItem is an accrued fee on a bill.
type LineItem struct {
	ID          string      `json:"id"`
	Description string      `json:"description"`
	Amount      money.Money `json:"amount"`
	AddedAt     time.Time   `json:"added_at"`
}

// BillState is the live state of a bill, returned by the GetBillQuery handler
// and embedded in the final Invoice.
type BillState struct {
	BillID      string         `json:"bill_id"`
	CustomerID  string         `json:"customer_id"`
	Currency    money.Currency `json:"currency"`
	Status      Status         `json:"status"`
	PeriodStart time.Time      `json:"period_start"`
	PeriodEnd   time.Time      `json:"period_end"`
	// OpenedAt is the workflow's clock when the bill was created, which is not
	// PeriodStart: the period starts on the 1st, the bill is opened whenever the
	// request arrived. Listings are ordered by it.
	OpenedAt  time.Time  `json:"opened_at"`
	LineItems []LineItem `json:"line_items"`
	// Total is maintained incrementally as items are accrued, so both the live
	// query and the final invoice report the same figure.
	Total       money.Money `json:"total"`
	ClosedAt    *time.Time  `json:"closed_at,omitempty"`
	CloseReason CloseReason `json:"close_reason,omitempty"`
}

// clone returns a deep-enough copy for handing to a query caller: the LineItems
// slice is copied so the caller never aliases live workflow state.
func (s *BillState) clone() BillState {
	out := *s
	out.LineItems = append([]LineItem(nil), s.LineItems...)
	if s.ClosedAt != nil {
		at := *s.ClosedAt
		out.ClosedAt = &at
	}
	return out
}

// ChargeResult records what happened when we tried to collect the money.
type ChargeResult struct {
	Status ChargeStatus `json:"status"`
	// Reference is the payment processor's identifier for the charge. Empty
	// when the charge was skipped or failed.
	Reference string `json:"reference,omitempty"`
	// Error is the final failure message when Status is ChargeFailed.
	Error string `json:"error,omitempty"`
	// AttemptedAt is unset when the charge was skipped.
	AttemptedAt *time.Time `json:"attempted_at,omitempty"`
}

// Invoice is the workflow's return value: the sealed bill plus the outcome of
// collecting it. It satisfies requirement 3 — the total being charged and every
// line item being charged.
type Invoice struct {
	Bill   BillState    `json:"bill"`
	Charge ChargeResult `json:"charge"`
}

// ChargeRequest is the ChargeBill activity's argument.
type ChargeRequest struct {
	BillID     string      `json:"bill_id"`
	CustomerID string      `json:"customer_id"`
	Total      money.Money `json:"total"`
	ItemCount  int         `json:"item_count"`
}

// ChargeReceipt is the ChargeBill activity's result.
type ChargeReceipt struct {
	Reference string `json:"reference"`
}
