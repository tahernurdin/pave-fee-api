package billing

import "time"

// Amount is the wire representation of money.
//
// MinorUnits is authoritative; Display is the same figure rendered in major
// units as a string. Both are sent because JSON has one number type and
// JavaScript parses it as a float64, which silently loses precision beyond
// 2^53. An int64 count of minor units is exact on the server but not
// guaranteed to survive a browser, so clients that care read Display and
// clients that can hold an int64 read MinorUnits.
type Amount struct {
	MinorUnits int64  `json:"minor_units"`
	Display    string `json:"display"`
	Currency   string `json:"currency"`
}

// LineItem is one accrued fee on a bill.
type LineItem struct {
	ID          string    `json:"id"`
	Description string    `json:"description"`
	Amount      Amount    `json:"amount"`
	AddedAt     time.Time `json:"added_at"`
}

// Bill is the API representation of a bill, open or closed.
type Bill struct {
	ID          string     `json:"id"`
	CustomerID  string     `json:"customer_id"`
	Currency    string     `json:"currency"`
	Status      string     `json:"status"`
	PeriodStart time.Time  `json:"period_start"`
	PeriodEnd   time.Time  `json:"period_end"`
	LineItems   []LineItem `json:"line_items"`
	Total       Amount     `json:"total"`
	ClosedAt    *time.Time `json:"closed_at,omitempty"`
	CloseReason string     `json:"close_reason,omitempty"`
}

// Charge is the outcome of collecting a closed bill: succeeded, skipped (there
// was nothing to collect — the bill totalled zero, or ended in credit) or
// failed. A failed charge still leaves a valid, sealed bill — finalising an
// invoice and capturing payment are separate facts.
type Charge struct {
	Status      string     `json:"status"`
	Reference   string     `json:"reference,omitempty"`
	Error       string     `json:"error,omitempty"`
	AttemptedAt *time.Time `json:"attempted_at,omitempty"`
}

// Invoice is a closed bill together with its charge outcome.
type Invoice struct {
	Bill   Bill   `json:"bill"`
	Charge Charge `json:"charge"`
}

// CreateBillParams opens a bill for the current calendar month.
//
// CustomerID, Currency and that month together identify the bill: a second
// create for all three is a 409, while the same customer and month in another
// currency is a separate bill. A bill holds one currency, so a customer billed
// in both USD and GEL over one month has two.
//
// The period is not a parameter, in any environment. A bill covers the UTC
// calendar month it is created in, which is what lets the month be part of the
// bill id and what makes two of a customer's bills unable to overlap.
//
// Shortening a bill so the period-end timer can be watched is a property of the
// environment, not of the request: see Config.MaxPeriodSeconds. Keeping it out
// of here is what lets this contract be identical everywhere — no field that
// works in one environment and is refused in another.
type CreateBillParams struct {
	CustomerID string `json:"customer_id"`
	Currency   string `json:"currency"`
}

// CreateBillResponse is returned with 201 Created.
type CreateBillResponse struct {
	Bill Bill `json:"bill"`

	// HTTPStatus makes this a 201 rather than Encore's default 200. Encore
	// reads the encore:"httpstatus" tag and does not serialise the field.
	HTTPStatus int `json:"-" encore:"httpstatus"`
}

// AddLineItemParams accrues one fee onto an open bill.
type AddLineItemParams struct {
	// ID is a required idempotency key, and it behaves the way the name is
	// usually meant: the fee lands on the bill exactly once however many times
	// it arrives, and a repeat replays the original response — 200 with the item
	// as first accrued — rather than reporting a collision. The key is the id of
	// the Temporal Update that carries the item, so the dedupe and the replay are
	// both the server's, not a table this service keeps.
	//
	// The server does not supply one when it is absent, and used to. A key the
	// server invents is a new key on every attempt, so it dedupes nothing; it
	// only satisfies the workflow's "id is required" rule without providing the
	// property that rule exists for. Since a client that timed out cannot tell a
	// lost request from a lost response, that default made the ordinary failure
	// mode a second fee on the customer's bill. Absent is now a 400.
	ID string `json:"id"`

	Description string `json:"description"`

	// AmountMinorUnits is the amount in the currency's minor units — cents for
	// USD, tetri for GEL. Integer minor units rather than a decimal string or a
	// float, so the value cannot be rounded on its way in. Negative amounts are
	// allowed and represent a credit or an adjustment.
	AmountMinorUnits int64 `json:"amount_minor_units"`

	// Currency must match the bill's currency. It is required rather than
	// inferred so that a client billing in the wrong currency is told so
	// instead of having its amount silently reinterpreted.
	Currency string `json:"currency"`
}

// AddLineItemResponse is returned with 200 OK.
//
// This endpoint used to answer 202, and that was the honest code at the time:
// an item was sent as a signal, which the server acknowledges before the
// workflow has looked at it, so "accepted, and will be applied" was the most
// that could be claimed. It is now sent as an update and this response is
// written after the workflow has applied it, so there is no longer a gap
// between accepted and on the bill for a 202 to describe.
type AddLineItemResponse struct {
	BillID string `json:"bill_id"`

	// ItemID is the idempotency key the item was accrued under, which is always
	// the one the caller supplied: the key is required, and the server never
	// invents one.
	ItemID string `json:"item_id"`

	// Item is the line item as the bill now holds it, which is not merely the
	// request echoed back: AddedAt is the workflow's clock, so it is a figure
	// the API could not have invented. A repeat of an earlier add arrives here
	// too, carrying that first accrual unchanged — which is what makes the
	// figures in this response safe to record on a retried call.
	Item LineItem `json:"item"`
}

// GetBillResponse describes a bill. Charge is present only once the bill is
// closed and collection has been attempted.
type GetBillResponse struct {
	Bill   Bill    `json:"bill"`
	Charge *Charge `json:"charge,omitempty"`
}

// CloseBillResponse carries the final invoice: the total being charged and
// every line item being charged.
type CloseBillResponse struct {
	Invoice Invoice `json:"invoice"`
}

// ListBillsParams filters the bill list. Everything is a query parameter, named
// explicitly rather than relying on Encore's default snake-casing.
type ListBillsParams struct {
	// Status is "open", "closed", or empty for both.
	Status string `query:"status"`
	// CustomerID restricts the list to one customer.
	CustomerID string `query:"customer_id"`
	// From and To bound the bills' periods as YYYY-MM. Both are inclusive and
	// either may be given on its own.
	From string `query:"from"`
	To   string `query:"to"`
	// PageSize defaults to defaultPageSize and is capped at maxPageSize.
	PageSize int `query:"page_size"`
	// PageToken continues a previous page, taken from NextPageToken.
	PageToken string `query:"page_token"`
}

// BillSummary is the list view of a bill, read from the projection the bill
// workflows maintain.
//
// Total is present only for a closed bill, where it is the figure that was
// charged. An open bill's items accrue inside its workflow, and the projection
// learns the running total only when the bill seals — so rather than report a
// stale zero, a listing reports nothing and GET /bills/:id answers with the
// live figure. Line items are never in a listing either.
//
// Status is only ever "open" or "closed": a bill whose charge is still in
// flight reads as open, because its invoice is not final yet.
type BillSummary struct {
	ID         string     `json:"id"`
	CustomerID string     `json:"customer_id"`
	Currency   string     `json:"currency"`
	Period     string     `json:"period"`
	Status     string     `json:"status"`
	Total      *Amount    `json:"total,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	ClosedAt   *time.Time `json:"closed_at,omitempty"`
}

// ListBillsResponse is a page of bills. NextPageToken is empty on the last page.
type ListBillsResponse struct {
	Bills         []BillSummary `json:"bills"`
	NextPageToken string        `json:"next_page_token,omitempty"`
}
