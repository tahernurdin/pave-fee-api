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

// Charge is the outcome of collecting a closed bill: succeeded, skipped (the
// bill totalled zero) or failed. A failed charge still leaves a valid, sealed
// bill — finalising an invoice and capturing payment are separate facts.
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

// CreateBillParams opens a bill.
//
// PeriodStart and PeriodEnd are optional and default to the current UTC
// calendar month. Supplying them explicitly is what makes the durable
// period-end timer demonstrable without waiting for a real month to pass.
type CreateBillParams struct {
	CustomerID  string     `json:"customer_id"`
	Currency    string     `json:"currency"`
	PeriodStart *time.Time `json:"period_start,omitempty"`
	PeriodEnd   *time.Time `json:"period_end,omitempty"`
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
	// ID is an optional idempotency key. Supplying one makes a client retry
	// safe: signal delivery is at-least-once, and the workflow dedupes on this
	// field. The server generates one when it is absent.
	ID string `json:"id,omitempty"`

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

// AddLineItemResponse is returned with 202 Accepted.
//
// 202 rather than 201 is deliberate: adding an item sends a Temporal signal,
// and a signal is acknowledged by the server before the workflow has processed
// it. The item is guaranteed to be durably recorded and to be applied, but it
// may not be on the bill the instant this response is read. Claiming 201
// Created would be a small lie; GET the bill to observe the item.
type AddLineItemResponse struct {
	BillID string `json:"bill_id"`
	ItemID string `json:"item_id"`

	HTTPStatus int `json:"-" encore:"httpstatus"`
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
	// PageSize defaults to defaultPageSize and is capped at maxPageSize.
	PageSize int `query:"page_size"`
	// PageToken continues a previous page, taken from NextPageToken.
	PageToken string `query:"page_token"`
}

// BillSummary is the list view of a bill. It comes from Temporal's visibility
// index, which knows a workflow's identity, timing and status but not its
// internal state — fetch a bill by id for its line items and total.
type BillSummary struct {
	ID         string     `json:"id"`
	CustomerID string     `json:"customer_id"`
	Period     string     `json:"period"`
	Status     string     `json:"status"`
	StartedAt  time.Time  `json:"started_at"`
	ClosedAt   *time.Time `json:"closed_at,omitempty"`
}

// ListBillsResponse is a page of bills. NextPageToken is empty on the last page.
type ListBillsResponse struct {
	Bills         []BillSummary `json:"bills"`
	NextPageToken string        `json:"next_page_token,omitempty"`
}
