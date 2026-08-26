package billing

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"encore.app/billing/money"
	"encore.app/billing/workflow"
	"encore.dev/beta/errs"
)

// Bill identity.
//
// A bill's id is also its Temporal workflow id, which is what makes "one bill
// per customer per period" an invariant enforced by the server rather than by a
// unique index we remembered to add. Starting a second workflow with the same
// id is refused by Temporal itself.
const (
	billIDPrefix    = "bill"
	billIDSeparator = "::"
	// periodLayout renders the period as YYYY-MM.
	periodLayout = "2006-01"
	// periodHint is periodLayout written the way a human reads it, for error
	// messages. Showing a client Go's reference-time layout would be noise.
	periodHint = "YYYY-MM"
)

// customerIDPattern keeps customer ids free of the separator, so a bill id
// parses back apart unambiguously, and free of anything that would need
// escaping in a URL path or a Temporal visibility query.
var customerIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Pagination bounds for the list endpoint.
//
// maxListFetches caps how many Temporal pages one request will walk while
// filtering client-side. Without it, a customer filter that matches nothing in
// a large archive would scan the whole thing.
const (
	defaultPageSize = 50
	maxPageSize     = 200
	maxListFetches  = 10
)

// Bounds on client-supplied strings. Workflow history is finite and a bill is
// append-only, so unbounded input is a real limit rather than a theoretical
// one: enough oversized line items will push a bill past Temporal's history
// cap and terminate it.
const (
	maxDescriptionLen = 512
	maxItemIDLen      = 128
)

// itemIDPattern bounds a client-supplied idempotency key. It is deliberately
// permissive about shape — a UUID, a ULID and an upstream invoice reference all
// pass — but not about size or whitespace.
var itemIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:@/-]{1,128}$`)

// StatusFilter selects which bills the list endpoint returns.
type StatusFilter string

const (
	StatusFilterAll    StatusFilter = ""
	StatusFilterOpen   StatusFilter = "open"
	StatusFilterClosed StatusFilter = "closed"
)

// BillID builds the canonical bill (and workflow) id for a customer's period.
func BillID(customerID string, periodStart time.Time) string {
	return strings.Join([]string{
		billIDPrefix,
		customerID,
		periodStart.UTC().Format(periodLayout),
	}, billIDSeparator)
}

// ParseBillID splits a bill id back into its customer and period. The list
// endpoint uses it to report a customer without a second lookup, and it
// doubles as validation of an id supplied in a URL path.
func ParseBillID(billID string) (customerID, period string, err error) {
	parts := strings.Split(billID, billIDSeparator)
	if len(parts) != 3 || parts[0] != billIDPrefix {
		return "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q, want %s%scustomer%s%s",
				billID, billIDPrefix, billIDSeparator, billIDSeparator, periodHint).Err()
	}
	if !customerIDPattern.MatchString(parts[1]) {
		return "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q: bad customer id", billID).Err()
	}
	if _, perr := time.Parse(periodLayout, parts[2]); perr != nil {
		return "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q: period must be %s", billID, periodHint).Err()
	}
	return parts[1], parts[2], nil
}

// DefaultPeriod is the current UTC calendar month.
func DefaultPeriod(now time.Time) (start, end time.Time) {
	utc := now.UTC()
	start = time.Date(utc.Year(), utc.Month(), 1, 0, 0, 0, 0, time.UTC)
	return start, start.AddDate(0, 1, 0)
}

// ResolvePeriod fills in whichever end of the billing period the client left
// out. Supplying only a start means "one month from there"; supplying only an
// end means "the current month up to there", which is what makes a short demo
// period expressible without also having to state the start.
func ResolvePeriod(now time.Time, start, end *time.Time) (time.Time, time.Time, error) {
	defaultStart, defaultEnd := DefaultPeriod(now)

	resolvedStart, resolvedEnd := defaultStart, defaultEnd
	switch {
	case start != nil && end != nil:
		resolvedStart, resolvedEnd = start.UTC(), end.UTC()
	case start != nil:
		resolvedStart = start.UTC()
		resolvedEnd = resolvedStart.AddDate(0, 1, 0)
	case end != nil:
		resolvedEnd = end.UTC()
	}

	if !resolvedEnd.After(resolvedStart) {
		return time.Time{}, time.Time{}, errs.B().Code(errs.InvalidArgument).
			Msgf("period_end (%s) must be after period_start (%s)",
				resolvedEnd.Format(time.RFC3339), resolvedStart.Format(time.RFC3339)).Err()
	}

	// A period that is already over would be closed and charged by the workflow
	// the instant it started, so the caller would be handed a 201 and a bill
	// reported as open that is neither. Refuse it instead of lying about it.
	if !resolvedEnd.After(now.UTC()) {
		return time.Time{}, time.Time{}, errs.B().Code(errs.InvalidArgument).
			Msgf("period_end (%s) has already passed; cannot open a bill for a period that is over",
				resolvedEnd.Format(time.RFC3339)).Err()
	}

	return resolvedStart, resolvedEnd, nil
}

// ParseCreateBill turns a create request into the workflow input, or into the
// error the client should see. It parses rather than merely validating: the
// caller gets the trimmed customer id, the typed currency and the resolved
// period back, so there is no second pass that could disagree with this one.
//
// It is a free function, and deliberately not a method: the service struct
// dials Temporal when Encore initialises it, so keeping validation off it is
// what lets these rules be unit tested without a running Temporal server.
func ParseCreateBill(params *CreateBillParams, now time.Time) (workflow.BillInput, error) {
	if params == nil {
		return workflow.BillInput{}, errs.B().Code(errs.InvalidArgument).Msg("missing request body").Err()
	}

	customerID := strings.TrimSpace(params.CustomerID)
	if !customerIDPattern.MatchString(customerID) {
		return workflow.BillInput{}, errs.B().Code(errs.InvalidArgument).
			Msgf("customer_id must match %s", customerIDPattern).Err()
	}

	currency, err := money.ParseCurrency(params.Currency)
	if err != nil {
		return workflow.BillInput{}, errs.B().Code(errs.InvalidArgument).
			Msgf("currency must be one of USD, GEL; got %q", params.Currency).Err()
	}

	start, end, err := ResolvePeriod(now, params.PeriodStart, params.PeriodEnd)
	if err != nil {
		return workflow.BillInput{}, err
	}

	return workflow.BillInput{
		BillID:      BillID(customerID, start),
		CustomerID:  customerID,
		Currency:    currency,
		PeriodStart: start,
		PeriodEnd:   end,
	}, nil
}

// lineItemFields are the parts of an add-item request that can be checked
// without knowing anything about the bill it is destined for.
type lineItemFields struct {
	description string
	currency    money.Currency
	amount      money.Money
	id          string // empty when the client supplied no idempotency key
}

// parseLineItemFields applies every rule that needs only the request itself,
// which is what lets those rules run in Validate before the API layer spends a
// Temporal query discovering the bill's currency.
func parseLineItemFields(params *AddLineItemParams) (lineItemFields, error) {
	if params == nil {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).Msg("missing request body").Err()
	}

	description := strings.TrimSpace(params.Description)
	switch {
	case description == "":
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msg("description is required").Err()
	case len(description) > maxDescriptionLen:
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msgf("description must be at most %d bytes", maxDescriptionLen).Err()
	}

	currency, err := money.ParseCurrency(params.Currency)
	if err != nil {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msgf("currency must be one of USD, GEL; got %q", params.Currency).Err()
	}

	amount, err := money.New(params.AmountMinorUnits, currency)
	if err != nil {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).Msg(err.Error()).Err()
	}
	if amount.IsZero() {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msg("amount_minor_units must not be zero").Err()
	}

	id := strings.TrimSpace(params.ID)
	if id != "" && !itemIDPattern.MatchString(id) {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msgf("id must be at most %d characters of [A-Za-z0-9._:@/-]", maxItemIDLen).Err()
	}

	return lineItemFields{description: description, currency: currency, amount: amount, id: id}, nil
}

// Validate is Encore's request-validation hook: it is never called from this
// package, but Encore type-asserts the request payload for it and calls it
// after deserialising the body, before the handler.
//
// This is the one request type that earns a hook. AddLineItem has to query
// Temporal for the bill's currency before it can finish validating, so running
// the bill-independent rules here spares that round-trip on a malformed body.
// CreateBill and ListBills validate as their first statement, so a hook on
// those types would only do the same work twice — which is why they have none.
//
// Only the bill-independent rules can live here; the currency match needs the
// bill, and stays in ParseLineItem.
func (p *AddLineItemParams) Validate() error {
	_, err := parseLineItemFields(p)
	return err
}

// ParseLineItem turns an add-item request into the signal payload. It is
// parseLineItemFields plus the two things that need context the request does
// not carry: the bill's currency, and an id to fall back on.
//
// generatedID is used when the client supplies no idempotency key. It is passed
// in rather than generated here so this function stays pure and its output is
// predictable in tests.
func ParseLineItem(params *AddLineItemParams, billCurrency money.Currency, generatedID string) (workflow.AddLineItemRequest, error) {
	fields, err := parseLineItemFields(params)
	if err != nil {
		return workflow.AddLineItemRequest{}, err
	}

	// One currency per bill. Adding a GEL fee to a USD bill would need an
	// exchange rate and a rate timestamp, neither of which a fees API should
	// invent on the client's behalf.
	//
	// Encore's errs has no 422, so this is a 400 invalid_argument.
	if fields.currency != billCurrency {
		return workflow.AddLineItemRequest{}, errs.B().Code(errs.InvalidArgument).
			Meta("bill_currency", string(billCurrency), "item_currency", string(fields.currency)).
			Msgf("bill is denominated in %s; cannot add a %s line item", billCurrency, fields.currency).Err()
	}

	id := fields.id
	if id == "" {
		id = generatedID
	}
	if id == "" {
		return workflow.AddLineItemRequest{}, errs.B().Code(errs.Internal).
			Msg("could not determine a line item id").Err()
	}

	return workflow.AddLineItemRequest{
		ID:          id,
		Description: fields.description,
		Amount:      fields.amount,
	}, nil
}

// ParseStatusFilter validates the list endpoint's status query parameter.
func ParseStatusFilter(s string) (StatusFilter, error) {
	switch f := StatusFilter(strings.ToLower(strings.TrimSpace(s))); f {
	case StatusFilterAll, StatusFilterOpen, StatusFilterClosed:
		return f, nil
	default:
		return "", errs.B().Code(errs.InvalidArgument).
			Msgf("status must be one of %q, %q or empty; got %q",
				StatusFilterOpen, StatusFilterClosed, s).Err()
	}
}

// ParseListParams normalises the list request.
func ParseListParams(params *ListBillsParams) (StatusFilter, string, int, error) {
	if params == nil {
		return StatusFilterAll, "", defaultPageSize, nil
	}

	status, err := ParseStatusFilter(params.Status)
	if err != nil {
		return "", "", 0, err
	}

	customerID := strings.TrimSpace(params.CustomerID)
	if customerID != "" && !customerIDPattern.MatchString(customerID) {
		return "", "", 0, errs.B().Code(errs.InvalidArgument).
			Msgf("customer_id must match %s", customerIDPattern).Err()
	}

	pageSize := params.PageSize
	switch {
	case pageSize <= 0:
		pageSize = defaultPageSize
	case pageSize > maxPageSize:
		return "", "", 0, errs.B().Code(errs.InvalidArgument).
			Msgf("page_size must be at most %d", maxPageSize).Err()
	}

	return status, customerID, pageSize, nil
}

// visibilityQuery builds the Temporal visibility filter for a bill listing.
//
// customerID is only included when the CustomerId search attribute is
// registered; otherwise the caller filters client-side, which is why it is
// passed separately from the rest of the filter rather than baked in here.
func visibilityQuery(status StatusFilter, customerID string) string {
	clauses := []string{fmt.Sprintf("WorkflowType = %q", workflow.WorkflowType)}

	switch status {
	case StatusFilterOpen:
		clauses = append(clauses, "ExecutionStatus = 'Running'")
	case StatusFilterClosed:
		clauses = append(clauses, "ExecutionStatus = 'Completed'")
	}

	if customerID != "" {
		clauses = append(clauses, fmt.Sprintf("%s = %q", CustomerIDSearchAttribute, customerID))
	}

	return strings.Join(clauses, " AND ")
}
