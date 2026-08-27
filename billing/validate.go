package billing

import (
	"regexp"
	"strings"
	"time"

	"encore.app/money"
	"encore.app/workflow"
	"encore.dev/beta/errs"
)

// Bill identity.
//
// A bill's id is also its Temporal workflow id, which is what makes "one bill
// per customer per currency per period" an invariant enforced by the server
// rather than by a unique index we remembered to add. Starting a second
// workflow with the same id is refused by Temporal itself.
const (
	billIDPrefix    = "bill"
	billIDSeparator = "::"
	// periodLayout renders the period as YYYY-MM. Taken from the workflow
	// package rather than spelled again here, because the worker service formats
	// the same period into the same projection column.
	periodLayout = workflow.PeriodLayout
	// periodHint is periodLayout written the way a human reads it, for error
	// messages. Showing a client Go's reference-time layout would be noise.
	periodHint = "YYYY-MM"
)

// billIDHint is the id's shape spelled out for error messages, built from the
// same parts the id is built from so the two cannot drift.
var billIDHint = strings.Join(
	[]string{billIDPrefix, "customer", "currency", periodHint}, billIDSeparator)

// currencyHint lists the billable currencies for error messages.
var currencyHint = strings.Join([]string{string(money.USD), string(money.GEL)}, ", ")

// customerIDPattern keeps customer ids free of the separator, so a bill id
// parses back apart unambiguously, and free of anything that would need
// escaping in a URL path or a Temporal visibility query.
var customerIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Pagination bounds for the list endpoint. Every filter runs in SQL, so a page
// is exactly this size until the last one.
const (
	defaultPageSize = 50
	maxPageSize     = 200
)

// Bounds on client-supplied strings. Workflow history is finite and a bill is
// append-only, so unbounded input is a real limit rather than a theoretical
// one: enough oversized line items will push a bill past Temporal's history
// cap and terminate it.
//
// Taken from the workflow package rather than spelled again here, for the same
// reason periodLayout is: the workflow enforces these too, on the CLI path that
// never reaches this file, and two copies of a bound are two bounds.
const (
	maxDescriptionLen = workflow.MaxDescriptionLen
	maxItemIDLen      = workflow.MaxItemIDLen
)

// itemIDPattern bounds a client-supplied idempotency key.
var itemIDPattern = workflow.ItemIDPattern

// StatusFilter selects which bills the list endpoint returns.
type StatusFilter string

const (
	StatusFilterAll    StatusFilter = ""
	StatusFilterOpen   StatusFilter = "open"
	StatusFilterClosed StatusFilter = "closed"
)

// BillID builds the canonical bill (and workflow) id for one customer, one
// currency and one period.
//
// Currency is part of the id rather than merely a field on the bill. A bill
// holds a single currency, so a customer billed in both USD and GEL in the same
// month needs two bills — and two bills need two ids. Leaving currency out of
// the id would make that second create collide with the first and be refused,
// denying a bill the service is perfectly able to keep.
func BillID(customerID string, currency money.Currency, periodStart time.Time) string {
	return strings.Join([]string{
		billIDPrefix,
		customerID,
		string(currency),
		periodStart.UTC().Format(periodLayout),
	}, billIDSeparator)
}

// ParseBillID splits a bill id back into its customer, currency and period. The
// list endpoint uses it to report all three without a second lookup, and it
// doubles as validation of an id supplied in a URL path.
func ParseBillID(billID string) (customerID string, currency money.Currency, period string, err error) {
	parts := strings.Split(billID, billIDSeparator)
	if len(parts) != 4 || parts[0] != billIDPrefix {
		return "", "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q, want %s", billID, billIDHint).Err()
	}
	if !customerIDPattern.MatchString(parts[1]) {
		return "", "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q: bad customer id", billID).Err()
	}

	// Parsed and then compared back, so only the canonical upper-case spelling
	// is accepted. ParseCurrency alone would let "usd" through, and an id that
	// has two spellings is an id that identifies two workflows — which is
	// exactly the uniqueness this scheme exists to provide.
	parsed, cerr := money.ParseCurrency(parts[2])
	if cerr != nil || string(parsed) != parts[2] {
		return "", "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q: currency must be one of %s", billID, currencyHint).Err()
	}

	if _, perr := time.Parse(periodLayout, parts[3]); perr != nil {
		return "", "", "", errs.B().Code(errs.InvalidArgument).
			Msgf("malformed bill id %q: period must be %s", billID, periodHint).Err()
	}
	return parts[1], parsed, parts[3], nil
}

// EnsureCurrentPeriod refuses a request aimed at any month but the one in
// progress. period is the YYYY-MM half of the bill id, as ParseBillID returns
// it, so this costs a string compare and no I/O at all.
//
// It is what bounds the write paths that take their id from the URL — CloseBill
// and AddLineItem — to the id space CreateBill has for free. A create derives
// its period from the clock and so can only ever address the current month; the
// other two are handed an id and, without this, can name any month that ever
// existed. That difference is the whole reason those endpoints needed different
// reasoning about a bill Temporal has forgotten: with all three pinned to the
// month in progress, every bill any of them can address is at most a month old
// and therefore still inside the retention window. It is also what makes their
// answers stable — an unbounded endpoint answers a bill Temporal remembers and
// a bill it has purged differently, which turns one unchanging request into two
// answers depending on when it is sent.
//
// The refusals differ because the two mistakes differ. A period that has ended
// is a conflict with the bill's state — the period-end timer has already closed
// it, or is closing it now — so it is 409, and the message points at the
// endpoint that does have the bill, which is the same place for a refused close
// and a refused add. A period that has not started is a malformed request: no
// such bill can exist yet, because the period is taken from the clock at create
// time and never from the caller.
//
// Months compare as strings because periodLayout is zero-padded, which is the
// same property the projection's period filters rely on.
func EnsureCurrentPeriod(billID, period string, now time.Time) error {
	current := monthStart(now).Format(periodLayout)
	switch {
	case period == current:
		return nil

	case period < current:
		return errs.B().Code(errs.Aborted).
			Meta("bill_id", billID, "period", period, "current_period", current).
			Msgf("billing period %s has ended, so bill %q is no longer open; read it with GET /bills/%s",
				period, billID, billID).Err()

	default:
		return errs.B().Code(errs.InvalidArgument).
			Meta("bill_id", billID, "period", period, "current_period", current).
			Msgf("billing period %s has not started; a bill covers the month it is created in, which is %s",
				period, current).Err()
	}
}

// monthStart is the first instant of the UTC calendar month containing t.
func monthStart(t time.Time) time.Time {
	utc := t.UTC()
	return time.Date(utc.Year(), utc.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// monthEnd is the exclusive end of the UTC calendar month containing t: the
// first instant of the month after it.
//
// It adds a month to the *first* of the month rather than to t itself, because
// Go normalises an overflowing date and 31 January plus one month is 3 March,
// not 28 February. Anchoring on the 1st makes that impossible.
func monthEnd(t time.Time) time.Time {
	return monthStart(t).AddDate(0, 1, 0)
}

// DefaultPeriod is the current UTC calendar month.
func DefaultPeriod(now time.Time) (start, end time.Time) {
	return monthStart(now), monthEnd(now)
}

// ResolvePeriod returns the billing period for a bill created at now: the UTC
// calendar month containing it, with its end brought forward when maxDuration
// is non-zero.
//
// The period is never taken from the request. A bill covers the month it is
// created in, which is what lets that month be part of the bill id.
//
// maxDuration is the configured cap (see Config.MaxPeriodSeconds) and exists so
// the period-end timer can be watched firing in a development environment. It
// can only pull the end earlier, never push it out, so the period stays inside
// its month no matter what it is set to — which is why this function cannot
// fail and returns no error.
func ResolvePeriod(now time.Time, maxDuration time.Duration) (start, end time.Time) {
	start, end = DefaultPeriod(now)
	if maxDuration <= 0 {
		return start, end
	}
	if capped := now.UTC().Add(maxDuration); capped.Before(end) {
		end = capped
	}
	return start, end
}

// ParseCreateBill turns a create request into the workflow input, or into the
// error the client should see. It parses rather than merely validating: the
// caller gets the trimmed customer id, the typed currency and the resolved
// period back, so there is no second pass that could disagree with this one.
//
// The period is derived from now and the configured cap, never taken from the
// request. A bill covers the calendar month it is created in, which is what
// lets its month serve as part of the bill id.
//
// It is a free function, and deliberately not a method: the service struct
// dials Temporal when Encore initialises it, so keeping validation off it is
// what lets these rules be unit tested without a running Temporal server.
func ParseCreateBill(params *CreateBillParams, now time.Time, maxPeriod time.Duration) (workflow.BillInput, error) {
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
			Msgf("currency must be one of %s; got %q", currencyHint, params.Currency).Err()
	}

	start, end := ResolvePeriod(now, maxPeriod)

	return workflow.BillInput{
		BillID:      BillID(customerID, currency, start),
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
	id          string // the client's idempotency key, required and trimmed
}

// parseLineItemFields applies every rule that needs only the request itself,
// which is what lets those rules run in Validate before the API layer spends a
// round trip to Temporal on a body that cannot be accepted.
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
			Msgf("currency must be one of %s; got %q", currencyHint, params.Currency).Err()
	}

	amount, err := money.New(params.AmountMinorUnits, currency)
	if err != nil {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).Msg(err.Error()).Err()
	}
	if amount.IsZero() {
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msg("amount_minor_units must not be zero").Err()
	}

	// The idempotency key is required, not optional. Delivery to the workflow is
	// at-least-once and a client that times out cannot tell a lost request from
	// a lost response, so a retry is ordinary rather than exceptional — and a key
	// the server invents per call is a different key each time, which turns that
	// retry into a second fee on the customer's bill. Every other invariant in
	// this API is enforced rather than documented; this one was the exception,
	// and it was the one that costs money.
	id := strings.TrimSpace(params.ID)
	switch {
	case id == "":
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msg("id is required: it is the idempotency key that keeps a retried fee " +
				"from being charged twice").Err()
	case !itemIDPattern.MatchString(id):
		return lineItemFields{}, errs.B().Code(errs.InvalidArgument).
			Msgf("id must be at most %d characters of [A-Za-z0-9._:@/-]", maxItemIDLen).Err()
	}

	return lineItemFields{description: description, currency: currency, amount: amount, id: id}, nil
}

// Validate is Encore's request-validation hook: it is never called from this
// package, but Encore type-asserts the request payload for it and calls it
// after deserialising the body, before the handler.
//
// This is the one request type that earns a hook. AddLineItem reaches Temporal
// to apply the item, and a body that was never going to be accepted should not
// cost a round trip to find that out. CreateBill and ListBills validate as their
// first statement, so a hook on those types would only do the same work twice —
// which is why they have none.
//
// Only the bill-independent rules can live here; the currency match needs the
// bill's own currency, and stays in ParseLineItem.
func (p *AddLineItemParams) Validate() error {
	_, err := parseLineItemFields(p)
	return err
}

// ParseLineItem turns an add-item request into the update payload. It is
// parseLineItemFields plus the one thing that needs context the request does not
// carry: the bill's currency.
//
// It takes no fallback id. The idempotency key is the client's to choose and
// required of it, so there is nothing left for this layer to invent — which also
// leaves the function pure, and its output predictable in tests.
func ParseLineItem(params *AddLineItemParams, billCurrency money.Currency) (workflow.AddLineItemRequest, error) {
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

	return workflow.AddLineItemRequest{
		ID:          fields.id,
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

// MonthRange is an inclusive span of calendar months, written the way a bill's
// period is written: YYYY-MM. Either end may be absent, meaning unbounded.
//
// It holds the months themselves rather than the instants they cover, because
// the listing compares them against the period a bill carries in its own id.
// That is an exact comparison — no window, and no slack for the gap between
// this service's clock and Temporal's.
type MonthRange struct {
	// From and To are the inclusive bounds, empty for unbounded.
	From, To string
}

// ParseMonthRange validates the list endpoint's from and to parameters.
//
// Both are optional and both are inclusive: from alone is "that month onwards",
// to alone is "up to the end of that month", from equal to to is a single
// month, and neither is every bill there has ever been.
func ParseMonthRange(from, to string) (MonthRange, error) {
	r := MonthRange{From: strings.TrimSpace(from), To: strings.TrimSpace(to)}

	if r.From != "" {
		if err := validateMonth("from", r.From); err != nil {
			return MonthRange{}, err
		}
	}
	if r.To != "" {
		if err := validateMonth("to", r.To); err != nil {
			return MonthRange{}, err
		}
	}

	// Zero-padded YYYY-MM orders correctly as a string, so the bounds compare
	// without being parsed.
	if r.From != "" && r.To != "" && r.From > r.To {
		return MonthRange{}, errs.B().Code(errs.InvalidArgument).
			Msgf("from %q is after to %q", r.From, r.To).Err()
	}
	return r, nil
}

// validateMonth checks one YYYY-MM bound. The error names the parameter,
// because "from or to, one of them, is malformed" is not a useful thing to be
// told.
func validateMonth(param, value string) error {
	if _, err := time.Parse(periodLayout, value); err != nil {
		return errs.B().Code(errs.InvalidArgument).
			Msgf("%s must be %s; got %q", param, periodHint, value).Err()
	}
	return nil
}

// ListQuery is a validated bill listing: what ParseListParams makes of the raw
// query parameters.
type ListQuery struct {
	Status     StatusFilter
	CustomerID string
	Months     MonthRange
	PageSize   int
}

// ParseListParams normalises the list request.
func ParseListParams(params *ListBillsParams) (ListQuery, error) {
	if params == nil {
		return ListQuery{Status: StatusFilterAll, PageSize: defaultPageSize}, nil
	}

	status, err := ParseStatusFilter(params.Status)
	if err != nil {
		return ListQuery{}, err
	}

	customerID := strings.TrimSpace(params.CustomerID)
	if customerID != "" && !customerIDPattern.MatchString(customerID) {
		return ListQuery{}, errs.B().Code(errs.InvalidArgument).
			Msgf("customer_id must match %s", customerIDPattern).Err()
	}

	months, err := ParseMonthRange(params.From, params.To)
	if err != nil {
		return ListQuery{}, err
	}

	pageSize := params.PageSize
	switch {
	case pageSize <= 0:
		pageSize = defaultPageSize
	case pageSize > maxPageSize:
		return ListQuery{}, errs.B().Code(errs.InvalidArgument).
			Msgf("page_size must be at most %d", maxPageSize).Err()
	}

	return ListQuery{
		Status:     status,
		CustomerID: customerID,
		Months:     months,
		PageSize:   pageSize,
	}, nil
}
