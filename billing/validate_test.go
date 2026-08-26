package billing

import (
	"strings"
	"testing"
	"time"

	"encore.app/billing/money"
	"encore.dev/beta/errs"
)

// Everything under test here is a free function. That is deliberate: the
// service struct dials Temporal when Encore initialises it, so any test that
// went through an endpoint method would need a running Temporal server. These
// need nothing.

var testNow = time.Date(2026, 1, 17, 9, 30, 0, 0, time.UTC)

func requireCode(t *testing.T, err error, want errs.ErrCode) {
	t.Helper()

	if err == nil {
		t.Fatalf("expected an error with code %v, got nil", want)
	}
	if got := errs.Code(err); got != want {
		t.Fatalf("error code = %v, want %v (err: %v)", got, want, err)
	}
}

func TestBillIDRoundTrip(t *testing.T) {
	t.Parallel()

	id := BillID("cust_42", money.USD, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if id != "bill::cust_42::USD::2026-01" {
		t.Fatalf("BillID = %q, want %q", id, "bill::cust_42::USD::2026-01")
	}

	customerID, currency, period, err := ParseBillID(id)
	if err != nil {
		t.Fatalf("ParseBillID(%q): %v", id, err)
	}
	if customerID != "cust_42" {
		t.Errorf("customer = %q, want %q", customerID, "cust_42")
	}
	if currency != money.USD {
		t.Errorf("currency = %q, want %q", currency, money.USD)
	}
	if period != "2026-01" {
		t.Errorf("period = %q, want %q", period, "2026-01")
	}
}

// Currency is part of a bill's identity, so the same customer and month in two
// currencies are two bills rather than a collision. This is what makes the
// one-currency-per-bill rule livable for a customer who is billed in both.
func TestBillIDSeparatesCurrencies(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	usd := BillID("cust_42", money.USD, start)
	gel := BillID("cust_42", money.GEL, start)

	if usd == gel {
		t.Fatalf("BillID = %q for both USD and GEL; the second create would 409", usd)
	}
}

// The period is always taken in UTC, so a customer's month does not depend on
// the timezone the caller happened to send.
func TestBillIDUsesUTCPeriod(t *testing.T) {
	t.Parallel()

	// 1 Feb 00:30 in UTC+4 is still 31 Jan in UTC.
	tz := time.FixedZone("UTC+4", 4*60*60)
	local := time.Date(2026, 2, 1, 0, 30, 0, 0, tz)

	if got := BillID("cust_42", money.USD, local); got != "bill::cust_42::USD::2026-01" {
		t.Errorf("BillID = %q, want the UTC month %q", got, "bill::cust_42::USD::2026-01")
	}
}

func TestParseBillIDRejectsMalformed(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"empty":                "",
		"no prefix":            "cust_42::USD::2026-01",
		"wrong prefix":         "invoice::cust_42::USD::2026-01",
		"too few parts":        "bill::cust_42::USD",
		"missing currency":     "bill::cust_42::2026-01",
		"too many parts":       "bill::cust_42::USD::2026-01::extra",
		"bad customer id":      "bill::cust 42::USD::2026-01",
		"unsupported currency": "bill::cust_42::EUR::2026-01",
		// Accepting both spellings would mean two workflow ids for one bill.
		"lower-case currency": "bill::cust_42::usd::2026-01",
		"bad period":          "bill::cust_42::USD::January",
		"period out of range": "bill::cust_42::USD::2026-13",
	}

	for name, id := range tests {
		t.Run(name, func(t *testing.T) {
			_, _, _, err := ParseBillID(id)
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestDefaultPeriodIsTheCurrentUTCMonth(t *testing.T) {
	t.Parallel()

	start, end := DefaultPeriod(testNow)
	if want := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC); !start.Equal(want) {
		t.Errorf("start = %s, want %s", start, want)
	}
	if want := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC); !end.Equal(want) {
		t.Errorf("end = %s, want %s", end, want)
	}
}

func TestResolvePeriod(t *testing.T) {
	t.Parallel()

	januaryStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	februaryStart := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)

	t.Run("uncapped covers the whole month", func(t *testing.T) {
		start, end := ResolvePeriod(testNow, 0)
		if !start.Equal(januaryStart) || !end.Equal(februaryStart) {
			t.Errorf("got %s -> %s, want %s -> %s", start, end, januaryStart, februaryStart)
		}
	})

	t.Run("a cap brings the end forward from creation", func(t *testing.T) {
		start, end := ResolvePeriod(testNow, time.Minute)
		if !start.Equal(januaryStart) {
			t.Errorf("start = %s, want the month start %s", start, januaryStart)
		}
		if want := testNow.Add(time.Minute); !end.Equal(want) {
			t.Errorf("end = %s, want %s", end, want)
		}
	})

	// However large the cap, the period cannot leave the month its id names —
	// which is what keeps "one bill per id" and "no overlap" the same statement,
	// with no validation to get wrong.
	t.Run("a cap can never extend the period", func(t *testing.T) {
		for _, cap := range []time.Duration{
			30 * 24 * time.Hour,
			365 * 24 * time.Hour,
			1 << 62,
		} {
			start, end := ResolvePeriod(testNow, cap)
			if !start.Equal(januaryStart) || !end.Equal(februaryStart) {
				t.Errorf("cap %s: got %s -> %s, want the full month %s -> %s",
					cap, start, end, januaryStart, februaryStart)
			}
		}
	})

	// A negative value is treated as no cap rather than as a period that has
	// already ended, since it can only come from a misconfigured environment.
	t.Run("a negative cap is ignored", func(t *testing.T) {
		_, end := ResolvePeriod(testNow, -time.Hour)
		if !end.Equal(februaryStart) {
			t.Errorf("end = %s, want the month end %s", end, februaryStart)
		}
	})
}

// The month is computed by anchoring on its first day, because adding a month
// to the date itself overflows: Go turns 31 January + 1 month into 3 March,
// which would have given a January bill charge of all of February.
func TestDefaultPeriodAnchorsOnTheFirstOfTheMonth(t *testing.T) {
	t.Parallel()

	start, end := DefaultPeriod(time.Date(2026, 1, 31, 23, 59, 59, 0, time.UTC))
	if want := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC); !start.Equal(want) {
		t.Errorf("start = %s, want %s", start, want)
	}
	if want := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC); !end.Equal(want) {
		t.Errorf("end = %s, want %s (not 3 March, which AddDate would give)", end, want)
	}
}

func TestParseCreateBill(t *testing.T) {
	t.Parallel()

	in, err := ParseCreateBill(&CreateBillParams{
		CustomerID: "  cust_42  ",
		Currency:   "usd",
	}, testNow, 0)
	if err != nil {
		t.Fatalf("ParseCreateBill: %v", err)
	}

	if in.CustomerID != "cust_42" {
		t.Errorf("customer_id = %q, want it trimmed to %q", in.CustomerID, "cust_42")
	}
	if in.Currency != money.USD {
		t.Errorf("currency = %q, want %q (case-normalised)", in.Currency, money.USD)
	}
	if in.BillID != "bill::cust_42::USD::2026-01" {
		t.Errorf("bill_id = %q, want %q", in.BillID, "bill::cust_42::USD::2026-01")
	}
	if want := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC); !in.PeriodEnd.Equal(want) {
		t.Errorf("period_end = %s, want the default %s", in.PeriodEnd, want)
	}
}

func TestParseCreateBillRejectsBadInput(t *testing.T) {
	t.Parallel()

	tests := map[string]*CreateBillParams{
		"nil body":                nil,
		"missing customer id":     {Currency: "USD"},
		"customer id with spaces": {CustomerID: "cust 42", Currency: "USD"},
		"customer id with separator": {
			CustomerID: "cust::42", Currency: "USD",
		},
		"customer id too long": {CustomerID: strings.Repeat("a", 65), Currency: "USD"},
		"missing currency":     {CustomerID: "cust_42"},
		"unsupported currency": {CustomerID: "cust_42", Currency: "EUR"},
	}

	for name, params := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseCreateBill(params, testNow, 0)
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestParseLineItem(t *testing.T) {
	t.Parallel()

	item, err := ParseLineItem(&AddLineItemParams{
		Description:      "  API calls  ",
		AmountMinorUnits: 1999,
		Currency:         "usd",
	}, money.USD, "generated-id")
	if err != nil {
		t.Fatalf("ParseLineItem: %v", err)
	}

	if item.ID != "generated-id" {
		t.Errorf("id = %q, want the generated id when none is supplied", item.ID)
	}
	if item.Description != "API calls" {
		t.Errorf("description = %q, want it trimmed", item.Description)
	}
	if item.Amount != (money.Money{Amount: 1999, Currency: money.USD}) {
		t.Errorf("amount = %+v, want {1999 USD}", item.Amount)
	}
}

func TestParseLineItemKeepsClientIdempotencyKey(t *testing.T) {
	t.Parallel()

	item, err := ParseLineItem(&AddLineItemParams{
		ID:               " client-key-1 ",
		Description:      "API calls",
		AmountMinorUnits: 1999,
		Currency:         "USD",
	}, money.USD, "generated-id")
	if err != nil {
		t.Fatalf("ParseLineItem: %v", err)
	}
	if item.ID != "client-key-1" {
		t.Errorf("id = %q, want the client's key %q", item.ID, "client-key-1")
	}
}

// A credit or adjustment is an ordinary line item.
func TestParseLineItemAllowsNegativeAmount(t *testing.T) {
	t.Parallel()

	item, err := ParseLineItem(&AddLineItemParams{
		Description:      "Loyalty credit",
		AmountMinorUnits: -500,
		Currency:         "GEL",
	}, money.GEL, "generated-id")
	if err != nil {
		t.Fatalf("ParseLineItem: %v", err)
	}
	if item.Amount.Amount != -500 {
		t.Errorf("amount = %d, want -500", item.Amount.Amount)
	}
}

// Requirement 6. Encore's errs has no 422, so the closest honest code is 400
// invalid_argument.
func TestParseLineItemRejectsCurrencyMismatch(t *testing.T) {
	t.Parallel()

	_, err := ParseLineItem(&AddLineItemParams{
		Description:      "Tbilisi surcharge",
		AmountMinorUnits: 500,
		Currency:         "GEL",
	}, money.USD, "generated-id")

	requireCode(t, err, errs.InvalidArgument)
	if meta := errs.Meta(err); meta["bill_currency"] != "USD" || meta["item_currency"] != "GEL" {
		t.Errorf("error metadata = %v, want both currencies recorded", meta)
	}
}

func TestParseLineItemRejectsBadInput(t *testing.T) {
	t.Parallel()

	tests := map[string]*AddLineItemParams{
		"nil body":             nil,
		"missing description":  {AmountMinorUnits: 100, Currency: "USD"},
		"blank description":    {Description: "   ", AmountMinorUnits: 100, Currency: "USD"},
		"overlong description": {Description: strings.Repeat("x", maxDescriptionLen+1), AmountMinorUnits: 100, Currency: "USD"},
		"missing currency":     {Description: "API calls", AmountMinorUnits: 100},
		"unsupported currency": {Description: "API calls", AmountMinorUnits: 100, Currency: "EUR"},
		"zero amount":          {Description: "API calls", AmountMinorUnits: 0, Currency: "USD"},
	}

	for name, params := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseLineItem(params, money.USD, "generated-id")
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestParseStatusFilter(t *testing.T) {
	t.Parallel()

	valid := map[string]StatusFilter{
		"":       StatusFilterAll,
		"open":   StatusFilterOpen,
		"OPEN":   StatusFilterOpen,
		"closed": StatusFilterClosed,
		" open ": StatusFilterOpen,
	}
	for in, want := range valid {
		got, err := ParseStatusFilter(in)
		if err != nil {
			t.Errorf("ParseStatusFilter(%q): %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("ParseStatusFilter(%q) = %q, want %q", in, got, want)
		}
	}

	for _, in := range []string{"closing", "all", "running"} {
		_, err := ParseStatusFilter(in)
		requireCode(t, err, errs.InvalidArgument)
	}
}

func TestParseListParams(t *testing.T) {
	t.Parallel()

	q, err := ParseListParams(&ListBillsParams{})
	if err != nil {
		t.Fatalf("ParseListParams: %v", err)
	}
	if q.Status != StatusFilterAll || q.CustomerID != "" {
		t.Errorf("got status=%q customer=%q, want both empty", q.Status, q.CustomerID)
	}
	if !q.Months.Contains("1999-12") || !q.Months.Contains("2099-01") {
		t.Error("an unfiltered listing should contain every period")
	}
	if q.PageSize != defaultPageSize {
		t.Errorf("page_size = %d, want the default %d", q.PageSize, defaultPageSize)
	}

	q, err = ParseListParams(&ListBillsParams{From: " 2026-01 ", To: "2026-06"})
	if err != nil {
		t.Fatalf("ParseListParams: %v", err)
	}
	if q.Months.From != "2026-01" || q.Months.To != "2026-06" {
		t.Errorf("months = %q..%q, want 2026-01..2026-06", q.Months.From, q.Months.To)
	}

	rejected := map[string]*ListBillsParams{
		"page_size above the cap":   {PageSize: maxPageSize + 1},
		"malformed customer_id":     {CustomerID: "cust 42"},
		"a from with no month":      {From: "2026"},
		"a to with month 13":        {To: "2026-13"},
		"a range running backwards": {From: "2026-06", To: "2026-01"},
	}
	for name, params := range rejected {
		if _, err := ParseListParams(params); err == nil {
			t.Errorf("%s should be rejected", name)
		} else {
			requireCode(t, err, errs.InvalidArgument)
		}
	}
}

func TestParseMonthRange(t *testing.T) {
	t.Parallel()

	r := monthRange(t, "2026-02", "2026-04")

	if want := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC); !r.Start.Equal(want) {
		t.Errorf("Start = %s, want %s", r.Start, want)
	}
	// April is inclusive, so the window ends where May begins.
	if want := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC); !r.End.Equal(want) {
		t.Errorf("End = %s, want %s", r.End, want)
	}

	contains := map[string]bool{
		"2026-01": false,
		"2026-02": true,
		"2026-03": true,
		"2026-04": true,
		"2026-05": false,
	}
	for period, want := range contains {
		if got := r.Contains(period); got != want {
			t.Errorf("Contains(%q) = %v, want %v", period, got, want)
		}
	}

	// One month: from and to the same, and December must not be read as the
	// start of a range that runs into the next year.
	if one := monthRange(t, "2026-12", "2026-12"); !one.Contains("2026-12") ||
		one.Contains("2026-11") || one.Contains("2027-01") {
		t.Error("from == to should hold exactly that month")
	}

	// Either bound stands alone, and the missing one stays unbounded.
	from := monthRange(t, "2026-03", "")
	if !from.End.IsZero() {
		t.Errorf("End = %s, want the zero time for an open upper bound", from.End)
	}
	if from.Contains("2026-02") || !from.Contains("2026-03") || !from.Contains("2999-01") {
		t.Error("from alone should be unbounded above")
	}

	to := monthRange(t, "", "2026-03")
	if !to.Start.IsZero() {
		t.Errorf("Start = %s, want the zero time for an open lower bound", to.Start)
	}
	if !to.Contains("1999-01") || !to.Contains("2026-03") || to.Contains("2026-04") {
		t.Error("to alone should be unbounded below")
	}
}

// monthRange parses a range that the test expects to be valid.
func monthRange(t *testing.T, from, to string) MonthRange {
	t.Helper()
	r, err := ParseMonthRange(from, to)
	if err != nil {
		t.Fatalf("ParseMonthRange(%q, %q): %v", from, to, err)
	}
	return r
}

func TestVisibilityQuery(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		status     StatusFilter
		customerID string
		months     MonthRange
		want       string
	}{
		"all bills": {
			status: StatusFilterAll,
			want:   `WorkflowType = "BillWorkflow"`,
		},
		"open bills": {
			status: StatusFilterOpen,
			want:   `WorkflowType = "BillWorkflow" AND ExecutionStatus = 'Running'`,
		},
		"closed bills": {
			status: StatusFilterClosed,
			want:   `WorkflowType = "BillWorkflow" AND ExecutionStatus = 'Completed'`,
		},
		"one customer's open bills": {
			status:     StatusFilterOpen,
			customerID: "cust_42",
			want:       `WorkflowType = "BillWorkflow" AND ExecutionStatus = 'Running' AND CustomerId = "cust_42"`,
		},
		// The StartTime bounds are the month window widened by
		// listStartTimeSlack at each end; ListBills trims the result back to
		// the exact months.
		"one month": {
			months: monthRange(t, "2026-08", "2026-08"),
			want: `WorkflowType = "BillWorkflow"` +
				` AND StartTime >= "2026-07-31T23:00:00Z" AND StartTime < "2026-09-01T01:00:00Z"`,
		},
		"a closed half-year for one customer": {
			status:     StatusFilterClosed,
			customerID: "cust_42",
			months:     monthRange(t, "2026-01", "2026-06"),
			want: `WorkflowType = "BillWorkflow" AND ExecutionStatus = 'Completed' AND CustomerId = "cust_42"` +
				` AND StartTime >= "2025-12-31T23:00:00Z" AND StartTime < "2026-07-01T01:00:00Z"`,
		},
		"everything since a month": {
			months: monthRange(t, "2026-03", ""),
			want:   `WorkflowType = "BillWorkflow" AND StartTime >= "2026-02-28T23:00:00Z"`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := visibilityQuery(tt.status, tt.customerID, tt.months); got != tt.want {
				t.Errorf("visibilityQuery = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPageTokenRoundTrip(t *testing.T) {
	t.Parallel()

	if got := encodePageToken(nil); got != "" {
		t.Errorf("encodePageToken(nil) = %q, want empty", got)
	}

	token := []byte{0x00, 0x01, 0xfe, 0xff}
	decoded, err := decodePageToken(encodePageToken(token))
	if err != nil {
		t.Fatalf("decodePageToken: %v", err)
	}
	if string(decoded) != string(token) {
		t.Errorf("round trip = %v, want %v", decoded, token)
	}

	if _, err := decodePageToken("not!base64"); err == nil {
		t.Error("malformed page_token should be rejected")
	} else {
		requireCode(t, err, errs.InvalidArgument)
	}
}

// The idempotency key is stored in workflow history and in the dedupe map, so
// it is bounded like every other client-supplied string.
func TestParseLineItemRejectsUnusableIdempotencyKey(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"too long":       strings.Repeat("k", maxItemIDLen+1),
		"with spaces":    "key with spaces",
		"with newline":   "key\nkey",
		"with separator": "key\x00key",
	}

	for name, id := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseLineItem(&AddLineItemParams{
				ID:               id,
				Description:      "API calls",
				AmountMinorUnits: 1999,
				Currency:         "USD",
			}, money.USD, "generated-id")
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestParseLineItemAcceptsCommonIdempotencyKeyShapes(t *testing.T) {
	t.Parallel()

	for _, id := range []string{
		"1e0ae2b3-95c0-43c9-b590-ce9fa2202811", // uuid
		"01ARZ3NDEKTSV4RRFFQ69G5FAV",           // ulid
		"stripe:in_1P0abcXYZ",                  // upstream reference
		"orders/2026-08/17",                    // path-like key
	} {
		item, err := ParseLineItem(&AddLineItemParams{
			ID:               id,
			Description:      "API calls",
			AmountMinorUnits: 1999,
			Currency:         "USD",
		}, money.USD, "generated-id")
		if err != nil {
			t.Errorf("ParseLineItem with id %q: %v", id, err)
			continue
		}
		if item.ID != id {
			t.Errorf("id = %q, want %q", item.ID, id)
		}
	}
}
