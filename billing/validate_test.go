package billing

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"encore.app/money"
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

// Only the month in progress can still need closing, and that is decided from
// the id and the clock rather than from either store.
func TestEnsureCurrentPeriodAcceptsOnlyTheMonthInProgress(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		period string
		want   errs.ErrCode
	}{
		// The bill a create would open right now: the only one a close can reach.
		"current month": {"2026-01", errs.OK},

		// Already closed, or closing as this arrives. 409, because the request is
		// well-formed and the caller is permitted — it conflicts with the state
		// the period-end timer has already put the bill in.
		"last month":      {"2025-12", errs.Aborted},
		"last year":       {"2025-01", errs.Aborted},
		"long since past": {"2024-06", errs.Aborted},

		// No such bill can exist yet: the period is taken from the clock at create
		// time and never from the caller, so this is a malformed request rather
		// than a conflict.
		"next month": {"2026-02", errs.InvalidArgument},
		"next year":  {"2027-01", errs.InvalidArgument},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			id := "bill::cust_42::USD::" + tt.period
			err := EnsureCurrentPeriod(id, tt.period, testNow)

			if tt.want == errs.OK {
				if err != nil {
					t.Fatalf("EnsureCurrentPeriod(%s) = %v, want nil", tt.period, err)
				}
				return
			}
			requireCode(t, err, tt.want)
		})
	}
}

// The month turns over in UTC, like every other period decision here. Taking it
// from the caller's wall clock would make a bill closeable in one timezone and
// refused in another at the same instant.
func TestEnsureCurrentPeriodTurnsOverInUTC(t *testing.T) {
	t.Parallel()

	const period = "2026-01"
	id := "bill::cust_42::USD::" + period

	// The last instant of January, and the first of February.
	lastInstant := time.Date(2026, 1, 31, 23, 59, 59, 0, time.UTC)
	if err := EnsureCurrentPeriod(id, period, lastInstant); err != nil {
		t.Errorf("at %s the period is still current, got %v", lastInstant, err)
	}

	firstOfNext := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	requireCode(t, EnsureCurrentPeriod(id, period, firstOfNext), errs.Aborted)

	// 2 February in Tbilisi is still 1 February in UTC, so a January bill is past
	// either way — but a *February* bill is current, and would not be if the
	// offset were taken at face value as March.
	tbilisi := time.FixedZone("+04", 4*60*60)
	inTbilisi := time.Date(2026, 3, 1, 2, 0, 0, 0, tbilisi) // 2026-02-28T22:00Z
	if err := EnsureCurrentPeriod("bill::cust_42::USD::2026-02", "2026-02", inTbilisi); err != nil {
		t.Errorf("at %s (%s UTC) February is still current, got %v", inTbilisi, inTbilisi.UTC(), err)
	}
}

// The refusal has to send the caller somewhere. A close of an ended period is
// the one case where the API knows the invoice exists and cannot return it, so
// naming the endpoint that can is the whole deliverable — a bare "409 conflict"
// would leave a caller retrying the close forever.
func TestEnsureCurrentPeriodPointsAnEndedPeriodAtGetBill(t *testing.T) {
	t.Parallel()

	const id = "bill::cust_42::USD::2025-12"

	err := EnsureCurrentPeriod(id, "2025-12", testNow)
	requireCode(t, err, errs.Aborted)

	for _, want := range []string{"2025-12", "GET /bills/" + id} {
		if msg := err.Error(); !strings.Contains(msg, want) {
			t.Errorf("error = %q, want it to mention %q", msg, want)
		}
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
		ID:               "item-1",
		Description:      "  API calls  ",
		AmountMinorUnits: 1999,
		Currency:         "usd",
	}, money.USD)
	if err != nil {
		t.Fatalf("ParseLineItem: %v", err)
	}

	if item.ID != "item-1" {
		t.Errorf("id = %q, want the client's key", item.ID)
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
	}, money.USD)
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
		ID:               "item-credit",
		Description:      "Loyalty credit",
		AmountMinorUnits: -500,
		Currency:         "GEL",
	}, money.GEL)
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
		ID:               "item-gel",
		Description:      "Tbilisi surcharge",
		AmountMinorUnits: 500,
		Currency:         "GEL",
	}, money.USD)

	requireCode(t, err, errs.InvalidArgument)
	if meta := errs.Meta(err); meta["bill_currency"] != "USD" || meta["item_currency"] != "GEL" {
		t.Errorf("error metadata = %v, want both currencies recorded", meta)
	}
}

func TestParseLineItemRejectsBadInput(t *testing.T) {
	t.Parallel()

	tests := map[string]*AddLineItemParams{
		"nil body":             nil,
		"missing description":  {ID: "k", AmountMinorUnits: 100, Currency: "USD"},
		"blank description":    {ID: "k", Description: "   ", AmountMinorUnits: 100, Currency: "USD"},
		"overlong description": {ID: "k", Description: strings.Repeat("x", maxDescriptionLen+1), AmountMinorUnits: 100, Currency: "USD"},
		"missing currency":     {ID: "k", Description: "API calls", AmountMinorUnits: 100},
		"unsupported currency": {ID: "k", Description: "API calls", AmountMinorUnits: 100, Currency: "EUR"},
		"zero amount":          {ID: "k", Description: "API calls", AmountMinorUnits: 0, Currency: "USD"},

		// The idempotency key is required, not defaulted. A server-generated key
		// is a fresh key on every retry, so accepting an add without one is how a
		// timed-out client ends up charged twice.
		"missing id": {Description: "API calls", AmountMinorUnits: 100, Currency: "USD"},
		"blank id":   {ID: "   ", Description: "API calls", AmountMinorUnits: 100, Currency: "USD"},
	}

	for name, params := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseLineItem(params, money.USD)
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
	if q.Months.From != "" || q.Months.To != "" {
		t.Errorf("months = %q..%q, want both unbounded", q.Months.From, q.Months.To)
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

	r := monthRange(t, " 2026-02 ", "2026-04")
	if r.From != "2026-02" || r.To != "2026-04" {
		t.Errorf("range = %q..%q, want 2026-02..2026-04 trimmed", r.From, r.To)
	}

	// Either bound stands alone, and the missing one stays unbounded.
	if from := monthRange(t, "2026-03", ""); from.From != "2026-03" || from.To != "" {
		t.Errorf("range = %q..%q, want an open upper bound", from.From, from.To)
	}
	if to := monthRange(t, "", "2026-03"); to.From != "" || to.To != "2026-03" {
		t.Errorf("range = %q..%q, want an open lower bound", to.From, to.To)
	}

	// A single month is a range whose ends are equal, and it must not be read
	// as running on into the next year.
	if one := monthRange(t, "2026-12", "2026-12"); one.From != one.To {
		t.Errorf("range = %q..%q, want one month", one.From, one.To)
	}

	// Zero-padded YYYY-MM compares correctly as a string, which is what lets
	// the bounds be validated and filtered without being parsed.
	rejected := map[string][2]string{
		"a from with no month":      {"2026", ""},
		"a to with month 13":        {"", "2026-13"},
		"a range running backwards": {"2026-06", "2026-01"},
		"a from that is not a date": {"August", ""},
	}
	for name, bounds := range rejected {
		t.Run(name, func(t *testing.T) {
			_, err := ParseMonthRange(bounds[0], bounds[1])
			requireCode(t, err, errs.InvalidArgument)
		})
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

func TestPageTokenRoundTrip(t *testing.T) {
	t.Parallel()

	if got := encodePageToken(listCursor{}); got != "" {
		t.Errorf("encodePageToken(zero) = %q, want empty", got)
	}

	want := listCursor{
		OpenedAt: time.Date(2026, 8, 26, 2, 26, 36, 390267000, time.UTC),
		ID:       "bill::cust_42::USD::2026-08",
	}
	got, err := decodePageToken(encodePageToken(want))
	if err != nil {
		t.Fatalf("decodePageToken: %v", err)
	}
	if !got.OpenedAt.Equal(want.OpenedAt) || got.ID != want.ID {
		t.Errorf("round trip = %+v, want %+v", got, want)
	}

	// An absent token is the start of the listing, not an error, so a client
	// can pass an empty next_page_token straight back.
	if c, err := decodePageToken(""); err != nil || !c.IsZero() {
		t.Errorf("decodePageToken(\"\") = %+v, %v; want the zero cursor", c, err)
	}

	malformed := map[string]string{
		"not base64":      "not!base64",
		"no separator":    base64.URLEncoding.EncodeToString([]byte("1234567890")),
		"empty id":        base64.URLEncoding.EncodeToString([]byte("1234567890|")),
		"unparsable time": base64.URLEncoding.EncodeToString([]byte("recently|bill::c::USD::2026-08")),
	}
	for name, token := range malformed {
		t.Run(name, func(t *testing.T) {
			if _, err := decodePageToken(token); err == nil {
				t.Error("should be rejected")
			} else {
				requireCode(t, err, errs.InvalidArgument)
			}
		})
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
			}, money.USD)
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

// The idempotency key is required, and the refusal has to say so.
//
// TestParseLineItemRejectsBadInput proves an add without a key is a 400, but not
// that it is a 400 for the right reason: the id pattern refuses the empty string
// too, so deleting the required-key rule leaves that test passing and a caller
// reading "id must be at most 128 characters of [A-Za-z0-9._:@/-]" about a field
// they did not send. The message is the whole deliverable here — it is what tells
// a client to start choosing keys rather than to reformat one.
func TestParseLineItemDemandsAnIdempotencyKeyByName(t *testing.T) {
	t.Parallel()

	_, err := ParseLineItem(&AddLineItemParams{
		Description:      "API calls",
		AmountMinorUnits: 1999,
		Currency:         "USD",
	}, money.USD)

	requireCode(t, err, errs.InvalidArgument)
	if msg := err.Error(); !strings.Contains(msg, "id is required") ||
		!strings.Contains(msg, "idempotency key") {
		t.Errorf("error = %q, want it to name the missing key and say what it is for", msg)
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
		}, money.USD)
		if err != nil {
			t.Errorf("ParseLineItem with id %q: %v", id, err)
			continue
		}
		if item.ID != id {
			t.Errorf("id = %q, want %q", item.ID, id)
		}
	}
}
