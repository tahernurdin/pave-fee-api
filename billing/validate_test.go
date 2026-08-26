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

	id := BillID("cust_42", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if id != "bill::cust_42::2026-01" {
		t.Fatalf("BillID = %q, want %q", id, "bill::cust_42::2026-01")
	}

	customerID, period, err := ParseBillID(id)
	if err != nil {
		t.Fatalf("ParseBillID(%q): %v", id, err)
	}
	if customerID != "cust_42" {
		t.Errorf("customer = %q, want %q", customerID, "cust_42")
	}
	if period != "2026-01" {
		t.Errorf("period = %q, want %q", period, "2026-01")
	}
}

// The period is always taken in UTC, so a customer's month does not depend on
// the timezone the caller happened to send.
func TestBillIDUsesUTCPeriod(t *testing.T) {
	t.Parallel()

	// 1 Feb 00:30 in UTC+4 is still 31 Jan in UTC.
	tz := time.FixedZone("UTC+4", 4*60*60)
	local := time.Date(2026, 2, 1, 0, 30, 0, 0, tz)

	if got := BillID("cust_42", local); got != "bill::cust_42::2026-01" {
		t.Errorf("BillID = %q, want the UTC month %q", got, "bill::cust_42::2026-01")
	}
}

func TestParseBillIDRejectsMalformed(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"empty":               "",
		"no prefix":           "cust_42::2026-01",
		"wrong prefix":        "invoice::cust_42::2026-01",
		"too few parts":       "bill::cust_42",
		"too many parts":      "bill::cust_42::2026-01::extra",
		"bad customer id":     "bill::cust 42::2026-01",
		"bad period":          "bill::cust_42::January",
		"period out of range": "bill::cust_42::2026-13",
	}

	for name, id := range tests {
		t.Run(name, func(t *testing.T) {
			_, _, err := ParseBillID(id)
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

	marchStart := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	shortEnd := testNow.Add(30 * time.Second)

	tests := map[string]struct {
		start, end   *time.Time
		wantStart    time.Time
		wantEnd      time.Time
		wantErrCode  errs.ErrCode
		expectingErr bool
	}{
		"neither supplied defaults to this month": {
			wantStart: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			wantEnd:   time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
		},
		"start only runs for a month": {
			start:     &marchStart,
			wantStart: marchStart,
			wantEnd:   time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		},
		"end only keeps the default start": {
			end:       &shortEnd,
			wantStart: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			wantEnd:   shortEnd,
		},
		"both supplied are used as given": {
			start:     &marchStart,
			end:       ptr(marchStart.Add(72 * time.Hour)),
			wantStart: marchStart,
			wantEnd:   marchStart.Add(72 * time.Hour),
		},
		"inverted period is rejected": {
			start:        &marchStart,
			end:          ptr(marchStart.Add(-time.Hour)),
			expectingErr: true,
			wantErrCode:  errs.InvalidArgument,
		},
		"zero-length period is rejected": {
			start:        &marchStart,
			end:          &marchStart,
			expectingErr: true,
			wantErrCode:  errs.InvalidArgument,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			start, end, err := ResolvePeriod(testNow, tt.start, tt.end)
			if tt.expectingErr {
				requireCode(t, err, tt.wantErrCode)
				return
			}
			if err != nil {
				t.Fatalf("ResolvePeriod: %v", err)
			}
			if !start.Equal(tt.wantStart) {
				t.Errorf("start = %s, want %s", start, tt.wantStart)
			}
			if !end.Equal(tt.wantEnd) {
				t.Errorf("end = %s, want %s", end, tt.wantEnd)
			}
		})
	}
}

func TestValidateCreateBill(t *testing.T) {
	t.Parallel()

	in, err := ValidateCreateBill(&CreateBillParams{
		CustomerID: "  cust_42  ",
		Currency:   "usd",
	}, testNow)
	if err != nil {
		t.Fatalf("ValidateCreateBill: %v", err)
	}

	if in.CustomerID != "cust_42" {
		t.Errorf("customer_id = %q, want it trimmed to %q", in.CustomerID, "cust_42")
	}
	if in.Currency != money.USD {
		t.Errorf("currency = %q, want %q (case-normalised)", in.Currency, money.USD)
	}
	if in.BillID != "bill::cust_42::2026-01" {
		t.Errorf("bill_id = %q, want %q", in.BillID, "bill::cust_42::2026-01")
	}
	if want := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC); !in.PeriodEnd.Equal(want) {
		t.Errorf("period_end = %s, want the default %s", in.PeriodEnd, want)
	}
}

func TestValidateCreateBillRejectsBadInput(t *testing.T) {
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
		"inverted period":      {CustomerID: "cust_42", Currency: "USD", PeriodStart: ptr(testNow), PeriodEnd: ptr(testNow.Add(-time.Hour))},
	}

	for name, params := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateCreateBill(params, testNow)
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestValidateLineItem(t *testing.T) {
	t.Parallel()

	item, err := ValidateLineItem(&AddLineItemParams{
		Description:      "  API calls  ",
		AmountMinorUnits: 1999,
		Currency:         "usd",
	}, money.USD, "generated-id")
	if err != nil {
		t.Fatalf("ValidateLineItem: %v", err)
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

func TestValidateLineItemKeepsClientIdempotencyKey(t *testing.T) {
	t.Parallel()

	item, err := ValidateLineItem(&AddLineItemParams{
		ID:               " client-key-1 ",
		Description:      "API calls",
		AmountMinorUnits: 1999,
		Currency:         "USD",
	}, money.USD, "generated-id")
	if err != nil {
		t.Fatalf("ValidateLineItem: %v", err)
	}
	if item.ID != "client-key-1" {
		t.Errorf("id = %q, want the client's key %q", item.ID, "client-key-1")
	}
}

// A credit or adjustment is an ordinary line item.
func TestValidateLineItemAllowsNegativeAmount(t *testing.T) {
	t.Parallel()

	item, err := ValidateLineItem(&AddLineItemParams{
		Description:      "Loyalty credit",
		AmountMinorUnits: -500,
		Currency:         "GEL",
	}, money.GEL, "generated-id")
	if err != nil {
		t.Fatalf("ValidateLineItem: %v", err)
	}
	if item.Amount.Amount != -500 {
		t.Errorf("amount = %d, want -500", item.Amount.Amount)
	}
}

// Requirement 6. Encore's errs has no 422, so the closest honest code is 400
// invalid_argument.
func TestValidateLineItemRejectsCurrencyMismatch(t *testing.T) {
	t.Parallel()

	_, err := ValidateLineItem(&AddLineItemParams{
		Description:      "Tbilisi surcharge",
		AmountMinorUnits: 500,
		Currency:         "GEL",
	}, money.USD, "generated-id")

	requireCode(t, err, errs.InvalidArgument)
	if meta := errs.Meta(err); meta["bill_currency"] != "USD" || meta["item_currency"] != "GEL" {
		t.Errorf("error metadata = %v, want both currencies recorded", meta)
	}
}

func TestValidateLineItemRejectsBadInput(t *testing.T) {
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
			_, err := ValidateLineItem(params, money.USD, "generated-id")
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

func TestValidateListParams(t *testing.T) {
	t.Parallel()

	status, customerID, pageSize, err := ValidateListParams(&ListBillsParams{})
	if err != nil {
		t.Fatalf("ValidateListParams: %v", err)
	}
	if status != StatusFilterAll || customerID != "" {
		t.Errorf("got status=%q customer=%q, want both empty", status, customerID)
	}
	if pageSize != defaultPageSize {
		t.Errorf("page_size = %d, want the default %d", pageSize, defaultPageSize)
	}

	if _, _, _, err := ValidateListParams(&ListBillsParams{PageSize: maxPageSize + 1}); err == nil {
		t.Error("page_size above the cap should be rejected")
	} else {
		requireCode(t, err, errs.InvalidArgument)
	}

	if _, _, _, err := ValidateListParams(&ListBillsParams{CustomerID: "cust 42"}); err == nil {
		t.Error("malformed customer_id should be rejected")
	} else {
		requireCode(t, err, errs.InvalidArgument)
	}
}

func TestVisibilityQuery(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		status     StatusFilter
		customerID string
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
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := visibilityQuery(tt.status, tt.customerID); got != tt.want {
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

func ptr[T any](v T) *T { return &v }

// A period that is already over would be closed and charged by the workflow the
// instant it started, so opening one is refused rather than answered with a 201
// and a bill described as open.
func TestResolvePeriodRejectsAnAlreadyElapsedPeriod(t *testing.T) {
	t.Parallel()

	lastYearStart := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	lastYearEnd := time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC)

	_, _, err := ResolvePeriod(testNow, &lastYearStart, &lastYearEnd)
	requireCode(t, err, errs.InvalidArgument)

	_, err = ValidateCreateBill(&CreateBillParams{
		CustomerID:  "cust_42",
		Currency:    "USD",
		PeriodStart: &lastYearStart,
		PeriodEnd:   &lastYearEnd,
	}, testNow)
	requireCode(t, err, errs.InvalidArgument)
}

// A period ending a moment from now is fine — that is how the period-end timer
// is demonstrated without waiting a month.
func TestResolvePeriodAcceptsAVeryShortPeriod(t *testing.T) {
	t.Parallel()

	end := testNow.Add(5 * time.Second)
	_, resolvedEnd, err := ResolvePeriod(testNow, nil, &end)
	if err != nil {
		t.Fatalf("ResolvePeriod: %v", err)
	}
	if !resolvedEnd.Equal(end) {
		t.Errorf("end = %s, want %s", resolvedEnd, end)
	}
}

// The idempotency key is stored in workflow history and in the dedupe map, so
// it is bounded like every other client-supplied string.
func TestValidateLineItemRejectsUnusableIdempotencyKey(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"too long":       strings.Repeat("k", maxItemIDLen+1),
		"with spaces":    "key with spaces",
		"with newline":   "key\nkey",
		"with separator": "key\x00key",
	}

	for name, id := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateLineItem(&AddLineItemParams{
				ID:               id,
				Description:      "API calls",
				AmountMinorUnits: 1999,
				Currency:         "USD",
			}, money.USD, "generated-id")
			requireCode(t, err, errs.InvalidArgument)
		})
	}
}

func TestValidateLineItemAcceptsCommonIdempotencyKeyShapes(t *testing.T) {
	t.Parallel()

	for _, id := range []string{
		"1e0ae2b3-95c0-43c9-b590-ce9fa2202811", // uuid
		"01ARZ3NDEKTSV4RRFFQ69G5FAV",           // ulid
		"stripe:in_1P0abcXYZ",                  // upstream reference
		"orders/2026-08/17",                    // path-like key
	} {
		item, err := ValidateLineItem(&AddLineItemParams{
			ID:               id,
			Description:      "API calls",
			AmountMinorUnits: 1999,
			Currency:         "USD",
		}, money.USD, "generated-id")
		if err != nil {
			t.Errorf("ValidateLineItem with id %q: %v", id, err)
			continue
		}
		if item.ID != id {
			t.Errorf("id = %q, want %q", item.ID, id)
		}
	}
}
