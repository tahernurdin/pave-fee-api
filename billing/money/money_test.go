package money

import (
	"errors"
	"math"
	"testing"
)

func TestParseCurrency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in      string
		want    Currency
		wantErr bool
	}{
		{in: "USD", want: USD},
		{in: "GEL", want: GEL},
		{in: "usd", want: USD},
		{in: "  gel  ", want: GEL},
		{in: "EUR", wantErr: true},
		{in: "", wantErr: true},
		{in: "US", wantErr: true},
	}

	for _, tt := range tests {
		got, err := ParseCurrency(tt.in)
		if tt.wantErr {
			if !errors.Is(err, ErrUnknownCurrency) {
				t.Errorf("ParseCurrency(%q) error = %v, want ErrUnknownCurrency", tt.in, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseCurrency(%q) unexpected error: %v", tt.in, err)
			continue
		}
		if got != tt.want {
			t.Errorf("ParseCurrency(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestNewRejectsUnknownCurrency(t *testing.T) {
	t.Parallel()

	if _, err := New(100, Currency("EUR")); !errors.Is(err, ErrUnknownCurrency) {
		t.Errorf("New with EUR: error = %v, want ErrUnknownCurrency", err)
	}
	m, err := New(1999, USD)
	if err != nil {
		t.Fatalf("New(1999, USD): %v", err)
	}
	if m.Amount != 1999 || m.Currency != USD {
		t.Errorf("New(1999, USD) = %+v, want {1999 USD}", m)
	}
}

func TestAdd(t *testing.T) {
	t.Parallel()

	a, b := Money{Amount: 1999, Currency: USD}, Money{Amount: 501, Currency: USD}
	got, err := a.Add(b)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	if got.Amount != 2500 {
		t.Errorf("Add amount = %d, want 2500", got.Amount)
	}
	if got.Currency != USD {
		t.Errorf("Add currency = %q, want USD", got.Currency)
	}
}

func TestAddNegativeIsACredit(t *testing.T) {
	t.Parallel()

	total := Money{Amount: 5000, Currency: GEL}
	credit := Money{Amount: -1250, Currency: GEL}
	got, err := total.Add(credit)
	if err != nil {
		t.Fatalf("Add credit: %v", err)
	}
	if got.Amount != 3750 {
		t.Errorf("Add credit amount = %d, want 3750", got.Amount)
	}
}

func TestAddRefusesCurrencyMismatch(t *testing.T) {
	t.Parallel()

	usd := Money{Amount: 100, Currency: USD}
	gel := Money{Amount: 100, Currency: GEL}
	if _, err := usd.Add(gel); !errors.Is(err, ErrCurrencyMismatch) {
		t.Errorf("USD.Add(GEL) error = %v, want ErrCurrencyMismatch", err)
	}
	if _, err := gel.Add(usd); !errors.Is(err, ErrCurrencyMismatch) {
		t.Errorf("GEL.Add(USD) error = %v, want ErrCurrencyMismatch", err)
	}
}

func TestAddDetectsOverflow(t *testing.T) {
	t.Parallel()

	max := Money{Amount: math.MaxInt64, Currency: USD}
	if _, err := max.Add(Money{Amount: 1, Currency: USD}); !errors.Is(err, ErrOverflow) {
		t.Errorf("MaxInt64 + 1: error = %v, want ErrOverflow", err)
	}

	min := Money{Amount: math.MinInt64, Currency: USD}
	if _, err := min.Add(Money{Amount: -1, Currency: USD}); !errors.Is(err, ErrOverflow) {
		t.Errorf("MinInt64 + -1: error = %v, want ErrOverflow", err)
	}
}

func TestSum(t *testing.T) {
	t.Parallel()

	got, err := Sum(USD,
		Money{Amount: 1999, Currency: USD},
		Money{Amount: 250, Currency: USD},
		Money{Amount: -99, Currency: USD},
	)
	if err != nil {
		t.Fatalf("Sum: %v", err)
	}
	if got.Amount != 2150 {
		t.Errorf("Sum amount = %d, want 2150", got.Amount)
	}
}

func TestSumOfNothingIsZeroInCurrency(t *testing.T) {
	t.Parallel()

	got, err := Sum(GEL)
	if err != nil {
		t.Fatalf("Sum(GEL): %v", err)
	}
	if !got.IsZero() || got.Currency != GEL {
		t.Errorf("Sum(GEL) = %+v, want zero GEL", got)
	}
}

func TestSumRefusesForeignAmount(t *testing.T) {
	t.Parallel()

	_, err := Sum(USD,
		Money{Amount: 100, Currency: USD},
		Money{Amount: 100, Currency: GEL},
	)
	if !errors.Is(err, ErrCurrencyMismatch) {
		t.Errorf("Sum with a GEL amount: error = %v, want ErrCurrencyMismatch", err)
	}
}

func TestDecimal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		m    Money
		want string
	}{
		{Money{Amount: 1999, Currency: USD}, "19.99"},
		{Money{Amount: 0, Currency: USD}, "0.00"},
		{Money{Amount: 5, Currency: USD}, "0.05"},
		{Money{Amount: 50, Currency: USD}, "0.50"},
		{Money{Amount: 100, Currency: GEL}, "1.00"},
		{Money{Amount: -1250, Currency: GEL}, "-12.50"},
		{Money{Amount: -1, Currency: USD}, "-0.01"},
		{Money{Amount: math.MaxInt64, Currency: USD}, "92233720368547758.07"},
		{Money{Amount: math.MinInt64, Currency: USD}, "-92233720368547758.08"},
	}

	for _, tt := range tests {
		if got := tt.m.Decimal(); got != tt.want {
			t.Errorf("Money{%d, %s}.Decimal() = %q, want %q", tt.m.Amount, tt.m.Currency, got, tt.want)
		}
	}
}

func TestString(t *testing.T) {
	t.Parallel()

	if got := (Money{Amount: 1999, Currency: USD}).String(); got != "19.99 USD" {
		t.Errorf("String() = %q, want %q", got, "19.99 USD")
	}
}

func TestNegRefusesMinInt64(t *testing.T) {
	t.Parallel()

	if _, err := (Money{Amount: math.MinInt64, Currency: USD}).Neg(); !errors.Is(err, ErrOverflow) {
		t.Errorf("Neg(MinInt64) error = %v, want ErrOverflow", err)
	}
	got, err := (Money{Amount: 1999, Currency: USD}).Neg()
	if err != nil {
		t.Fatalf("Neg: %v", err)
	}
	if got.Amount != -1999 {
		t.Errorf("Neg amount = %d, want -1999", got.Amount)
	}
}
