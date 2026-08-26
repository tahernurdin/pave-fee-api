// Package money provides an exact, currency-aware representation of monetary
// amounts.
//
// Amounts are stored as a signed integer count of the currency's *minor units*
// (cents for USD, tetri for GEL) rather than as a float. Binary floating point
// cannot represent most decimal fractions exactly, so a float total drifts as
// line items accumulate — unacceptable for something a customer is billed for.
// Integer minor units are exact, cheap to add, and trivially serialisable.
//
// See the README for the full trade-off discussion (int vs. bigint vs. float
// vs. string) that the challenge asks about.
package money

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Currency is an ISO 4217 alphabetic currency code. The fees API deliberately
// supports a closed set: an unknown code is a client error, not a silent
// pass-through, because we have no exchange rate for it.
type Currency string

const (
	USD Currency = "USD"
	GEL Currency = "GEL"
)

// exponent is the number of decimal places in the currency's minor unit, i.e.
// the ISO 4217 exponent. Both supported currencies happen to use 2, but keeping
// the table explicit means adding a 0-decimal currency (JPY) or a 3-decimal one
// (KWD) is a data change rather than a rewrite of the formatting code.
var exponent = map[Currency]int{
	USD: 2,
	GEL: 2,
}

var (
	// ErrUnknownCurrency is returned for a currency outside the supported set.
	ErrUnknownCurrency = errors.New("money: unsupported currency")
	// ErrCurrencyMismatch is returned when two amounts in different currencies
	// are combined. Converting between them needs an exchange rate and a rate
	// timestamp, neither of which this service has.
	ErrCurrencyMismatch = errors.New("money: currency mismatch")
	// ErrOverflow is returned when a sum would exceed the int64 range.
	ErrOverflow = errors.New("money: amount overflows int64")
)

// Valid reports whether c is a currency this service can bill in.
func (c Currency) Valid() bool {
	_, ok := exponent[c]
	return ok
}

// ParseCurrency normalises and validates a client-supplied currency code.
func ParseCurrency(s string) (Currency, error) {
	c := Currency(strings.ToUpper(strings.TrimSpace(s)))
	if !c.Valid() {
		return "", fmt.Errorf("%w: %q", ErrUnknownCurrency, s)
	}
	return c, nil
}

// Money is an exact amount in a single currency.
//
// Amount is a count of minor units and may be negative: a credit or an
// adjustment is a perfectly ordinary line item on a bill.
type Money struct {
	Amount   int64    `json:"amount"`
	Currency Currency `json:"currency"`
}

// New returns an amount of minor units in c, rejecting unsupported currencies.
func New(minorUnits int64, c Currency) (Money, error) {
	if !c.Valid() {
		return Money{}, fmt.Errorf("%w: %q", ErrUnknownCurrency, c)
	}
	return Money{Amount: minorUnits, Currency: c}, nil
}

// Zero returns the zero amount in c. It does not validate c, so that a caller
// holding an already-validated Currency can seed a running total without
// having to handle an error it knows cannot happen.
func Zero(c Currency) Money {
	return Money{Amount: 0, Currency: c}
}

// Add returns m+other, refusing to combine different currencies and refusing to
// wrap around on overflow.
func (m Money) Add(other Money) (Money, error) {
	if m.Currency != other.Currency {
		return Money{}, fmt.Errorf("%w: cannot add %s to %s", ErrCurrencyMismatch, other.Currency, m.Currency)
	}
	sum, err := addInt64(m.Amount, other.Amount)
	if err != nil {
		return Money{}, err
	}
	return Money{Amount: sum, Currency: m.Currency}, nil
}

// Sum totals amounts that must all be in currency c. An empty list totals to
// zero in c, which is the right answer for a bill with no line items.
func Sum(c Currency, amounts ...Money) (Money, error) {
	total := Zero(c)
	for i, a := range amounts {
		var err error
		if total, err = total.Add(a); err != nil {
			return Money{}, fmt.Errorf("summing amount %d: %w", i, err)
		}
	}
	return total, nil
}

// Neg returns -m.
func (m Money) Neg() (Money, error) {
	if m.Amount == math.MinInt64 {
		return Money{}, ErrOverflow
	}
	return Money{Amount: -m.Amount, Currency: m.Currency}, nil
}

// IsZero reports whether the amount is zero, regardless of currency.
func (m Money) IsZero() bool { return m.Amount == 0 }

// Decimal renders the amount in major units with the currency's full precision,
// e.g. 1999 USD minor units becomes "19.99". It always emits every decimal
// place so the string round-trips through ParseDecimal without ambiguity.
//
// This is a display and transport encoding only; all arithmetic happens on
// Amount. It exists so that clients in languages whose only number type is a
// float64 (JavaScript) have a lossless field to read.
func (m Money) Decimal() string {
	exp, ok := exponent[m.Currency]
	if !ok {
		// Unknown currency: no exponent to scale by, so report the raw units
		// rather than silently inventing a decimal point.
		return strconv.FormatInt(m.Amount, 10)
	}
	if exp == 0 {
		return strconv.FormatInt(m.Amount, 10)
	}
	if m.Amount < 0 {
		// Negate in uint64 space so math.MinInt64 does not overflow.
		return "-" + splitDecimal(uint64(-(m.Amount+1))+1, exp)
	}
	return splitDecimal(uint64(m.Amount), exp)
}

// String renders the amount for logs and error messages, e.g. "19.99 USD".
func (m Money) String() string {
	return m.Decimal() + " " + string(m.Currency)
}

// splitDecimal inserts a decimal point exp places from the right of u,
// left-padding with zeros when u has fewer than exp digits.
func splitDecimal(u uint64, exp int) string {
	digits := strconv.FormatUint(u, 10)
	if len(digits) <= exp {
		digits = strings.Repeat("0", exp-len(digits)+1) + digits
	}
	split := len(digits) - exp
	return digits[:split] + "." + digits[split:]
}

// addInt64 adds two int64 values, reporting overflow instead of wrapping.
func addInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, ErrOverflow
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, ErrOverflow
	}
	return a + b, nil
}
