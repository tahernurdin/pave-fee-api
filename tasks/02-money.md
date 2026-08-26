# 02 — `billing/money`: an exact money type

**Status:** ✅ done

## Goal

Answer the challenge's "what is the correct type to store money?" question in code, and give the rest
of the app an amount type that cannot silently drift or silently mix currencies.

## Design

`Money{Amount int64, Currency Currency}` where `Amount` counts the currency's **minor units** (cents,
tetri). Binary floating point cannot represent most decimal fractions exactly, so a float total drifts
as line items accumulate — unacceptable for a figure a customer is charged. Integer minor units are
exact, cheap to add, and trivially serialisable.

- `Currency` is a closed set (`USD`, `GEL`). An unknown code is a client error, not a pass-through —
  we have no exchange rate for it.
- `exponent` is a per-currency table rather than a hard-coded `2`, so a 0-decimal (JPY) or 3-decimal
  (KWD) currency is a data change, not a rewrite.
- `Add` / `Sum` refuse cross-currency operands **and** detect int64 overflow instead of wrapping.
- `Amount` may be negative: a credit or adjustment is an ordinary line item.
- `Decimal()` renders major units losslessly (`1999` → `"19.99"`) for clients whose only number type
  is a float64.

## Files

- `billing/money/money.go`
- `billing/money/money_test.go`

## Acceptance

- [x] `go test ./billing/money/` green.
- [x] Tests cover: currency parsing and normalisation, cross-currency refusal in both directions,
      overflow at both int64 bounds, negative amounts as credits, `Sum` of nothing, and `Decimal()`
      at `MaxInt64`/`MinInt64` and sub-unit values.
