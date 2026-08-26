# 03 — `billing/workflow`: BillWorkflow, signals, timer, activity

**Status:** ✅ done

## Goal

The core of the challenge. A bill is one workflow; its state machine, signal handling and query
handler live here. Get this green *before* any API exists — the API is a thin shell over it.

## Hard constraint

This package imports `encore.app/billing/money`, the Temporal SDK, and the standard library —
**nothing from `encore.dev`**. No `rlog`, no API calls, no `time.Now()`, no `uuid.New()` inside the
workflow function. Determinism is the whole point, and this separation is also what makes the tests
runnable with no Temporal server and no Encore service init.

## Design

**Types** (`types.go`)

- `BillInput{BillID, CustomerID, Currency, PeriodStart, PeriodEnd}` — the workflow argument.
- `AddLineItemRequest{ID, Description, Amount}` — the `add-line-item` signal payload. `ID` is a
  required idempotency key; the **API** generates it when the client omits one, so the workflow never
  has to invent one non-deterministically.
- `CloseBillRequest{Reason}` — the `close-bill` signal payload.
- `LineItem{ID, Description, Amount, AddedAt}` — `AddedAt` comes from `workflow.Now(ctx)`.
- `BillState` — what the `get-bill` query returns: status, currency, period, items, running total.
- `Invoice{Bill BillState, Charge ChargeResult}` — the workflow's return value.
- Status constants `open` / `closing` / `closed`; close reasons `manual` / `period_end`.

**Workflow** (`workflow.go`)

1. Validate input, seed `BillState` with `money.Zero(currency)`.
2. `workflow.SetQueryHandler(GetBillQuery, ...)` returning a **copy** (including a copied slice) so
   the caller never aliases live workflow state.
3. Get both signal channels; start a `workflow.NewTimer` for `PeriodEnd - workflow.Now(ctx)`. If the
   period has already ended, close immediately with reason `period_end`.
4. Build one `workflow.Selector` outside the loop (selectors are reusable; a fired future does not
   re-fire) and `Select` until the status leaves `open`.
   - `add-line-item` → reject empty ID, **dedupe by ID** (signals are at-least-once), reject currency
     mismatch, ignore entirely once closing.
   - `close-bill` → transition to closing with the given reason.
   - timer → transition to closing with reason `period_end`.
5. Cancel the timer, then **drain** both signal channels with `ReceiveAsync`. Late add-signals are
   logged and rejected; draining also stops Temporal warning about unhandled signals on completion.
6. If the total is zero, skip the charge — do not call a payment processor for nothing.
   Otherwise run `ChargeBill` under a retry policy.
7. Return the `Invoice` **whether or not the charge succeeded**. Finalising an invoice and capturing
   payment are separate facts; a failed charge still leaves a correctly-totalled, sealed bill. The
   charge outcome is recorded on the invoice (`succeeded` / `skipped` / `failed` + reason).

**Activity** (`activity.go`)

`ChargeBill(ctx, ChargeRequest) (*ChargeReceipt, error)` — a mock payment collection. Its reference is
derived deterministically from the bill ID, which makes the mock **idempotent** — the right property
for an activity Temporal may run more than once.

## Tests (`workflow_test.go`, `testsuite.WorkflowTestSuite`)

- [x] Accrue three items → close → invoice total and item list are correct (reqs 3a, 3b).
- [x] Add-after-close is ignored (req 4, the in-workflow layer).
- [x] Duplicate item ID is deduped to one line item.
- [x] Currency-mismatched item is dropped (req 6).
- [x] Timer auto-close fires with reason `period_end`.
- [x] `get-bill` query returns the running total mid-flight.
- [x] Zero-total bill skips the charge activity.
- [x] Charge failure still yields a closed bill with the right total, marked `failed`.
- [x] `ChargeBill` is mocked and its arguments asserted.

- [x] `ChargeBill` tested directly too (`activity_test.go`): stable reference, idempotent across two
      executions, and non-retryable `InvalidChargeRequest` on a malformed request.

## Acceptance

- [x] `go test ./billing/workflow/` green **with no Temporal server running** — 12 tests, 0.09s.
- [x] `go vet ./billing/...` clean, `gofmt -l` empty.

## Notes

The "buffered items on an already-ended period" test was checked against its own log output to confirm
it is not passing vacuously: the workflow really does emit `rejected line item: bill was already
closing`, so `drainSignals` is exercised rather than merely unreached.
