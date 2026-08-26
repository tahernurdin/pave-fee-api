# 07 — End-to-end verification and code review

**Status:** ✅ done

## Steps

- [x] `encore test ./...` — money, workflow and validation suites green.
- [x] Confirm `go test ./billing/workflow/` passes with **no Temporal server running**. This is the
      real check that no Encore coupling leaked into the deterministic core.
- [x] `temporal server start-dev` in the background, then `encore check` — compiles, boots, healthy.
- [x] End-to-end, via `encore check 'curl ...'` or the `call_endpoint` MCP tool:
  - [x] create USD bill → **201**
  - [x] add 3 items → **202** each
  - [x] add a GEL item → **400 `invalid_argument`** (req 6)
  - [x] `GET /bills/:id` → running total correct (req 5)
  - [x] close → **200**, invoice carries total + all items (reqs 3a, 3b)
  - [x] add another item → **409 `aborted`** (req 4)
  - [x] create the same customer+period again → **409 `already_exists`**
  - [x] `GET /bills?status=closed` lists it (req 5)
- [x] Temporal Web UI at :8233 — completed workflow, signals visible in history.
- [x] Restart resilience: kill and restart `encore run` mid-bill; state survives.
- [x] Run `/code-review` over the branch — the challenge explicitly asks for a critical AI review
      before submission.
- [x] Final commit.

## Results

Everything above ran against the local dev server. Highlights worth keeping:

**Workflow history for a bill that survived a process restart** — the shape is the design:

```
  1  WORKFLOW_EXECUTION_STARTED
  5  TIMER_STARTED                 <- the durable period-end timer
  6  WORKFLOW_EXECUTION_SIGNALED   <- add-line-item
 10  WORKFLOW_EXECUTION_SIGNALED   <- add-line-item
 14  WORKFLOW_EXECUTION_SIGNALED   <- add-line-item (after the restart)
 18  WORKFLOW_EXECUTION_SIGNALED   <- close-bill
 22  TIMER_CANCELED                <- timer released on manual close
 23  ACTIVITY_TASK_SCHEDULED       <- ChargeBill
 25  ACTIVITY_TASK_COMPLETED
 29  WORKFLOW_EXECUTION_COMPLETED  <- the invoice is the result
```

**Restart resilience.** Created a bill, added two items (total 35.00), killed `encore run`, restarted
it. The bill came back open with both items and the correct total, accepted a third item, and closed
at 40.00 with all three. State lives in Temporal, so the process is disposable.

**Durable timer.** A bill created with `period_end` twelve seconds out closed itself at exactly that
moment with `close_reason: period_end`, with no further request from anyone.

**Deterministic core needs nothing.** With the Temporal dev server stopped and outside the Encore
runtime, `go test ./billing/workflow/ ./billing/money/` still passes. That is the package boundary
doing its job.

**Bugs found and fixed:** see [05-api.md](05-api.md) — a duplicate create silently returning 201, and
a Go layout string leaking into a client-facing error message.

## Code review

Ran `/code-review high` over the branch. It found eight issues, all edge cases rather than broken
happy paths. Seven were fixed; one is documented instead.

| Finding | Resolution |
|---|---|
| 202 returned for an item the workflow drops, when the add lands while the charge is running | Workflow drains and rejects on the signal channel again *after* `collect`, so the item is rejected and logged rather than discarded unread. The HTTP response is still optimistic in that window — now stated honestly in the README rather than claimed as handled. |
| `CreateBill` reports `status: open` + 201 for a period that has already elapsed, which the workflow closes and charges instantly | `ResolvePeriod` rejects a `period_end` in the past with 400. |
| `ListBills`' client-side customer filter ran after paging, so a page could come back empty with a continuation token | The endpoint now walks up to `maxListFetches` Temporal pages to fill a page. |
| Bills created while the search attribute was unregistered are invisible to later server-side filtering | **Documented**, not fixed. Backfilling attributes onto existing executions is out of scope; in production the attribute is provisioned with the namespace, not at app startup. |
| `CloseBill` mapped a terminated/failed workflow to 503 Unavailable — a retryable code for a permanently dead bill — disagreeing with `GetBill` | `temporalError` now recognises terminated/cancelled/timed-out/failed executions and returns `Internal`. |
| Client-supplied idempotency key was completely unbounded while `description` was capped | Bounded to 128 chars of `[A-Za-z0-9._:@/-]`; UUIDs, ULIDs and upstream references still pass. |
| `CreateBill` wrapped every non-already-started error as `Unavailable`, so a permanent failure invited infinite retries | Routed through the shared `temporalError` mapper. |
| `registerSearchAttributes` used `context.Background()` with no deadline inside `initService` | Bounded to 10s, so a wedged Temporal frontend degrades instead of hanging startup. |

Also: `go mod tidy` moved `github.com/google/uuid` out of `// indirect`.

Two things the review checked and correctly did **not** flag: `Money.Decimal`'s `MinInt64` negation
is right at both bounds, and the three workflow-id options really do produce the
`*serviceerror.WorkflowExecutionAlreadyStarted` the code matches on.

New tests cover every fix: an item arriving mid-charge, an already-elapsed period, a very short
period, unusable idempotency keys, and the key shapes that must keep working.

Regression sweep after the fixes — 12/12 as expected, including the two new rules.
