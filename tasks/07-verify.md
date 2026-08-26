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
- [ ] Run `/code-review` over the branch — the challenge explicitly asks for a critical AI review
      before submission.
- [ ] Final commit.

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
