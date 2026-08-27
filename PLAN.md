# PAVE Coding Challenge — Fees API (Encore + Temporal)

> Working plan. Task-by-task breakdown lives in [`tasks/`](tasks/).

## Context

Build a fees API in Encore (encore.dev) where a **monthly bill is a single Temporal workflow** —
Temporal is the first-class store of state, not a cache in front of a database. Line items accrue
progressively via **signals**; at period end the bill is closed and the final invoice (total + all
line items) becomes available.

Deliverable is a GitHub repo with a README and unit tests, discussed on a call — so every design
choice must be defensible, and the README carries the reasoning (especially the money-type question
the challenge raises explicitly).

### Challenge requirements → where they are satisfied

| # | Requirement | Satisfied by |
|---|---|---|
| 1 | Create a new bill | `POST /bills` starts `BillWorkflow` |
| 2 | Add a line item to an open bill | `POST /bills/:id/items` → `add-line-item` signal |
| 3 | Close an active bill, showing total (3a) and all line items (3b) | `POST /bills/:id/close` → `close-bill` signal; workflow returns `Invoice` |
| 4 | Reject line item addition once closed | Workflow completes on close, so the signal fails → 409; plus an in-workflow guard for the close race |
| 5 | Query open and closed bills | `GET /bills/:id` (query handler / workflow result), `GET /bills` (Temporal visibility) |
| 6 | Handle GEL and USD | `money`, one currency per bill, enforced at API and in the workflow |

## Locked decisions

- **Go**, Encore Go + Temporal Go SDK — the stack the challenge's hint doc uses.
- **One currency per bill** (Stripe-invoice model). A bill is created as `GEL` or `USD`; a line item
  in another currency is rejected. One unambiguous total at close, no implicit FX. Currency is part of
  the bill id, so a customer billed in both currencies over one month holds two bills rather than
  being refused the second.
- **Temporal-only state.** Query handlers + the visibility API serve reads. No SQL read model, no
  dual writes, no consistency problem to solve.
- **Temporalite is archived** → use its official successor, the Temporal CLI dev server
  (`temporal server start-dev`; same SQLite-backed single binary, UI on :8233). README says so
  explicitly, since the challenge's hint links to the archived repo.
- **Build in place** at this repo, keeping git history. The hello-world scaffold is removed.
- **Explicit 201/202** via Encore's `encore:"httpstatus"` struct tag. The challenge asks "what are the
  correct semantics for the API?", so it is worth an extra response field.
- **`billing/money/`** as a service sub-package, not a top-level package.
  *Superseded:* splitting the worker into its own service left `money` and `workflow` needing two
  importers, and a package inside a service directory is internal to that service. Both are top-level
  packages now. See [Two services](README.md#two-services).

## Encore-specific constraints this plan is built around

These are the things that are wrong *as Encore code* if you write the obvious thing:

1. **Typed endpoints return 200 by default.** 201/202 require an `encore:"httpstatus"` tagged field on
   the response struct.
2. **There is no 422 in Encore.** `errs`' code table maps `InvalidArgument`, `FailedPrecondition` and
   `OutOfRange` all to **400**. 409 comes from `AlreadyExists` or `Aborted`. So: duplicate bill →
   `AlreadyExists` (409), add-to-closed → `Aborted` (409), currency mismatch → `InvalidArgument` (400).
3. **Workflows live outside the service package** (`workflow/`), per the official Encore→Temporal
   guide, which puts it in a sub-package. Keeps deterministic workflow code out of the
   Encore-instrumented service package — no `rlog`, no API calls, no `time.Now()` inside a workflow.
   It ended up top-level rather than under `billing/` once the worker became its own service: a
   sub-package is internal to the service it sits in, and two services need this one.
4. **Service struct init dials Temporal.** Any test that calls a `*Service` method triggers
   `initService`. So all validation lives in free functions in `validate.go`, tested directly, and the
   workflow tests live in a package with no Encore service at all.
5. **Task queue is environment-prefixed** (`encore.Meta().Environment.Name + "-billing"`), per the
   guide, so a stray `encore test` worker cannot steal tasks from `encore run`. Since the service
   split it is derived by `workflow.TaskQueue`, which both services call — the queue name is the one
   thing they cannot be allowed to configure apart.
6. **Temporal host comes from `config.Load` + `config.cue`**, so local uses `localhost:7233` and cloud
   environments point elsewhere without a code change.
7. **Custom search attributes are best-effort.** Registering `CustomerId` can fail against the dev
   server's SQLite visibility and is managed out-of-band on Temporal Cloud, so registration is logged
   and never fails `initService`.
8. **`go.mod` requires Go 1.25.4** — Temporal SDK v1.48.0's floor. Encore ships go1.26.6, so this is
   satisfied by the bundled toolchain; a reviewer on stock Go gets it auto-downloaded via
   `GOTOOLCHAIN=auto`.

## Layout

```
pave-fee-api/
├── encore.app                  # {"id": ""} — unlinked, clone-and-run, no Encore account needed
├── go.mod                      # module encore.app
├── PLAN.md / tasks/            # this plan and its task breakdown
├── README.md
├── billing/                    # the request side
│   ├── billing.go              # //encore:service — Temporal client, Shutdown
│   ├── api.go                  # 5 endpoints, thin: validate → start / signal / query
│   ├── health.go               # WorkerHealth — private, is anyone polling our queue?
│   ├── validate.go             # free functions — the unit-testable half of api.go
│   ├── validate_test.go
│   ├── store.go                # the projection's database, migrations, row→wire mapping
│   ├── migrations/
│   ├── types.go                # API request/response structs
│   └── config.go + config.cue  # TemporalServer host per environment
├── billingworker/              # the execution side, its own process
│   ├── billingworker.go        # //encore:service — the worker and its registrations
│   ├── store.go                # PersistBill — the projection's only writer
│   └── config.go + config.cue
├── billstore/                  # every statement against the bills table, shared
│   └── billstore.go            # the table has a reader and a writer in two services
├── money/                      # exact money type (int64 minor units + currency)
│   ├── money.go
│   └── money_test.go
├── temporalconn/               # one way to dial Temporal, for both services
└── workflow/                   # deterministic core — imports nothing from Encore
    ├── types.go                # BillInput, LineItem, BillState, Invoice, signal payloads
    ├── workflow.go             # BillWorkflow: state machine, signals, query, timer
    ├── activity.go             # ChargeBill (mock payment collection)
    └── workflow_test.go        # testsuite.WorkflowTestSuite — no server needed
```

Imports are `encore.app/money` and `encore.app/workflow` (module is `encore.app`).

## Domain model

- **Money** — `{amount int64 (minor units), currency "USD"|"GEL"}`. Exact, cheap to add, no binary
  rounding drift. `Add`/`Sum` refuse cross-currency and detect int64 overflow. A `Decimal()` string is
  provided for clients whose only number type is a float64.
- **LineItem** — `{id, description, amount, added_at}`. `id` is a client-suppliable **idempotency
  key**; the API generates one when absent, so the workflow can stay deterministic.
- **Lifecycle** — `open → closing → closed`. Closing runs the `ChargeBill` activity, then the workflow
  **completes** with the `Invoice` as its result.
- **Invoice** — the sealed bill plus the charge outcome. Finalising the invoice and capturing the
  payment are separate facts: a failed charge still yields a closed bill with a correct total.

## Workflow design

- **Workflow ID** `bill::{customer_id}::{currency}::{YYYY-MM}` — free idempotency, one bill per customer per currency per
  period. Reuse policy `REJECT_DUPLICATE` so a closed month cannot be silently reopened; a duplicate
  create returns 409.
- **Signals** (the challenge requires signals; README notes the Update API as the road not taken):
  - `add-line-item` — dedupe by item ID (signals are at-least-once), reject currency mismatches
    defensively, ignore once closing.
  - `close-bill{reason}` — transition to closing.
- **Durable timer** to `period_end` auto-closes with reason `period_end`: "the end of the month has
  been reached" can come from time itself, not only from an external signal.
- **Main loop** — a `workflow.Selector` over both signal channels and the timer, until closing. Then
  drain buffered add-signals (rejecting them, which also avoids unhandled-signal warnings), total up,
  run `ChargeBill` with a retry policy, return the `Invoice`.
- **Query** `get-bill` returns live state — status, currency, items, running total.
- **Req 4 in two layers** — once closed the workflow is *completed*, so `SignalWorkflow` fails and the
  API maps that to 409; the in-workflow guard covers the race while a close is in flight.

## API

| Endpoint | Semantics | Codes |
|---|---|---|
| `POST /bills` | Start the workflow | **201**; duplicate period → 409 `already_exists` |
| `GET /bills/:id` | Open → query handler; closed → workflow result | 200; unknown → 404 |
| `POST /bills/:id/items` | Validate against live state, then signal | **202**; closed → 409 `aborted`; wrong currency → 400 `invalid_argument` |
| `POST /bills/:id/close` | Signal, then block on the workflow result. Idempotent — closing a closed bill returns its invoice | 200 |
| `GET /bills?status=&customer_id=` | Temporal visibility `ListWorkflow` | 200 |

## Verification

1. `encore test ./...` — money, workflow and validation suites green. The workflow tests must pass
   with **no Temporal server running**; that proves no Encore coupling leaked into `workflow`.
2. `temporal server start-dev`, then `encore check` — compiles, boots, all services healthy.
3. End-to-end: create USD bill → 201; add 3 items → 202; add a GEL item → 400; `GET` shows the running
   total; close → 200 with total + all items; add again → 409; duplicate create → 409;
   `GET /bills?status=closed` lists it.
4. Temporal Web UI (:8233) shows the completed workflow with the signals in its history.
5. Restart resilience: kill and restart `encore run` mid-bill — state survives, it lives in Temporal.
6. `/code-review` over the branch before submission, as the challenge asks.
