# Fees API — Encore + Temporal

A billing API where **a bill is a Temporal workflow**. Each customer gets one workflow per billing
period; fees accrue onto it as signals; at period end the bill is closed and the workflow completes
with the invoice as its return value.

There is no database. Temporal is the store of state, not a queue in front of one.

---

## Contents

- [Why the bill is a workflow](#why-the-bill-is-a-workflow)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [API](#api)
- [Walkthrough](#walkthrough)
- [What is the correct type to store money?](#what-is-the-correct-type-to-store-money)
- [API semantics](#api-semantics)
- [Design decisions](#design-decisions)
- [Testing](#testing)
- [Known limitations](#known-limitations)
- [Requirements checklist](#requirements-checklist)

---

## Why the bill is a workflow

The obvious design is a `bills` table, a `line_items` table, and a scheduled job that closes bills at
month end. That design has a consistency problem the moment anything else needs to know a bill
closed: you are writing to a database and publishing an event, and those two writes can disagree.

Modelling the bill as a workflow removes the problem rather than solving it:

- **The line items are the workflow's state.** A signal is durably recorded by the Temporal server
  before it is acknowledged, and the workflow's in-memory state is reconstructed by replaying those
  signals. There is no second copy to fall out of step.
- **The invoice is the workflow's return value.** Closing a bill signals it, and the caller reads the
  result. No polling, no eventually-consistent read, no "is the invoice ready yet".
- **"Reject items on a closed bill" is nearly free.** Closing completes the workflow, and signalling a
  completed workflow fails at the server. A late item cannot be silently swallowed even if every
  layer of our own validation were removed.
- **End of period is a durable timer**, not a cron job that has to find the bills that need closing.
  A bill knows when its own period ends and closes itself.
- **The history is the audit log.** Every item, every signal, every charge attempt is in the workflow
  history with its timestamp, viewable at http://localhost:8233.

Restarting the API mid-period changes nothing, because the state was never in the API.

## Architecture

```
                  ┌──────────────────────────────────────────┐
   HTTP           │  Encore service: billing                 │
  ───────────────▶│                                          │
                  │  api.go        endpoints, HTTP ⇄ Temporal│
                  │  validate.go   all the rules (pure)      │
                  │  billing.go    client + worker lifecycle │
                  └───────┬──────────────────────────▲───────┘
                          │ signal / query / start   │ workflow result
                          ▼                          │
                  ┌──────────────────────────────────┴───────┐
                  │  Temporal server (dev: SQLite)           │
                  │                                          │
                  │   workflow id = bill::{customer}::{YYYY-MM}
                  │   ├── signal  add-line-item              │
                  │   ├── signal  close-bill                 │
                  │   ├── query   get-bill                   │
                  │   └── timer   → period end               │
                  └───────┬──────────────────────────────────┘
                          │ workflow + activity tasks
                          ▼
                  ┌──────────────────────────────────────────┐
                  │  Worker (in the Encore process)          │
                  │    BillWorkflow   deterministic core     │
                  │    ChargeBill     mock payment capture   │
                  └──────────────────────────────────────────┘
```

The bill's lifecycle:

```
   POST /bills
        │
        ▼
    ┌────────┐  add-line-item ⟲        close-bill ─────┐
    │  open  │────────────────────┐                    ▼
    └────────┘                    │              ┌───────────┐   ChargeBill   ┌──────────┐
        │                         └─────────────▶│  closing  │──────────────▶ │  closed  │
        │  period-end timer ──────────────────── ┘           │                │ (workflow│
        └──────────────────────────────────────▶ └───────────┘                │ complete)│
                                                                              └──────────┘
```

### Layout

```
billing/
├── billing.go        //encore:service — Temporal client, worker, graceful shutdown
├── api.go            the five endpoints
├── validate.go       every validation rule, as free functions; AddLineItemParams
│                     also gets a Validate(), so Encore rejects a malformed item
│                     before the handler queries Temporal
├── types.go          wire types
├── config.go/.cue    Temporal address per environment
├── money/            exact money type
└── workflow/         the deterministic core — imports nothing from Encore
    ├── workflow.go   BillWorkflow: state machine, signals, query, timer
    └── activity.go   ChargeBill
```

`billing/workflow` importing nothing from `encore.dev` is a deliberate boundary. Workflow code must be
deterministic and replayable, which rules out wall-clock reads, randomness, and calls into the Encore
runtime. Keeping the rule at a package boundary makes it checkable by inspection — and it is why the
workflow tests need neither a Temporal server nor an Encore runtime.

## Quick start

**Prerequisites:** Go 1.25.4+ (or any Go with `GOTOOLCHAIN=auto`, the default),
[Encore](https://encore.dev/docs/install), and the Temporal CLI.

> The challenge suggests [temporalite](https://github.com/temporalio/temporalite). That repository is
> **archived**; its successor is the dev server built into the Temporal CLI — the same idea, a single
> binary with an embedded SQLite database.

```bash
# Install the Temporal CLI (macOS: brew install temporal)
curl -sSf https://temporal.download/cli.sh | sh

# Terminal 1 — Temporal dev server, UI on :8233
temporal server start-dev

# Terminal 2 — the API, dev dashboard on :9400
encore run
```

The app is unlinked from the Encore Platform (`encore.app` has an empty `id`), so it clones and runs
without an Encore account.

```bash
encore test ./...   # all tests
```

## API

| Method | Path | Purpose | Success |
|---|---|---|---|
| `POST` | `/bills` | Open a bill | **201** |
| `GET` | `/bills/:id` | Read a bill, open or closed | 200 |
| `POST` | `/bills/:id/items` | Accrue a line item | **202** |
| `POST` | `/bills/:id/close` | Close and return the invoice | 200 |
| `GET` | `/bills` | List bills | 200 |

Errors use Encore's [`errs`](https://encore.dev/docs/go/primitives/api-errors) package:

| Situation | Code | HTTP |
|---|---|---|
| Bill already exists for that customer and period | `already_exists` | 409 |
| Line item on a closed bill | `aborted` | 409 |
| Currency does not match the bill | `invalid_argument` | 400 |
| Malformed bill id, bad currency, bad page size | `invalid_argument` | 400 |
| Unknown bill | `not_found` | 404 |
| Temporal unreachable | `unavailable` | 503 |

**A bill's id is its Temporal workflow id**: `bill::{customer_id}::{YYYY-MM}`. That is what makes
"one bill per customer per period" an invariant enforced by the Temporal server rather than a
uniqueness check we have to remember to perform.

### `POST /bills`

```json
{ "customer_id": "cust_42", "currency": "USD",
  "period_start": "2026-08-01T00:00:00Z", "period_end": "2026-09-01T00:00:00Z" }
```

`period_start` and `period_end` are optional and default to the current UTC calendar month. Supplying
only `period_end` keeps the default start — which is what makes the period-end timer demonstrable
without waiting a month.

### `POST /bills/:id/items`

```json
{ "id": "optional-idempotency-key", "description": "API calls",
  "amount_minor_units": 1999, "currency": "USD" }
```

`id` is an idempotency key. Signal delivery is at-least-once and the workflow dedupes on this key, so
a retried add cannot double-charge. Omit it and the server generates one per call — which makes a
retry a second item.

Negative `amount_minor_units` are allowed and represent a credit or adjustment.

## Walkthrough

Every response below is from a real run.

```bash
API=http://localhost:4000
BILL='bill::cust_42::2026-08'
```

**Open a bill** → `201`

```bash
curl -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"customer_id":"cust_42","currency":"USD"}'
```
```json
{"bill":{"id":"bill::cust_42::2026-08","customer_id":"cust_42","currency":"USD",
  "status":"open","period_start":"2026-08-01T00:00:00Z","period_end":"2026-09-01T00:00:00Z",
  "line_items":[],"total":{"minor_units":0,"display":"0.00","currency":"USD"}}}
```

**Open it again** → `409`

```json
{"code":"already_exists","message":"a bill already exists for customer \"cust_42\" in period 2026-08"}
```

**Accrue fees** → `202` each

```bash
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"API calls","amount_minor_units":1999,"currency":"USD"}'
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"Storage","amount_minor_units":250,"currency":"USD"}'
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"Loyalty credit","amount_minor_units":-99,"currency":"USD"}'
```
```json
{"bill_id":"bill::cust_42::2026-08","item_id":"1e0ae2b3-95c0-43c9-b590-ce9fa2202811"}
```

**A GEL fee on a USD bill** → `400`

```bash
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"Tbilisi surcharge","amount_minor_units":500,"currency":"GEL"}'
```
```json
{"code":"invalid_argument","message":"bill is denominated in USD; cannot add a GEL line item"}
```

**Read the running total** → `200`

```bash
curl "$API/bills/$BILL"
```
```json
{"bill":{"status":"open","line_items":[ ... 3 items ... ],
  "total":{"minor_units":2150,"display":"21.50","currency":"USD"}}}
```

**Close** → `200`, with the total and every line item

```bash
curl -X POST "$API/bills/$BILL/close"
```
```json
{"invoice":{
  "bill":{"status":"closed","close_reason":"manual",
    "line_items":[
      {"description":"API calls","amount":{"minor_units":1999,"display":"19.99","currency":"USD"}},
      {"description":"Storage","amount":{"minor_units":250,"display":"2.50","currency":"USD"}},
      {"description":"Loyalty credit","amount":{"minor_units":-99,"display":"-0.99","currency":"USD"}}],
    "total":{"minor_units":2150,"display":"21.50","currency":"USD"}},
  "charge":{"status":"succeeded","reference":"ch_bill_cust_42_2026-08",
    "attempted_at":"2026-08-26T02:27:00.890014235Z"}}}
```

Closing again returns the same invoice — it is idempotent.

**Add another item** → `409`

```json
{"code":"aborted","message":"bill \"bill::cust_42::2026-08\" is closed and can no longer accept line items"}
```

**List** → `200`

```bash
curl "$API/bills?status=closed&customer_id=cust_42"
```
```json
{"bills":[{"id":"bill::cust_42::2026-08","customer_id":"cust_42","period":"2026-08",
  "status":"closed","started_at":"2026-08-26T02:26:36.390267Z","closed_at":"2026-08-26T02:27:00.919384Z"}]}
```

**Watch a bill close itself.** Give it a period that ends in a few seconds and add nothing further:

```bash
curl -X POST $API/bills -H 'Content-Type: application/json' \
  -d "{\"customer_id\":\"cust_demo\",\"currency\":\"GEL\",
       \"period_end\":\"$(date -u -d '+15 seconds' +%Y-%m-%dT%H:%M:%SZ)\"}"
```

Fifteen seconds later the bill reports `"status":"closed"` with `"close_reason":"period_end"`, with
no further request from anyone. That is the durable timer.

## What is the correct type to store money?

**This implementation uses `int64`, counting the currency's minor unit** — cents for USD, tetri for
GEL. `1999` is $19.99.

| Type | Verdict |
|---|---|
| **`float64`** | **Disqualified.** Binary floating point cannot represent most decimal fractions: `0.1 + 0.2 == 0.30000000000000004`. The error is tiny per operation and compounds over a month of accruals. A total a customer is charged must be exact, and "exact" is not a property float64 has. |
| **`int64` minor units** | **Chosen.** Exact, one CPU instruction to add, no allocation, and it maps onto every database and language. `int64` reaches ±92 quadrillion minor units — about ±$92 trillion — which is not a limit any billing period will meet. Its real cost is that the scale is implicit: `1999` means nothing without knowing the currency, which is why `Money` is a pair and never a bare integer. |
| **`big.Int` / decimal** | Overkill here, necessary later. The moment you need currency conversion, pro-rating, percentage fees or compound interest, division appears, and division needs a defined rounding mode and often more precision than a minor unit. This service only ever *adds* amounts already denominated in whole minor units, so arbitrary precision buys nothing for real cost in allocation and complexity. |
| **`string`** | Wrong for storage, useful for transport. You cannot add strings without parsing them, and every parse is a chance to accept `"1.9.9"`. But a decimal string is the only representation guaranteed to survive JSON intact — see below. |

**The JSON caveat, and why every amount is sent twice.** JSON has a single number type, and
JavaScript parses it as a `float64`. Integers above 2^53 lose precision silently. Bill totals stay
far below that, but "far below the limit today" is how precision bugs get shipped, so the API sends
both:

```json
{ "minor_units": 1999, "display": "19.99", "currency": "USD" }
```

`minor_units` is authoritative; `display` is exact at any magnitude. Clients that can hold an `int64`
read the first, browsers read the second. Input is `amount_minor_units` — an integer only, so a value
cannot be rounded on the way in.

**Currency is part of the type, not next to it.** `Money` is `{amount, currency}`, and `Add` returns
an error rather than a sum when the currencies differ. Adding USD to GEL is not an arithmetic
operation; it needs an exchange rate and a rate timestamp, and a fees API should not invent either.
`Add` also reports `int64` overflow instead of wrapping — a silently negative total is worse than an
error.

## API semantics

**`POST /bills/:id/items` returns `202 Accepted`, not `201 Created`.** Adding an item sends a Temporal
signal. The server durably records it before acknowledging, so the item *will* be applied — but it
may not be on the bill the instant the response is read. 202 is what "accepted, durably, and will be
applied" means. Claiming 201 would be a small lie, and `GET /bills/:id` is the way to observe the
item.

**`POST /bills/:id/close` is idempotent.** Closing an already-closed bill is the same request arriving
twice, not an error. It returns the invoice produced the first time.

**Encore specifics.** Typed Encore endpoints return 200 unless a response field carries the
`encore:"httpstatus"` tag, so 201 and 202 are explicit. And Encore's `errs` code table has **no 422** —
`InvalidArgument`, `FailedPrecondition` and `OutOfRange` all map to 400 — so a currency mismatch is
`400 invalid_argument` rather than the 422 that would otherwise be idiomatic.

**Why a closed bill is `409 aborted` and not `403` or `400`.** The request is well-formed and the
caller is permitted; it conflicts with the resource's state. That is what 409 is for.

## Design decisions

**Signals, not the Update API.** The challenge asks for signals, and they are the right primitive
here: an accrual is a fire-and-forget fact, and the API layer already validates against live state
before sending one. Temporal's newer [Update](https://docs.temporal.io/encyclopedia/workflow-message-passing#sending-updates)
API would let the workflow itself accept-or-reject synchronously, closing the small race described
under limitations and letting the endpoint honestly return 201. That is the road not taken.

**Closing completes the workflow.** The alternative is to keep the workflow running forever in a
`closed` state so it can keep answering queries. Completing is better: it makes "reject items on a
closed bill" an invariant enforced by Temporal, it lets the invoice be the workflow's return value,
and closed workflows can still be queried by replay, so nothing is lost.

**One currency per bill**, the Stripe-invoice model. A bill is created as USD or GEL and rejects items
in the other. The alternative — a bill holding a per-currency balance, the Wise model — means "the
total" is a vector rather than a number, and the challenge asks to "indicate total amount being
charged", singular. A customer needing both gets two bills.

**Invoice finalisation and payment capture are separate facts.** If `ChargeBill` exhausts its retries,
the workflow still completes with a correct, sealed invoice, marked `"charge":{"status":"failed"}`.
Failing the workflow would destroy a correctly totalled bill because a card was declined. Real billing
systems separate these for the same reason.

**A zero-total bill skips the charge** rather than asking a payment processor for nothing.

**`ChargeBill` is idempotent.** Its reference is derived from the bill id, not from a clock or a random
source, so the second execution that at-least-once semantics permit produces the same receipt instead
of a second charge. A real implementation would pass the bill id as the processor's idempotency key —
the same idea.

**The task queue is environment-scoped** (`local-billing`, `staging-billing`, …). Environments sharing
a Temporal cluster must not poll each other's tasks, and locally it stops a worker started by
`encore test` from stealing work from `encore run`.

**Search attribute registration is best-effort.** `CustomerId` lets the list endpoint filter at the
server. Registering it can fail on the dev server's SQLite visibility store, and on Temporal Cloud
attributes are provisioned out of band — neither says anything about whether the service can bill
anyone. A failure degrades the list endpoint to client-side filtering rather than refusing to start.

**Continue-as-new is the answer at scale, and is out of scope.** Workflow history is bounded — Temporal suggests
continuing as new around 10k events and hard-limits at roughly 50k. A monthly bill with a few thousand line items sits well inside
that. A workflow accruing per-API-call fees would not, and the fix is to periodically
`ContinueAsNew` with the running total and a compacted item list carried forward.

## Testing

```bash
encore test ./...
```

`encore test` rather than `go test` for the `billing` package: `encore.Meta()` runs at package init
and panics outside the Encore runtime. `billing/money` and `billing/workflow` import nothing from
Encore and run under plain `go test` too.

- **`billing/money`** — cross-currency refusal in both directions, `int64` overflow at both bounds,
  negative amounts as credits, and decimal rendering at `MaxInt64`/`MinInt64`.
- **`billing/workflow`** — the state machine under Temporal's in-memory test environment. No server,
  no Encore, and a mock clock, so a month-long durable timer fires instantly. Covers: accrue and
  close with the right total and items; dedupe on a repeated item id; currency mismatch dropped;
  items rejected on a sealed bill; the timer closing the bill with `period_end`; the live query
  mid-flight; zero total skipping the charge; and a failed charge still producing a closed bill.
- **`billing/validate_test.go`** — every validation rule and the error code it produces, called
  directly as free functions.

## Known limitations

- **A small race on item adds, and it is not fully closed.** The endpoint queries the bill for its
  currency and status, then signals. If the bill closes in between there are two cases. Once the
  workflow has *completed*, Temporal reports the signal as `NotFound` and the endpoint correctly
  answers 409. But in the narrow window where the bill is sealed and the charge is still running, the
  signal succeeds at the server and the caller gets a 202 for an item the workflow then rejects. The
  workflow drains and logs those rather than discarding them silently, so the rejection is visible in
  the history — but the HTTP response was optimistic. Closing this properly needs Temporal's Update
  API, where the workflow itself accepts or rejects in one atomic call.
- **`GET` after `POST /items` may not show the item yet.** That is what 202 is telling you.
- **The list endpoint has no totals.** It reads Temporal's visibility index, which knows a workflow's
  identity, timing and status but not its internal state. Fetch a bill by id for its line items.
- **`ChargeBill` is a mock.** It logs and returns a reference derived from the bill id.
- **The worker runs in the Encore process.** It polls only while the service is up. Workflows are
  unaffected — their state is on the Temporal server — but nothing progresses while the API is down.
- **Search attributes are not backfilled.** If `CustomerId` registration fails at startup, bills
  created in that window carry no attribute. A later boot that registers it successfully will filter
  server-side and silently omit those older bills. Backfilling attributes onto existing executions is
  out of scope here; in production the attribute would be provisioned with the namespace rather than
  at application startup.
- **`page_size` is approximate when filtering client-side.** With no search attribute the customer
  filter runs in the API, so the endpoint walks up to ten Temporal pages to fill a page rather than
  returning an empty one with a continuation token. A response can therefore hold slightly more than
  `page_size` bills.
- **No authentication.** The endpoints are `public`. A real deployment would add an
  [auth handler](https://encore.dev/docs/go/develop/auth) and scope bills to the caller.

## Requirements checklist

| # | Requirement | Where |
|---|---|---|
| 1 | Create a new bill | `POST /bills` → starts `BillWorkflow` |
| 2 | Add a line item to an open bill | `POST /bills/:id/items` → `add-line-item` signal |
| 3a | Closing indicates the total charged | `Invoice.bill.total`, maintained incrementally as items accrue |
| 3b | Closing indicates all line items charged | `Invoice.bill.line_items` |
| 4 | Reject line items once closed | Workflow completes on close, so the signal fails → 409; plus an in-workflow guard for the closing race |
| 5 | Query open and closed bills | `GET /bills/:id` (query handler / workflow result), `GET /bills` (visibility) |
| 6 | Handle GEL and USD | `billing/money`, one currency per bill, enforced at the API and again in the workflow |
| — | Use Encore and a local Temporal | Encore service + Temporal CLI dev server |
| — | Use Temporal signals | `add-line-item`, `close-bill` |
| — | Readme | this file |
| — | Unit tests | `encore test ./...` |
