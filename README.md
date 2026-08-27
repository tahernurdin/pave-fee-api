# Fees API — Encore + Temporal

A billing API where **a bill is a Temporal workflow**. Each customer gets one workflow per billing
period; fees accrue onto it as signals; at period end the bill is closed and the workflow completes
with the invoice as its return value.

Temporal is the store of state, not a queue in front of a database. A SQL table sits beside it
holding sealed invoices and serving listings — written only by the workflows themselves, because a
completed workflow's history is on a retention clock and an invoice is not.

---

## Contents

- [Why the bill is a workflow](#why-the-bill-is-a-workflow)
- [Architecture](#architecture)
  - [Two services](#two-services)
- [Quick start](#quick-start)
- [API](#api)
- [Walkthrough](#walkthrough)
- [What is the correct type to store money?](#what-is-the-correct-type-to-store-money)
- [API semantics](#api-semantics)
- [Design decisions](#design-decisions)
  - [Evolving the workflow](#evolving-the-workflow)
- [Testing](#testing)
- [Known limitations](#known-limitations)
- [Requirements checklist](#requirements-checklist)

---

## Why the bill is a workflow

The obvious design is a `bills` table, a `line_items` table, and a scheduled job that closes bills at
month end. That design has a consistency problem the moment anything else needs to know a bill
closed: you are writing to a database and publishing an event, and those two writes can disagree.

Modelling the bill as a workflow removes the problem rather than solving it:

- **The line items are the workflow's state.** An add is durably recorded by the Temporal server
  before it is acknowledged, and the workflow's in-memory state is reconstructed by replaying those
  records. There is no second copy to fall out of step.
- **The invoice is the workflow's return value.** Closing a bill signals it, and the caller reads the
  result. No polling, no eventually-consistent read, no "is the invoice ready yet".
- **"Reject items on a closed bill" is nearly free.** Closing completes the workflow, and an add
  aimed at a completed workflow fails at the server. A late item cannot be silently swallowed even
  if every layer of our own validation were removed. In the window between the seal and that
  completion the bill answers for itself, through the update's validator.
- **End of period is a durable timer**, not a cron job that has to find the bills that need closing.
  A bill knows when its own period ends and closes itself.
- **The history is the audit log.** Every item, every signal, every charge attempt is in the workflow
  history with its timestamp, viewable at http://localhost:8233.

Restarting the API mid-period changes nothing, because the state was never in the API.

### …and why there is a database anyway

One property of Temporal cuts against using it as the only store: **a completed workflow's history is
deleted when the namespace's retention period lapses** — a day on the dev server, at most 90 days on
Temporal Cloud. An invoice has to outlive that by years. Left alone, `GET /bills/:id` on a closed bill
would start answering 404 and requirement 5 would quietly decay.

So closed bills are written to Postgres. What keeps this from reintroducing the dual-write problem
above is *who* writes it: **the API layer never writes to the database — only workflow activities do.**
A write from inside a workflow is retried durably until it commits, so there is no second writer to
disagree with the first. The argument for having no database was really an argument against writing
one from two places, and that still holds.

The projection is written exactly twice per bill:

| When | What it records | If it fails |
|---|---|---|
| The bill opens | identity, period, `status = open` | logged and abandoned after 5 attempts — the bill still bills, and the write at close repairs the row |
| The bill seals, **before the workflow completes** | the total, the sealed invoice, `status = closed` | retried indefinitely — giving up would complete the workflow and start the retention clock on the only remaining copy |

Ordering is the whole point of the second row: the durable copy exists before the copy on a clock
goes away.

## Architecture

```
                  ┌──────────────────────────────────────────┐
   HTTP           │  Encore service: billing                 │
  ───────────────▶│                                          │
                  │  api.go        endpoints, HTTP ⇄ Temporal│
                  │  validate.go   all the rules (pure)      │
                  │  store.go      the database, migrations  │
                  │  health.go     is anything executing?    │
                  │  billing.go    client, graceful shutdown │
                  └───────┬──────────────────────────▲───────┘
                          │ update / signal / query  │ workflow result
                          │ / start                  │
                          ▼                          │
                  ┌──────────────────────────────────┴───────┐
                  │  Temporal server (dev: SQLite)           │
                  │                                          │
                  │   workflow id = bill::{customer}::{CCY}::{YYYY-MM}
                  │   ├── update  add-line-item  (accept/reject + result)
                  │   ├── signal  add-line-item  (legacy, still handled)
                  │   ├── signal  close-bill                 │
                  │   ├── query   get-bill                   │
                  │   └── timer   → period end               │
                  └───────┬──────────────────────────────────┘
                          │ workflow + activity tasks
                          ▼
                  ┌──────────────────────────────────────────┐
                  │  Encore service: billingworker           │
                  │    BillWorkflow   deterministic core     │
                  │    ChargeBill     mock payment capture   │
                  │    PersistBill    writes the projection  │
                  └───────┬──────────────────────────────────┘
                          │ the only writer
                          ▼
                  ┌──────────────────────────────────────────┐
                  │  Postgres: bills                         │
                  │    sealed invoices — outlive retention   │
                  │    the listing's query engine            │
                  │                                          │
                  │  billstore/ holds every statement — both │
                  │  services reach the table through it     │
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

Two services, because they are two workloads: one serves requests, the other executes bills. Details
of that split, and what it costs, are in [Two services](#two-services).

```
billing/              the request side
├── billing.go        //encore:service — Temporal client, graceful shutdown
├── api.go            the five endpoints
├── health.go         WorkerHealth — is anything polling the queue we publish to?
├── validate.go       every validation rule, as free functions; AddLineItemParams
│                     also gets a Validate(), so Encore rejects a malformed item
│                     before the handler spends a round trip on Temporal
├── store.go          the projection's database and migrations, the page-token
│                     codec, and the mapping from stored rows to wire types.
│                     Reads only — the writer is in the other service
├── migrations/       1_create_bills.up.sql
├── types.go          wire types
└── config.go/.cue    Temporal address per environment

billingworker/        the execution side
├── billingworker.go  //encore:service — the worker, its registrations, and
│                     Health, which names the queue it polls
├── store.go          PersistBill: the projection's only writer, reaching
│                     billing's database by name
└── config.go/.cue    the same Temporal address, resolved separately

billstore/            every statement against the bills table, in one package
                      because the table has a reader and a writer in different
                      services. Returns workflow types and rows, never wire
                      types, so the mapping cannot drift back in

workflow/             the deterministic core — imports nothing from Encore
├── workflow.go       BillWorkflow: state machine, signals, query, timer
├── activity.go       ChargeBill
└── types.go          what both services must agree on: signal and query names,
                      the task queue, the period format

money/                exact money type
temporalconn/         one way to dial Temporal, for the two services that do
```

`workflow` importing nothing from `encore.dev` is a deliberate boundary. Workflow code must be
deterministic and replayable, which rules out wall-clock reads, randomness, and calls into the Encore
runtime. Keeping the rule at a package boundary makes it checkable by inspection — and it is why the
workflow tests need neither a Temporal server nor an Encore runtime.

It sits at the top level rather than inside a service because both services need it, and because
Encore treats a package inside a service directory as internal to that service. The same is true of
`money` and `temporalconn`: a package with no endpoints in it is not a service, so shared code has
nowhere else to live.

`billstore` is top level for the same reason, and pays one price for it. Encore refuses to let a
package outside a service declare or name an infrastructure resource —
`E1814: Infrastructure resources can only be referenced within services` — so the database stays
declared in `billing`, with the migrations, and each service hands its own handle to `billstore.New`.
The schema lives with a service; the statements live with each other. It is the one part of this
layout that cannot be made tidy, and it is worth knowing before trying.

### Two services

`billing` serves HTTP. `billingworker` polls Temporal. They share a task queue, a namespace and a
database, and nothing else — they do not call each other.

They are separate because they are separate workloads. A worker inside the API process scales with
request traffic rather than with the number of bills in flight; it shares a blast radius with request
serving, so an OOM in either kills both; and it cannot be restarted without dropping requests, which
means a routine API deploy also halts every workflow in progress. It also makes pinned [worker
versioning](#evolving-the-workflow) absurdly expensive, since draining an old worker would mean
keeping an entire old API deployment alive for a month.

**Two Encore services is necessary but not sufficient for two processes.** Encore Cloud sets [process
allocation](https://encore.dev/docs/platform/deploy/environments#process-allocation) per environment
and can combine services into one process — frequently the right call at small scale, and exactly the
wrong one here. Splitting the code and leaving allocation combined buys nothing.

The split costs one thing, worth naming precisely. While the worker ran in the API process, the two
could not disagree about which queue they used: it was one variable. They are now two services with
two `config.cue` files, and Encore config is per-service, so nothing checks that they match. If they
drift — or if `billingworker` simply fails to start — nothing *looks* broken. `POST /bills` still
answers 201, the workflow is still created, and every bill sits at its first task indefinitely.

`GET /billing/worker-health` makes that loud. It asks Temporal how many workers are polling the queue
*this service publishes to* and fails with 503 when the answer is zero. Asking the server rather than
asking the worker is the point: a worker can be perfectly healthy on the wrong queue, and a liveness
check aimed at it would say so. `GET /billingworker/health` answers the other half — the queue and
namespace the worker actually polls — so the two replies side by side are the diagnosis rather than
just the alarm. Both are private endpoints: operational signals, not part of the fees API.

One thing the split does not change: the projection still has exactly one writer. `PersistBill` moved
to `billingworker` because that is where activities execute, and `billing` now only reads. The
database is declared in `billing`, which owns the schema and the migrations; the worker reaches it
with `sqldb.Named("billing")`.

Both then go through [`billstore`](billstore/billstore.go), so the single `INSERT` and the two
`SELECT`s cannot drift apart. Before it, the two halves of one table lived in two services, each
carrying its own copy of the status vocabulary and its own private knowledge of the column list, and
nothing checked that they still agreed. Because `billstore` cannot import `billing`, it also cannot
return a wire type — the row-to-JSON mapping is forced to stay in the service, where it belongs.

## Quick start

**Prerequisites:** Go 1.25.4+ (or any Go with `GOTOOLCHAIN=auto`, the default),
[Encore](https://encore.dev/docs/install), the Temporal CLI, and **Docker running** — Encore
provisions the Postgres cluster for the bills projection into it, and does the same for the isolated
database `encore test` uses.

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
| `POST` | `/bills/:id/items` | Accrue a line item | 200 |
| `POST` | `/bills/:id/close` | Close and return the invoice | 200 |
| `GET` | `/bills` | List bills | 200 |

Two private endpoints sit alongside these — `GET /billing/worker-health` and
`GET /billingworker/health`. They are operational signals rather than part of the fees API, and are
covered in [Two services](#two-services).

Errors use Encore's [`errs`](https://encore.dev/docs/go/primitives/api-errors) package:

| Situation | Code | HTTP |
|---|---|---|
| Bill already exists for that customer, currency and period | `already_exists` | 409 |
| Line item on a closed bill | `aborted` | 409 |
| Currency does not match the bill | `invalid_argument` | 400 |
| Malformed bill id, bad currency, bad page size or period range | `invalid_argument` | 400 |
| Unknown bill | `not_found` | 404 |
| Temporal unreachable | `unavailable` | 503 |
| The projection cannot be read | `internal` | 500 |

**A bill's id is its Temporal workflow id**: `bill::{customer_id}::{currency}::{YYYY-MM}`. That is
what makes "one bill per customer per currency per period" an invariant enforced by the Temporal
server rather than a uniqueness check we have to remember to perform.

Currency belongs in the id, not merely on the bill. A bill holds one currency, so a customer billed in
both USD and GEL over one month needs two bills — and two bills need two ids. The id is also the
projection's primary key, so the uniqueness Temporal enforces and the uniqueness Postgres enforces are
the same fact rather than two rules that could drift.

### `POST /bills`

```json
{ "customer_id": "cust_42", "currency": "USD" }
```

The period is not a parameter: a bill covers the UTC calendar month it is created in, which is what
lets the month be part of the bill id and what makes two of a customer's bills unable to overlap.

Shortening a bill so the period-end timer can be watched firing is a property of the **environment**,
not of the request — `MaxPeriodSeconds` in [`billing/config.cue`](billing/config.cue), 300 seconds
locally and 0 (uncapped) everywhere else. That keeps this contract identical in every environment:
there is no field that works in one and is refused in another. Closing a bill early in production is
what `POST /bills/:id/close` is for.

### `POST /bills/:id/items`

```json
{ "id": "optional-idempotency-key", "description": "API calls",
  "amount_minor_units": 1999, "currency": "USD" }
```

`id` is an idempotency key: delivery is at-least-once, the workflow dedupes on this key, and the fee
lands on the bill exactly once however many times it is sent. What it does not do is replay the
original response the way Stripe's idempotency keys do. The repeat is refused with
`409 already_exists`, naming the amount already on the bill, and a client retrying after a timeout
should read that as "already applied" rather than as a failure — the fee is on the bill either way.
Omit the key and the server generates one per call, which makes a retry a second item.

Negative `amount_minor_units` are allowed and represent a credit or adjustment.

## Walkthrough

Every response below is from a single real run, in this order, captured with `MaxPeriodSeconds` set
to `0` so that `period_end` shows the true month end rather than the local five-minute cap. Follow it
with the default local config and every figure is the same except that one.

```bash
API=http://localhost:4000
BILL='bill::cust_42::USD::2026-08'
```

**Open a bill** → `201`

```bash
curl -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"customer_id":"cust_42","currency":"USD"}'
```
```json
{"bill":{"id":"bill::cust_42::USD::2026-08","customer_id":"cust_42","currency":"USD",
  "status":"open","period_start":"2026-08-01T00:00:00Z","period_end":"2026-09-01T00:00:00Z",
  "line_items":[],"total":{"minor_units":0,"display":"0.00","currency":"USD"}}}
```

**Open it again** → `409`

```json
{"code":"already_exists","message":"a USD bill already exists for customer \"cust_42\" in period 2026-08"}
```

**Accrue fees** → `200` each, carrying the item as the bill now holds it

```bash
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"API calls","amount_minor_units":1999,"currency":"USD"}'
```
```json
{"bill_id":"bill::cust_42::USD::2026-08","item_id":"99507b22-8a8e-4e20-9bc5-c778c8b79f17",
  "item":{"id":"99507b22-8a8e-4e20-9bc5-c778c8b79f17","description":"API calls",
    "amount":{"minor_units":1999,"display":"19.99","currency":"USD"},
    "added_at":"2026-08-27T09:50:01.929922762Z"}}
```

`added_at` is the workflow's own clock, so the response is reporting the bill rather than echoing the
request. No `id` was sent, so the server generated one and an identical second call would be a second
item.

**Supply your own `id`, and a repeat is `409`** → the key is what makes a retry safe

```bash
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"id":"aug-overage","description":"Storage","amount_minor_units":250,"currency":"USD"}'
```
```json
{"bill_id":"bill::cust_42::USD::2026-08","item_id":"aug-overage",
  "item":{"id":"aug-overage","description":"Storage",
    "amount":{"minor_units":250,"display":"2.50","currency":"USD"},
    "added_at":"2026-08-27T09:50:08.808712404Z"}}
```

Run that exact command again:

```json
{"code":"already_exists",
 "message":"line item \"aug-overage\" is already on bill \"bill::cust_42::USD::2026-08\" for 2.50 USD"}
```

The bill is unchanged and the message names what it holds. A client retrying after a timeout should
read this as "already applied" — the item is on the bill exactly once either way.

```bash
curl -X POST "$API/bills/$BILL/items" -H 'Content-Type: application/json' \
  -d '{"description":"Loyalty credit","amount_minor_units":-99,"currency":"USD"}'
```
```json
{"bill_id":"bill::cust_42::USD::2026-08","item_id":"1914a3a2-00f8-44e6-b4fc-9ce9e373b4aa",
  "item":{"id":"1914a3a2-00f8-44e6-b4fc-9ce9e373b4aa","description":"Loyalty credit",
    "amount":{"minor_units":-99,"display":"-0.99","currency":"USD"},
    "added_at":"2026-08-27T09:50:23.373329Z"}}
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
{"bill":{"id":"bill::cust_42::USD::2026-08","customer_id":"cust_42","currency":"USD",
  "status":"open","period_start":"2026-08-01T00:00:00Z","period_end":"2026-09-01T00:00:00Z",
  "line_items":[ ... the three items above, in the order they were accrued ... ],
  "total":{"minor_units":2150,"display":"21.50","currency":"USD"}},
 "charge":null}
```

The GEL fee is absent: it was refused, not recorded. `charge` is `null` until the bill closes.

**Close** → `200`, with the total and every line item

```bash
curl -X POST "$API/bills/$BILL/close"
```
```json
{"invoice":{
  "bill":{"status":"closed","close_reason":"manual","closed_at":"2026-08-27T09:50:45.761744513Z",
    "line_items":[
      {"description":"API calls","amount":{"minor_units":1999,"display":"19.99","currency":"USD"}},
      {"description":"Storage","amount":{"minor_units":250,"display":"2.50","currency":"USD"}},
      {"description":"Loyalty credit","amount":{"minor_units":-99,"display":"-0.99","currency":"USD"}}],
    "total":{"minor_units":2150,"display":"21.50","currency":"USD"}},
  "charge":{"status":"succeeded","reference":"ch_bill_cust_42_USD_2026-08",
    "attempted_at":"2026-08-27T09:50:45.761744513Z"}}}
```

Closing again returns the same invoice — it is idempotent.

**Add another item** → `409`

```json
{"code":"aborted","message":"bill \"bill::cust_42::USD::2026-08\" is closed and can no longer accept line items"}
```

**List** → `200`

```bash
curl "$API/bills?status=closed&customer_id=cust_42"
```
```json
{"bills":[{"id":"bill::cust_42::USD::2026-08","customer_id":"cust_42","currency":"USD","period":"2026-08",
  "status":"closed","total":{"minor_units":2150,"display":"21.50","currency":"USD"},
  "started_at":"2026-08-27T17:49:54.30945+08:00","closed_at":"2026-08-27T17:50:45.761744+08:00"}],
 "next_page_token":null}
```

A listing is filtered by `status`, by `customer_id` and by period: `from` and `to` are inclusive
`YYYY-MM` bounds, so `?from=2026-01&to=2026-06` is the first half of that year and
`?from=2026-08&to=2026-08` is a single month. Either bound stands on its own. Bills come back newest
first, `page_size` at a time, and `next_page_token` continues the listing.

Every filter runs in SQL, so a page holds exactly `page_size` bills until the last one, and the token
is a keyset cursor rather than an offset — a bill opened mid-listing cannot shift a page boundary and
make a row appear twice or not at all.

`total` is present only on a **closed** bill, where it is the figure that was charged. An open bill's
items live in its workflow and the projection does not learn the running total until the bill seals,
so rather than report a stale zero the listing reports nothing; `GET /bills/:id` has the live figure.

**Watch a bill close itself.** Locally `MaxPeriodSeconds` is 300, so any bill closes five minutes
after it is opened. Open one and add nothing further:

```bash
curl -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"customer_id":"cust_demo","currency":"GEL"}'
```

Five minutes later the bill reports `"status":"closed"` with `"close_reason":"period_end"`, with no
further request from anyone. That is the durable timer. Lower `MaxPeriodSeconds` for a shorter wait, or set it
to 0 to exercise a full calendar month locally.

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

**`POST /bills/:id/items` returns `200`, and the item comes back with it.** Adding an item is a
Temporal **Update**: durably recorded like a signal, but the workflow's own validator accepts or
refuses it and the handler's return value comes back on the same call. So the response is written
after the item is on the bill, and it carries that item — including `added_at`, which is the
workflow's clock and not something the API could have invented.

This endpoint used to answer `202`, and that was the honest code at the time. An item was sent as a
signal, and a signal is acknowledged by the Temporal server before the workflow has looked at it, so
"accepted, durably, and will be applied" was the most that could be claimed. The transport changed
underneath the contract; the 202 did not become wrong so much as stop being necessary.

**Adding an item costs one round trip, and needs no read first.** The bill's currency is the third
segment of its own id, so `AddLineItem` parses it out of the path rather than asking the workflow for
it. The old shape spent a query discovering a fact the URL already carried, then a signal to do the
work, and the gap between the two was the race described under limitations. The update does the work
in one call, and there is no gap to race.

What that does *not* buy is independence from the worker fleet. A query and an update are both
dispatched to a worker and both go unanswered when none is polling — see
[Known limitations](#known-limitations). The endpoint needed a live worker before this change too,
for the query; what went away is a round trip and a race, not a reason to keep workers up.

**A repeated item id is `409 already_exists`, the same as a repeated bill.** The workflow dedupes on
the item id alone, and a key already on the bill is refused rather than quietly returning the item
accrued the first time — which is exactly what [`POST /bills`](#api) does for a bill that already
exists. One rule across the API: if the thing is already there, you are told, not handed a success
you have to inspect. The message names the amount already on the bill, since a caller retrying after
a timeout needs to know what it is looking at and Encore's error metadata does not reach the client.

That means **a client retrying after a timeout gets 409, and should read it as "already applied"**
rather than as failure. `POST /bills` has always imposed that, which is the point of matching it.

This is the one place where moving to Update changed behaviour rather than just plumbing. While an
add was a signal there was nobody to answer, so a repeat could only be a 200 and a log line; the
choice was between two ways of saying nothing. An update can refuse, so it does.

**`POST /bills/:id/close` is idempotent.** Closing an already-closed bill is the same request arriving
twice, not an error. It returns the invoice produced the first time.

**And it blocks on collection, deliberately.** The endpoint signals the workflow and then waits on its
result, which is what lets the invoice be returned inline with no polling and no eventually-consistent
read — the clearest payoff of modelling the bill as a workflow. The cost is that the request is held
for as long as collecting the money takes, and that cost is real: see
[Known limitations](#known-limitations) for the numbers and for why a caller who gives up loses
nothing.

**Encore specifics.** Typed Encore endpoints return 200 unless a response field carries the
`encore:"httpstatus"` tag, so the 201 on create is explicit. And Encore's `errs` code table has **no 422** —
`InvalidArgument`, `FailedPrecondition` and `OutOfRange` all map to 400 — so a currency mismatch is
`400 invalid_argument` rather than the 422 that would otherwise be idiomatic.

**Why a closed bill is `409 aborted` and not `403` or `400`.** The request is well-formed and the
caller is permitted; it conflicts with the resource's state. That is what 409 is for.

## Design decisions

**A bill covers one UTC calendar month, 1st to 1st.** The challenge says "month"; it does not say
*which* month convention, and the industry genuinely splits. Anniversary cycles dominate cards and
subscriptions — a credit card statement closes on the 17th because cycles are staggered across the
customer base, and Stripe bills subscriptions on an anniversary cycle unless you anchor them. Calendar
month UTC dominates *usage-metered* billing: AWS and GCP both bill that way. This is a fees API
accruing usage, so it follows the metered-billing convention, but the choice is a convention rather
than a law.

The cost of the choice is concrete. Supporting anniversary cycles means the period can no longer be
derived from the bill id, because two customers' Augusts would start on different days — and the id is
what makes uniqueness free (see below). You would key bills on a cycle number or an explicit period
and enforce non-overlap some other way: a per-customer workflow owning bill creation, or Postgres
`EXCLUDE USING gist (account_id WITH =, period WITH &&)`, which is the right tool but implies a
database this design deliberately does not have.

**The period is derived, never supplied.** `POST /bills` takes a customer and a currency; the period
is the calendar month the request arrives in. An earlier draft accepted `period_start` and
`period_end`, and both were mistakes worth naming, because they are the kind of mistake that looks
like flexibility.

`period_start` drove *nothing*. It set a field in the response and chose which month the id named, and
that was all: it did not gate line items — nothing does, an item is accepted whenever the bill is open
— and it changed neither the total nor the charge. What it did do was let two of a customer's bills
overlap. An August bill running to December and a September bill have different ids, so nothing
refused them, and both then covered September with no rule saying which a fee belonged to. Deriving
the period from the clock makes overlap unrepresentable rather than merely checked.

`period_end` lasted slightly longer, as a development-only field for shortening a bill enough to watch
the timer fire. That was still wrong, for a reason worth stating: **a testing concern had been put in
the domain contract.** It read like a billing field, sat beside `customer_id` and `currency`, appeared
in every generated client, and answered 400 in production — so the API's shape depended on where it
was deployed. Moving it to `MaxPeriodSeconds` in config puts it where it belongs, beside the Temporal
address, and leaves one request contract for every environment.

The cap can only pull a period's end *earlier*, never push it out. So the period is a subset of its
month whatever the configuration says, non-overlap survives any misconfiguration, and `ResolvePeriod`
has no failure mode left — it returns no error at all.

**One bill per customer per month is an interpretation, not a stated requirement.** The challenge's
numbered requirements say nothing about it; the paragraph beneath them does — *"For each of our
customers, each month we will start a bill."* That describes how Pave operates. Making it an
**enforced invariant**, where a second create is a 409, is this design's decision, and it is what buys
idempotent creates for free from the workflow id.

It also bills a *customer*, following the challenge's language. Real fees APIs usually bill an
account, subscription or cost centre, so a customer with two products cannot hold two bills here.
Nothing inspects the value, so renaming `customer_id` to an opaque `billing_account_id` would lift
that limitation without touching the design.

**Nothing in this service starts month N+1, and that is deliberate.** The durable timer closes a bill;
it does not open the next one. Creation is entirely caller-driven, so a fee that arrives on the 1st
before anyone has opened the new bill gets a 404 rather than landing somewhere.

That is a faithful reading of the brief rather than a gap in it. *"For each of our customers, each
month **we** will start a bill"* puts the actor outside this service, and requirement 2 asks to add a
line item to an *existing open* bill. But it is worth being explicit about, because "who opens the
next one" is the obvious question and there are three ways to answer it, each with a cost this design
declines to pay:

- **A Temporal Schedule per customer**, firing on the 1st. It needs a registry of customers, and this
  service has never been told who its customers are — only which bills to open. Adding one would make
  a fees API the owner of customer lifecycle, which belongs to whatever system already knows when a
  customer starts and stops being billable.
- **Continue-as-new, chaining each month into the next.** This one does not work here, for a
  structural reason rather than a preference: continue-as-new starts a new *run* of the **same
  workflow id** — `ContinueAsNewError` carries the workflow type, input, task queue and timeouts, and
  has no id field at all. The id encodes the month, so a chained bill would go on naming August
  forever. Making it work means taking the month out of the id, and the month in the id is precisely
  what makes non-overlap and one-bill-per-period free rather than checked.
- **Lazy creation on the first fee**, letting `POST /bills/:id/items` open a bill that does not exist
  yet. It is the smallest change and it means a fee can never arrive too early. It also hands the
  period back to the client, which is the mistake ["the period is derived, never
  supplied"](#design-decisions) exists to prevent: a fee posted to `bill::cust_42::USD::2019-01` would
  open a bill for January 2019. Guarding it — create only when the id names the current month — closes
  that hole, at the cost of the item endpoint doing two jobs and requirement 2's "existing open bill"
  no longer being true.

Caller-driven creation keeps one writer of bill identity and leaves billing cadence to whoever owns
customers. If fees genuinely did arrive before bills in production, the guarded third option is the
one to add.

**The period-end timer is an addition, not a requirement.** The challenge closes bills by *signal* —
*"before finally signalling that the end of the month has been reached"* — so the service never
strictly needs to know when a period ends. The durable timer is added under the challenge's invitation
to add requirements that make the API more complete, and it earns its place: a bill that closes itself
with no external scheduler is the clearest demonstration of why Temporal is the right tool here, and it
costs one `workflow.NewTimer` in a `Select`.

Its cost is the `MaxPeriodSeconds` knob above. A timer whose only observable firing is a month away is
a timer nobody will believe, so development environments cap the period. The rigorous proof is in the
unit tests, where Temporal's test environment skips time and a month-long timer fires instantly —
`TestBillWorkflow_TimerClosesBillAtPeriodEnd`. The knob is for the demo, not the evidence.

**[Update](https://docs.temporal.io/encyclopedia/workflow-message-passing#sending-updates) for
accrual, a signal for close.** These look like the same operation — a message to a running workflow —
and they take different primitives, which is worth saying why.

An accrual has an answer only the bill can give. Whether the currency matches, whether the key is
already taken, whether the bill is still open: every one of those is a fact about workflow state, and
a signal cannot carry the verdict back. That forced the old shape — query the bill, validate against
what came back, then signal — which duplicated the workflow's rules in the endpoint and left a gap
between the read and the write for the bill to close in. An update collapses the two: the workflow's
own validator decides, before anything reaches history, and the answer comes back on the same call.
The rules end up in one place, and the race has nowhere to happen.

Closing needs none of that, because its answer already arrives by another route. `CloseBill` signals
and then blocks on the workflow's *result*, and the result is the invoice — the thing the caller
actually wants, which no update handler could return any sooner, since it does not exist until the
charge has been attempted. A signal plus a result read is the natural shape for "end this and tell me
how it went". Modelling it as an update would mean a handler that blocks through a payment retry
budget to hand back what completion already provides.

The challenge also asks for signals specifically — *"before finally signalling that the end of the
month has been reached"* — and close is the signal it is describing. Accrual moving to Update is an
addition on top of that, not a substitution for it: the `add-line-item` signal is still registered
and still handled, so a bill can be driven entirely by signals from the Temporal CLI.

**Closing completes the workflow.** The alternative is to keep the workflow running forever in a
`closed` state so it can keep answering queries. Completing is better: it makes "reject items on a
closed bill" an invariant enforced by Temporal, it lets the invoice be the workflow's return value,
and closed workflows can still be queried by replay, so nothing is lost.

**A closed month is closed for good — a fee arriving after close waits for the next bill.** Close a
bill on the 15th and that customer-and-currency pair is done for the month: a late
`POST /bills/:id/items` is a 409 because the workflow has completed, and a second `POST /bills` is a
409 because the period is derived from the clock, so the new bill's id names the same month the
closed one does and `REJECT_DUPLICATE` refuses it. That is the invoice model taken seriously: an
issued invoice is immutable, and a charged period quietly reopening is precisely what the reuse
policy exists to prevent. A fee that genuinely lands in the gap belongs on the next period's bill,
which is where the next create will put it.

If production ever needed a same-month bill after an early close, the change is a sequence segment
in the id — `bill::cust_42::USD::2026-08::2`, a supplementary invoice for the same period. This
weakens the duplicate check, deliberately: `::2` is a new workflow id, so Temporal no longer
refuses a second bill for the month. The rule create has to enforce instead is: a new sequence may
open only when the previous one is closed. Latest sequence still running → 409, exactly as today;
closed → start the next. Races stay safe because Temporal still arbitrates the id: if two creates
try `::2` at once, only one starts, and the other now finds an open bill and answers 409. The
tempting alternative, flipping the reuse policy to
`ALLOW_DUPLICATE` so the same id can run again, quietly corrupts the projection: its primary key
*is* the workflow id, so the second bill's close would overwrite the first bill's sealed invoice —
an invoice that has already been charged — and reads by id would resolve to the newest run, leaving
the first invoice unreachable through the API. Making that safe means keying the projection by run
id, at which point the run id is just a worse spelling of the sequence number.

**One currency per bill**, the Stripe-invoice model. A bill is created as USD or GEL and rejects items
in the other. The alternative — a bill holding a per-currency balance, the Wise model — means "the
total" is a vector rather than a number, and the challenge asks to "indicate total amount being
charged", singular.

A customer needing both gets two bills, and that only works because **currency is part of the bill
id**. Keyed on customer and period alone, the second create would collide with the first and be
refused, so "one currency per bill" would quietly become "one currency per customer per month" — a
restriction nothing in the design calls for. The rule is a property of a bill, not of a customer.

**Invoice finalisation and payment capture are separate facts.** If `ChargeBill` exhausts its retries,
the workflow still completes with a correct, sealed invoice, marked `"charge":{"status":"failed"}`.
Failing the workflow would destroy a correctly totalled bill because a card was declined. Real billing
systems separate these for the same reason.

**A zero-total bill skips the charge** rather than asking a payment processor for nothing.

**`ChargeBill` is idempotent.** Its reference is derived from the bill id, not from a clock or a random
source, so the second execution that at-least-once semantics permit produces the same receipt instead
of a second charge. A real implementation would pass the bill id as the processor's idempotency key —
the same idea.

**The projection is a read model, not a second source of truth.** Its rows are derived from workflow
state and written only by `PersistBill`, an activity the workflow calls. Nothing else writes it — not
the endpoints, not a migration, not an operator script — which is what keeps "Temporal is the system
of record" true while still having a table to query. Two consequences worth naming: the row lags the
workflow by however long the activity takes, and a workflow terminated from outside never writes its
closing row, so it stays `open` in the projection. Both are properties every read model has, and both
are listed under limitations.

**`GET /bills/:id` reads the projection first.** A closed bill is served from Postgres with no
Temporal call at all — verified in a trace: one `SELECT`, 8.4 ms, no `DescribeWorkflowExecution`. That
is what makes a closed bill readable for as long as the business needs rather than for as long as
Temporal keeps the history.

An open bill *does* have a row — one is written the moment it opens — but that row holds only
identity, period and status. Its line items and running total are still accruing inside the workflow
and only reach the projection when the bill seals, which is why the lookup matches a closed row with
an invoice rather than any row at all: an open bill finds nothing, and falls through to the live query
handler, where its current figures actually are. It is also why a listing omits `total` for an open
bill instead of reporting the zero the row still carries.

**The task queue is environment-scoped** (`local-billing`, `staging-billing`, …). Environments sharing
a Temporal cluster must not poll each other's tasks, and locally it stops a worker started by
`encore test` from stealing work from `encore run`.

Since the [split](#two-services) it is also the contract between the two services, so it is derived by
`workflow.TaskQueue` and both of them call it. Deriving beats configuring here: the queue name is the
one string whose disagreement is invisible, and a function neither service can override cannot
disagree. The Temporal address and namespace get no such protection — they are per-service config, and
`GET /billing/worker-health` exists because of it.

**Continue-as-new is the answer at scale, and is out of scope here.**

Temporal never stores the workflow's variables. `LineItems` and `Total` live only in worker memory;
what the server keeps is the **list of events**, and state is rebuilt by replaying them from event 1.
That is exactly what makes a bill durable — any worker can pick one up and reconstruct it — but it
means a bill's history is append-only and only ever grows.

Each line item costs four events. From
[`testdata/manual_close.json`](workflow/testdata/manual_close.json), events 13–16 are one
`POST /bills/:id/items`:

```
13  WORKFLOW_EXECUTION_UPDATE_ACCEPTED   the item arrives and passes the validator
14  WORKFLOW_TASK_SCHEDULED              a worker is told there is work
15  WORKFLOW_TASK_STARTED                one picks it up
16  WORKFLOW_EXECUTION_UPDATE_COMPLETED  applyLineItem has run, and its result
                                         goes back to the caller
```

An add that the validator *rejects* writes nothing at all — a rejection is not recorded — so a client
hammering a closed bill cannot grow its history.

Items arriving in a burst share a workflow task, so the amortised cost falls toward one event each,
but four is the worst case and the honest one to plan against. Temporal suggests continuing as new
around 10k events and hard-limits near 50k:

| | Events | Line items, at four each |
|---|---|---|
| Suggested | 10,000 | ~2,500 |
| Hard limit | 50,000 | ~12,500 |

A monthly bill with a few thousand fees sits comfortably inside that. A workflow accruing a fee per
API call does not, and the hard limit is not a slowdown — Temporal **terminates** the execution. That
is worse here than it sounds: a terminated workflow never runs its closing `PersistBill`, so the bill
would be stranded `open` in the projection with every line item gone.

The fix is to periodically `ContinueAsNew`: the workflow ends its current *run* and immediately starts
a fresh run of itself — same workflow id, so `bill::cust_42::USD::2026-08` is still the same bill, but
a new run id and an empty history. One run of 40,000 events becomes a chain of runs of a few thousand.

The catch is what gets carried forward, because that input becomes event 1 of the new history: pass
all 12,000 items along and you have re-inflated it immediately. So you carry the running total — one
integer — and a compacted list, recent items or per-day rollups, which means **the detail you drop has
to live somewhere else**.

That somewhere now exists. The projection is the right home for it: flush accrued items to Postgres,
then continue as new carrying only the total. Before there was a database there was nowhere to put
them, and compaction would have meant genuinely losing line items. It would still need `PersistBill`
writing per batch rather than only at open and close. A new run also starts on current workflow code
with no history to replay, which makes continue-as-new a natural version boundary — see below.

None of this is built, because a monthly bill is two orders of magnitude from the limit, and
segmenting history you will never fill is speculative complexity. The limit is recorded because it is
the first thing that breaks if this service is ever pointed at per-request billing.

### Evolving the workflow

A bill runs for up to a calendar month, which guarantees deploys land while executions are in flight.
Temporal replays a running workflow's recorded history against whatever code is deployed *now*, so
this is not a rare hazard to be handled eventually — it is the normal case for any change to this
file.

**What breaks replay is the sequence of commands**, not the code around it. Scheduling an activity,
starting or cancelling a timer, starting a child workflow, a side effect, or a selector change that
reorders any of those — each must line up with what history recorded. Everything else is free:
logging, error messages, comments, renames, validation that runs before the first command, and struct
fields that do not change which commands are issued.

**Position matters as much as the change.** A new command added where in-flight workflows have
*already executed past* conflicts with their recorded history and wedges them. The same command added
somewhere they have not yet reached simply appends new history and is safe. The projection commit is
the worked example, and it is why only one of its two writes was ever a risk:

| Write | Position | Needs a patch? |
|---|---|---|
| Opening projection write | Near the top — every open bill is already past it | **Yes.** Replay would find an activity their history has no record of |
| Closing projection write | At close, which no open bill has reached | No. It appends new history when the bill eventually closes |

**The mechanism is `workflow.GetVersion`.** The guarded shape for a command that has to be added at a
point workflows have passed:

```go
v := workflow.GetVersion(ctx, "add-open-projection", workflow.DefaultVersion, 1)
if v != workflow.DefaultVersion {
    // Only bills started after this change run the new command; older bills
    // skip it and keep replaying cleanly.
    persist(ctx, openProjectionOptions, state, nil)
}
```

**The patch ships with the change, never after it.** Adding a guard once the unguarded code has
already run breaks the very workflows it is meant to protect: their history contains the command, but
no version marker, so the guard sends them down the branch that skips it. If a change has already
been deployed unguarded, the recovery is to leave it and let those bills drain — not to patch
retroactively.

**Removing a patch.** Once every bill that predates the change has closed — a month, plus slack for
anything reopened — collapse the branch back to the unguarded call and delete the fixture that pinned
the old shape. Version branches are meant to be temporary; a workflow that accumulates them
permanently is a workflow nobody can read.

**There are no version branches in this codebase today,** and that is deliberate rather than an
oversight. The projection change was never deployed, so no bill anywhere has a history that predates
it. A `GetVersion` guard for a change no running workflow has ever seen would add a permanent branch
protecting nothing, and — per the ordering rule above — could only ever be wrong. What the repo has
instead is the enforcement: the replay tests below fail the moment a change alters the command
sequence, which is the point at which this section stops being theory.

**The alternative is worker deployment versioning.** `worker.Options.DeploymentOptions` together with
`VersioningBehavior: Pinned` lets in-flight bills finish on the exact build they started on, so no
branches ever accumulate in the code. For month-long workflows that is arguably the better model, and
it is the direction Temporal has been moving. The cost here is deployment shape rather than code: an
old worker has to stay alive until its bills drain, which means running two `billingworker`
deployments for a month. That is the cost the [service split](#two-services) brought down to something
payable — while the worker lived in the API process it would have meant pinning a month-old copy of
the API alongside it. Patching still keeps one deployment and pays in code instead, which remains the
cheaper trade at this size, but the choice is now a real one rather than a foregone conclusion.

## Testing

```bash
encore test ./...
```

`encore test` rather than `go test` for the `billing` and `billingworker` packages: `encore.Meta()`
runs at package init and panics outside the Encore runtime. `money` and `workflow` import nothing from
Encore and run under plain `go test` too.

- **`money`** — cross-currency refusal in both directions, `int64` overflow at both bounds,
  negative amounts as credits, and decimal rendering at `MaxInt64`/`MinInt64`.
- **`workflow`** — the state machine under Temporal's in-memory test environment. No server,
  no Encore, and a mock clock, so a month-long durable timer fires instantly. Covers: accrue and
  close with the right total and items; dedupe on a repeated item id over both transports — dropped
  with a log on the signal, refused with the accrued amount named on the update; the update refusing
  a closed bill, a currency mismatch and a missing id, each with the error type the API maps to a
  status; currency mismatch dropped on the signal path; the timer closing the bill with
  `period_end`; the live query
  mid-flight; zero total skipping the charge; and a failed charge still producing a closed bill.
  The projection is covered here too — that both writes happen and carry the right contents, that a
  failed opening write does not harm the bill, and that a failed invoice write refuses to let the
  workflow complete. The activity is stubbed by name, which is what lets a package that cannot import
  Encore test the behaviour of a database write.
- **`workflow/replay_test.go`** — determinism regression tests. Three real histories, captured
  from bills run end to end against a Temporal server and committed under
  [`workflow/testdata/`](workflow/testdata/), are replayed against the current code.
  They cover the three distinct command sequences a bill can produce: a manual close with a charge, a
  close from the durable timer (`TIMER_FIRED` rather than `TIMER_CANCELED`), and a zero-total bill that
  skips the charge activity entirely. Replay executes no activities and needs no server, so these run
  under plain `go test` like the rest of the package.

  All three are signal-driven, captured before line items moved to Update, and they are kept that
  way deliberately: they are the evidence that a bill opened under the old code still replays under
  the new. Registering an update handler issues no commands, which is why adding one leaves these
  passing — and why that had to be verified rather than assumed.

  Verified to actually catch a break, rather than passing vacuously: inserting one extra activity call
  near the top of `BillWorkflow` fails all three fixtures. To capture a new one:

  ```bash
  temporal workflow show --workflow-id 'bill::cust_42::USD::2026-08' --output json \
    > workflow/testdata/<name>.json
  ```

  Capture against a warm app — a cold start records `WORKFLOW_TASK_TIMED_OUT` events that make a noisy
  fixture. When a change legitimately alters the command sequence, add a fixture for the new shape
  rather than re-capturing the old ones; see [Evolving the workflow](#evolving-the-workflow).
- **`billing/validate_test.go`** — every validation rule and the error code it produces, called
  directly as free functions.
- **`billing/api_test.go`** — the endpoints themselves, over a fake Temporal client. The service
  depends on an eight-method `temporalClient` interface rather than on `client.Client`, so a test can
  construct a `Service` by hand and drive the branches a real server will not produce on demand: an
  add landing on a workflow that completed a millisecond earlier (409, not 404), each refusal the
  update's validator can return mapped to its status, the `NotFound`/`Describe` dance that makes
  closing idempotent, a bill whose workflow was terminated by an operator, and the full
  Temporal-error-to-HTTP-code table. Encore does not intercept a method call on a hand-built struct,
  so `initService` never runs and nothing is dialled.

  One test asserts an absence: the fake fails any call a test has not wired, so leaving
  `queryWorkflow` unset is what pins "adding an item does not read the bill first". A reintroduced
  read-before-write fails by name rather than as a latency regression nobody measures.

  Also verified to bite: removing the branch that turns an add's `NotFound` into a 409 fails exactly
  one test, with `error code = not_found, want aborted`.
- **`billing/health_test.go`** — the same fake, for the case the [split](#two-services) created:
  Temporal answering perfectly well and reporting nobody polling. That is the one state no other test
  can distinguish from a healthy system, and the fake is the only way to produce it on demand. Also
  covers a poller count reaching the response, and an unreachable frontend staying distinguishable
  from an idle queue — both are 503, and sending whoever is on call to the wrong service is the whole
  cost of confusing them.

## Known limitations

- **Adds need a worker, where they used not to.** This is the trade the Update migration made, and it
  is worth stating plainly. A signal is durable at the Temporal server whether or not anything is
  polling the task queue; an update is dispatched to a worker, so with every `billingworker` down an
  add fails rather than being buffered into history. In exchange the caller learns the outcome — the
  old shape had to query first anyway, which needed a worker too, so nothing was actually given up.
  Adds are still safe to retry, and `GET /billing/worker-health` is the check that says whether one
  is listening.
- **Closing early makes the rest of the month unbillable for that customer and currency.** Adds are
  409 because the workflow has completed, and a fresh create is 409 because the derived period names
  the same month. Deliberate rather than accidental — see [Design decisions](#design-decisions) on a
  closed month being closed for good — but a caller closing mid-month should know the next fee waits
  for next month's bill.
- **A listing lags a brand-new bill.** The row is written by an activity, so a bill created
  milliseconds ago may not be in the next listing. `GET /bills/:id` is immediate either way, because
  an open bill is read from the workflow itself.
- **An open bill has no total in a listing, and no line items ever.** The projection is written twice
  per bill, so it learns the total when the bill seals; `total` is omitted while a bill is open rather
  than reported as a stale zero. Fetch a bill by id for a running total or for line items.
- **A workflow terminated from outside stays `open` in the projection.** The closing row is written by
  the workflow, so a bill killed with `temporal workflow terminate` never writes one. `GET /bills/:id`
  still reports the truth, because it falls through to Temporal for anything not closed.
- **`ChargeBill` is a mock.** It logs and returns a reference derived from the bill id. One consequence
  for the replay fixtures: a *failed* charge cannot be captured from a real run, because the mock only
  fails on inputs the API cannot produce. That path is covered by
  `TestBillWorkflow_FailedChargeStillYieldsAClosedBill` under the test environment instead, and the
  third fixture covers the skipped-charge sequence.
- **Changing `BillWorkflow` needs a versioning plan, and the replay tests only tell you when.** They
  fail on a command-sequence change; deciding whether it needs a `workflow.GetVersion` guard, and
  removing that guard once the old bills have drained, is a judgement call nothing here automates. See
  [Evolving the workflow](#evolving-the-workflow).
- **Nothing enforces that `billing` and `billingworker` are configured alike.** Encore config is
  per-service, so the Temporal address and namespace are duplicated in two `config.cue` files that
  must agree. When they don't, bills are created and never executed, and every endpoint keeps
  answering normally. `GET /billing/worker-health` reports it, but only if something asks — nothing
  here polls it. See [Two services](#two-services).
- **Nothing here guarantees the two services land in separate processes.** That is Encore Cloud's
  per-environment process allocation, set outside this repo. Combined allocation puts the worker back
  in the API process and quietly restores every problem the split was for.
- **Closing holds the request for as long as collection takes, and that can be minutes.** The charge
  activity allows five attempts with backoff on a 30-second timeout, so a payment processor that is
  timing out rather than refusing drags the close request to roughly **2m45s** — well past what most
  gateways will hold open — before the bill closes as `charge.status = "failed"`. A database outage
  stretches it further still: the invoice write retries indefinitely by design, because a visibly stuck
  bill beats a completed workflow whose invoice was never durably stored, so the request waits until
  Postgres is back.

  **Nothing is at risk while that happens**, which is why it is a limitation rather than a bug. The
  bill is sealed *before* collection begins, so the total is already final and cannot change while the
  caller waits; the workflow completes whether or not anyone is still listening; closing is idempotent;
  and `GET /bills/:id` reports `closing` until the invoice is final and then serves it from the
  projection. A caller that times out and retries, or simply reads the bill, loses nothing.

  The fix is not to bound the wait and answer 202 — that would hand callers back the polling loop this
  design exists to remove, and make the response shape conditional for the sake of the rare case.
  It is to stop finalisation waiting on collection at all: run collection as its own workflow, so
  closing returns the sealed invoice immediately and a charge that fails becomes separately
  retryable. That is the same change the failed-charge limitation below asks for, not a second one.
- **A failed charge is terminal, with no recovery path in the API.** Finalisation and capture are
  already separate *outcomes* here — a declined card leaves a correct, sealed invoice rather than
  destroying it, which is the point made under Design decisions. What they are not is separate
  *lifecycles*: both live in one workflow, and closing completes it, so a bill whose charge failed can
  never be signalled again. There is no "retry collection" endpoint and no dunning. Making them
  separate lifecycles is the change described above, and it is what would let a failed charge be
  retried, escalated or written off later.
- **The projection is never reconciled.** Nothing sweeps for bills whose closing write is missing
  because a worker was down for longer than the workflow survived. A production deployment would run a
  periodic reconciliation over Temporal's visibility index against this table.
- **A fee that arrives before its bill exists is refused, not queued.** Nothing here opens month N+1 —
  the timer closes bills, it does not create them — so a fee posted on the 1st before the new bill has
  been opened gets a 404 and the caller must create the bill first. That follows the brief, where the
  caller starts each month's bill, and [Design decisions](#design-decisions) covers the three ways to
  automate it and why each is declined.
- **No authentication.** The endpoints are `public`. A real deployment would add an
  [auth handler](https://encore.dev/docs/go/develop/auth) and scope bills to the caller.

## Requirements checklist

| # | Requirement | Where |
|---|---|---|
| 1 | Create a new bill | `POST /bills` → starts `BillWorkflow` |
| 2 | Add a line item to an open bill | `POST /bills/:id/items` → `add-line-item` update |
| 3a | Closing indicates the total charged | `Invoice.bill.total`, maintained incrementally as items accrue |
| 3b | Closing indicates all line items charged | `Invoice.bill.line_items` |
| 4 | Reject line items once closed | Workflow completes on close, so the update fails → 409; and while it is closing, the update's validator refuses it → 409 |
| 5 | Query open and closed bills | `GET /bills/:id` (projection for closed, query handler for open), `GET /bills` (projection) |
| 6 | Handle GEL and USD | `money`, one currency per bill, enforced at the API and again in the workflow |
| — | Use Encore and a local Temporal | Encore service + Temporal CLI dev server |
| — | Use Temporal signals | `close-bill`; `add-line-item` is registered as both a signal and an update, and the endpoint uses the update so the bill can refuse an item |
| — | Readme | this file |
| — | Unit tests | `encore test ./...` |
