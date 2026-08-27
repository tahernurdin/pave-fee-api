# Fees API — Encore + Temporal

A billing API where **a bill is a Temporal workflow**. Each customer gets one workflow per billing
period; fees accrue onto it as updates; at period end the bill is closed and the workflow completes
with the invoice as its return value.

Temporal is the store of state, not a queue in front of a database. A SQL table sits beside it
holding sealed invoices and serving listings — written only by the workflows themselves, because a
completed workflow's history is on a retention clock and an invoice is not.

> **Design rationale lives in [DESIGN.md](DESIGN.md)** — why each primitive was chosen, what the
> alternatives cost, the full limitations list, and how to change a workflow that runs for a month.

---

## Contents

- [Why the bill is a workflow](#why-the-bill-is-a-workflow)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [API](#api)
- [Walkthrough](#walkthrough)
- [What is the correct type to store money?](#what-is-the-correct-type-to-store-money)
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
disagree with the first.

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
                  │  health.go     worker + retention checks │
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
billing/              the request side — endpoints, validation, projection reads
billingworker/        the execution side — the Temporal worker and PersistBill
billstore/            every statement against the bills table, in one package
workflow/             the deterministic core — imports nothing from Encore
money/                exact money type
temporalconn/         one way to dial Temporal, for the two services that do
```

`workflow` importing nothing from `encore.dev` is a deliberate boundary. Workflow code must be
deterministic and replayable, which rules out wall-clock reads, randomness, and calls into the Encore
runtime. Keeping the rule at a package boundary makes it checkable by inspection — and it is why the
workflow tests need neither a Temporal server nor an Encore runtime.

Two services because they are two workloads: one serves requests, the other executes bills. The split
costs one thing — the two now have to agree on a Temporal namespace and address, and nothing at
compile time checks that they do. (The task queue is derived by `workflow.TaskQueue`, so it cannot
drift.) `GET /billing/worker-health` is what makes a disagreement loud instead of silent. See
[DESIGN.md § Two services](DESIGN.md#two-services).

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

> **Restarting the Temporal dev server? Reset the projection with it.** The dev server holds its state
> in memory, so a restart forgets every bill; the Postgres projection lives in a Docker volume and does
> not. Re-run the walkthrough in the same calendar month and `POST /bills` answers `201` — Temporal has
> no record of the id — items accrue, and then `POST /bills/:id/close` never returns: the new run's
> seal meets the sealed invoice the previous session left under that id, the [write-once
> guard](billstore/billstore.go#L166-L196) refuses it, and the persist activity retries without limit
> by design. Meanwhile `GET /bills/:id` serves the *old* invoice. That is the production trade working
> as intended — a bill billed twice parks visibly rather than overwriting a charged invoice
> ([DESIGN.md § Known limitations](DESIGN.md#known-limitations)) — but locally it is just a wedged
> demo. So after `temporal server start-dev` restarts, run `encore db reset billing` — or use a fresh
> `customer_id` for each run.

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
`GET /billingworker/health`. They are operational signals rather than part of the fees API. Their
success bodies look nearly alike; the difference is in what a failure means. `/billingworker/health`
makes no Temporal call, so answering at all is the signal: the worker dialled and started.
`/billing/worker-health` asks Temporal who is polling the queue *the API publishes to*, and 503s when
that is nobody. A worker that is up but reaching the wrong namespace or cluster passes the first and
fails the second, which is the case neither endpoint catches alone.

Errors use Encore's [`errs`](https://encore.dev/docs/go/primitives/api-errors) package:

| Situation | Code | HTTP |
|---|---|---|
| Bill already exists for that customer, currency and period — open, or closed and not reopening | `already_exists` | 409 |
| Closing a bill, or adding to one, whose period has ended — read it with `GET /bills/:id` | `aborted` | 409 |
| Line item on a closed bill | `aborted` | 409 |
| Line item id already on the bill, sent by a route that bypasses the replay below | `already_exists` | 409 |
| Currency does not match the bill | `invalid_argument` | 400 |
| Line item with no idempotency key | `invalid_argument` | 400 |
| Malformed bill id, bad currency, bad page size or period range | `invalid_argument` | 400 |
| Unknown bill | `not_found` | 404 |
| Bill ended without an invoice — terminated, cancelled, timed out or failed. Not the same as closed: no charge was made, and the month can be created again | `internal` | 500 |
| Temporal unreachable | `unavailable` | 503 |
| The projection cannot be read, and Temporal cannot answer either | `internal` | 500 |

**A bill's id is its Temporal workflow id**: `bill::{customer_id}::{currency}::{YYYY-MM}`. That is
what makes "one bill per customer per currency per period" an invariant enforced by the Temporal
server rather than a uniqueness check we have to remember to perform. It is also the projection's
primary key, so the uniqueness Temporal enforces and the uniqueness Postgres enforces are the same
fact rather than two rules that could drift.

### `POST /bills`

```json
{ "customer_id": "cust_42", "currency": "USD" }
```

The period is not a parameter: a bill covers the UTC calendar month it is created in, which is what
lets the month be part of the bill id and what makes two of a customer's bills unable to overlap.
Shortening a bill so the period-end timer can be watched firing is a property of the **environment**,
not of the request — `MaxPeriodSeconds` in [`billing/config.cue`](billing/config.cue), 300 seconds
locally and 0 (uncapped) everywhere else.

### `POST /bills/:id/items`

```json
{ "id": "aug-overage", "description": "API calls",
  "amount_minor_units": 1999, "currency": "USD" }
```

`id` is a **required** idempotency key, and it behaves the way Stripe's does: the fee lands on the
bill exactly once however many times it is sent, and a repeat replays the original response — `200`
carrying the item as first accrued, `added_at` and amount included, in the same fields a first-time
add returns them in. The key is sent as the id of the Temporal Update that carries the item, so the
dedupe and the replay are both the server's rather than a table this service keeps. A client that
timed out can simply send the request again.

The workflow dedupes on the key as well, for adds the server cannot recognise as repeats: one
signalled in and then added again over an update, or resent by hand under a different update id.
Those are two requests claiming one key rather than one request arriving twice, and they get
`409 already_exists` naming the amount already on the bill.

It is required rather than defaulted because a key the server invents is a *different* key on every
attempt, and a client that timed out cannot tell a lost request from a lost response. Retrying is the
normal case, not the exceptional one, so an omitted key is `400 invalid_argument` rather than a
convenience that quietly bills the customer twice.

Negative `amount_minor_units` are allowed and represent a credit or adjustment. A bill whose credits
outweigh its fees closes with a negative total and `"charge":{"status":"skipped"}` — the processor is
never asked to move money the other way. See [Known limitations](#known-limitations).

Adding an item is a Temporal **Update**, not a signal: the workflow's own validator accepts or
refuses it and the handler's return value comes back on the same call, so the response is written
after the item is on the bill. See [DESIGN.md § API semantics](DESIGN.md#api-semantics).

Like a close, an add reaches only the **month in progress** — the bill's period is in its id, and an
id naming an earlier month is `409 aborted` decided from the id and the clock, before Temporal is
asked. That bill was closed by its period-end timer, so the add was never going to land; the bound is
what makes the refusal the same one however long ago the month ended, instead of a 409 that becomes a
404 once Temporal's retention lapses on a bill `GET /bills/:id` still serves.

## Walkthrough

Every response below is from a single real run, in this order, captured with `MaxPeriodSeconds` set
to `0` so that `period_end` shows the true month end rather than the local five-minute cap.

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

**Accrue a fee** → `200`, carrying the item as the bill now holds it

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

`added_at` is the workflow's own clock, so the response reports the bill rather than echoing the
request. Run that exact command again → `200`, the same response byte for byte, and the bill still
holds one item:

```json
{"bill_id":"bill::cust_42::USD::2026-08","item_id":"aug-overage",
  "item":{"id":"aug-overage","description":"Storage",
    "amount":{"minor_units":250,"display":"2.50","currency":"USD"},
    "added_at":"2026-08-27T09:50:08.808712404Z"}}
```

That `added_at` is the first accrual's, not this call's. The item id is sent as the id of the Temporal
Update carrying it, so the server recognised the repeat and answered it with the first update's
result rather than delivering it again.

**A GEL fee on a USD bill** → `400`

```json
{"code":"invalid_argument","message":"bill is denominated in USD; cannot add a GEL line item"}
```

**Read the running total** → `200`, with `charge: null` until the bill closes and the refused GEL fee
absent because it was never recorded:

```bash
curl "$API/bills/$BILL"     # → "status":"open", the items in accrual order,
                            #   "total":{"minor_units":2150,"display":"21.50","currency":"USD"}
```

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

Closing again returns the same invoice — it is idempotent while the period is still running. Once the
month has ended the bill is closed by the timer and a further close is a `409` pointing at
`GET /bills/:id`. **Adding another item** → `409`:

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
  "started_at":"2026-08-27T09:49:54.30945Z","closed_at":"2026-08-27T09:50:45.761744Z"}]}
```

Timestamps are UTC here as everywhere else — Postgres hands a `timestamptz` back in the session's
timezone, so the listing normalises rather than letting one endpoint answer in local time while the
rest answer in `Z`. `next_page_token` is absent on the last page rather than present and empty.

A listing filters by `status`, `customer_id` and period — `from` and `to` are inclusive `YYYY-MM`
bounds, either standing on its own. Every filter runs in SQL, so a page holds exactly `page_size`
bills until the last one, and the token is a keyset cursor rather than an offset: a bill opened
mid-listing cannot shift a page boundary and make a row appear twice or not at all.

`total` is present only on a **closed** bill — an open bill's running total lives in its workflow
until the bill seals, so rather than report a stale zero the listing reports nothing and
`GET /bills/:id` has the live figure.

**Watch a bill close itself.** Locally `MaxPeriodSeconds` is 300, so any bill closes five minutes
after it is opened. Open one, add nothing, and five minutes later it reports `"status":"closed"` with
`"close_reason":"period_end"` — with no further request from anyone. That is the durable timer.

## What is the correct type to store money?

**This implementation uses `int64`, counting the currency's minor unit** — cents for USD, tetri for
GEL. `1999` is $19.99.

| Type | Verdict |
|---|---|
| **`float64`** | **Disqualified.** Binary floating point cannot represent most decimal fractions: `0.1 + 0.2 == 0.30000000000000004`. The error is tiny per operation and compounds over a month of accruals. A total a customer is charged must be exact, and "exact" is not a property float64 has. |
| **`int64` minor units** | **Chosen.** Exact, one CPU instruction to add, no allocation, and it maps onto every database and language. `int64` reaches ±92 quadrillion minor units — about ±$92 trillion. Its real cost is that the scale is implicit: `1999` means nothing without knowing the currency, which is why `Money` is a pair and never a bare integer. |
| **`big.Int` / decimal** | Overkill here, necessary later. The moment you need currency conversion, pro-rating, percentage fees or compound interest, division appears, and division needs a defined rounding mode and often more precision than a minor unit. This service only ever *adds* amounts already denominated in whole minor units. |
| **`string`** | Wrong for storage, useful for transport. You cannot add strings without parsing them, and every parse is a chance to accept `"1.9.9"`. But a decimal string is the only representation guaranteed to survive JSON intact — see below. |

**The JSON caveat, and why every amount is sent twice.** JSON has a single number type, and
JavaScript parses it as a `float64`. Integers above 2^53 lose precision silently. Bill totals stay
far below that, but "far below the limit today" is how precision bugs get shipped, so the API sends
both:

```json
{ "minor_units": 1999, "display": "19.99", "currency": "USD" }
```

`minor_units` is authoritative; `display` is exact at any magnitude. Input is `amount_minor_units` —
an integer only, so a value cannot be rounded on the way in.

**Currency is part of the type, not next to it.** `Money` is `{amount, currency}`, and `Add` returns
an error rather than a sum when the currencies differ. Adding USD to GEL is not an arithmetic
operation; it needs an exchange rate and a rate timestamp, and a fees API should not invent either.
`Add` also reports `int64` overflow instead of wrapping — a silently negative total is worse than an
error.

## Testing

```bash
encore test ./...
```

`encore test` rather than `go test` for the `billing` and `billingworker` packages: `encore.Meta()`
runs at package init and panics outside the Encore runtime. `money` and `workflow` import nothing from
Encore and run under plain `go test` too.

- **`money`** — cross-currency refusal, `int64` overflow at both bounds, negative amounts as credits.
- **`workflow`** — the state machine under Temporal's in-memory test environment: no server, no
  Encore, and a mock clock, so a month-long durable timer fires instantly. Accrue-and-close totals,
  dedupe over both transports, every refusal the update validator can return — including the size and
  shape bounds, which the workflow enforces because the CLI path never meets the API — the timer
  close, the live query mid-flight, zero-total, credit-balance and failed charges, and both
  projection writes.
- **`workflow/replay_test.go`** — determinism regression tests. Three real histories captured from
  bills run end to end against a Temporal server, committed under
  [`workflow/testdata/`](workflow/testdata/) and replayed against current code. Verified to actually
  catch a break: inserting one extra activity call near the top of `BillWorkflow` fails all three.
- **`billing`** — every validation rule and the code it produces, plus the endpoints over a fake
  Temporal client. The fake drives branches a real server will not produce on demand: an add landing
  on a workflow that completed a millisecond earlier (409, not 404), a bill that completes between
  being described as running and being signalled, Temporal reporting nobody polling the queue, and the full
  error-to-HTTP-code table. The write paths are pinned as *not* reading the projection: a sealed row
  is seeded under the id being created or closed, and the endpoint has to reach Temporal anyway. A
  month whose run died unsealed starting again under the same id is pinned too, along with the period
  bound that refuses a close — or an add — aimed at a month already over, with no method wired on the
  fake, so the refusal is proved to have cost no I/O. The startup retention check is pinned to
  tell three cases apart: a namespace that retains for a day, one that retains for ninety, and one
  that reports no retention at all — the last is unread, not short, and must not be reported as zero.
- **`billstore`** — against real Postgres, one `et.NewTestDatabase()` per test: the `ON CONFLICT`
  guard that stops a late opening write from reverting a closed bill, the write-once guard that
  refuses a second invoice under an id that already has one while still letting an at-least-once
  retry of the same seal land, the columns a replacement run is allowed to take over, and the keyset
  comparison that decides where a page resumes. All verified by mutation — the plausible rewrites
  each fail these tests by name.

[DESIGN.md § Testing](DESIGN.md#testing) covers what each of those pins, how to capture new replay
fixtures, and what breaks replay.

## Known limitations

The sharpest ones; the full list with reasoning is in
[DESIGN.md § Known limitations](DESIGN.md#known-limitations).

- **Adds need a live worker.** An update is dispatched to a worker, so with every `billingworker`
  down an add fails rather than being buffered into history. `GET /billing/worker-health` says
  whether one is listening.
- **Closing early makes the rest of the month unbillable** for that customer and currency. Deliberate
  — a charged period should not quietly reopen — but a caller closing mid-month should know the next
  fee waits for next month's bill.
- **Closing holds the request for as long as collection takes**, up to roughly 2m45s against a
  timing-out payment processor. Nothing is at risk while it happens: the bill is sealed before
  collection begins, and a caller who times out and retries loses nothing.
- **A failed charge is terminal**, with no retry-collection endpoint and no dunning.
- **A bill that ends in credit is not refunded.** The charge is skipped rather than sent as a negative
  amount, and the credit sits on the sealed invoice for someone to settle outside this service.
- **A listing lags a brand-new bill**, and an open bill has no total in a listing and no line items
  ever. `GET /bills/:id` is immediate and complete either way.
- **Only `GET /bills` needs the projection.** The write paths read Temporal and nothing else, and
  `GET /bills/:id` carries a projection error rather than returning it — it falls through to Temporal,
  so bills currently accruing stay readable through a database outage. A listing has no fallback,
  since it is the one thing only the projection can serve.
- **The create path assumes Temporal retention outlives a billing period.** A create can only address
  the month in progress, so the execution record its duplicate check consults is at most a month old —
  but with retention shorter than that (24 hours on the dev server) a bill closed early can be purged
  before the month ends and the month re-created. **Retention must exceed 31 days**; 90 is assumed.
  The service checks on boot — `DescribeNamespace`, logged as an error under 32 days and as a warning
  locally, where the dev server makes it unavoidable — but it logs and starts anyway, and a retention
  lowered afterwards is never noticed.
- **A workflow terminated from outside stays `open` in the projection**, and the projection is never
  reconciled. That month can be created again — a run that died unsealed billed nothing — and the new
  run upserts the stale row. A terminate landing in the moment between the invoice being written and
  the workflow completing is the one case that can re-bill a month: the store refuses to overwrite the
  sealed invoice, so the original survives and the second bill parks visibly in `closing`, but the
  second charge has already been made by then.
- **`ChargeBill` is a mock.** It logs and returns a reference derived from the bill id.
- **Nothing enforces that `billing` and `billingworker` are configured alike**, and nothing here
  guarantees they land in separate processes — that is Encore Cloud allocation, set outside this repo.
- **An idempotency key reused with a different amount replays the first accrual**, where Stripe would
  report the mismatch. The Temporal server dedupes on the key and never delivers the second payload,
  so nothing is in a position to compare the two. The response carries the item the bill holds, so a
  caller that reused a key by accident can see that the figures it got are not the figures it sent.
- **A fee that arrives before its bill exists is refused, not queued.** Nothing here opens month N+1.
- **No authentication.** The endpoints are `public`.

## Requirements checklist

| # | Requirement | Where |
|---|---|---|
| 1 | Create a new bill | `POST /bills` → starts `BillWorkflow` |
| 2 | Add a line item to an open bill | `POST /bills/:id/items` → `add-line-item` update |
| 3a | Closing indicates the total charged | `Invoice.bill.total`, maintained incrementally as items accrue |
| 3b | Closing indicates all line items charged | `Invoice.bill.line_items` |
| 4 | Reject line items once closed | Workflow completes on close, so the update fails → 409; while it is closing, the update's validator refuses it → 409; and once the month itself is over, the period bound refuses it before Temporal is asked → 409 |
| 5 | Query open and closed bills | `GET /bills/:id` (projection for closed, query handler for open), `GET /bills` (projection) |
| 6 | Handle GEL and USD | `money`, one currency per bill, enforced at the API and again in the workflow |
| — | Use Encore and a local Temporal | Encore service + Temporal CLI dev server |
| — | Use Temporal signals | `close-bill`; `add-line-item` is registered as both a signal and an update, and the endpoint uses the update so the bill can refuse an item |
| — | Readme | this file, plus [DESIGN.md](DESIGN.md) |
| — | Unit tests | `encore test ./...` |
