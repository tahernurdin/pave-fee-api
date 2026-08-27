# Design

Rationale behind the fees API. [README.md](README.md) covers what it does and how to run it; this
covers why each choice was made and what the alternatives cost.

## Contents

- [Layout](#layout)
- [Two services](#two-services)
- [API semantics](#api-semantics)
- [Design decisions](#design-decisions)
- [History growth and continue-as-new](#history-growth-and-continue-as-new)
- [Evolving the workflow](#evolving-the-workflow)
- [Testing](#testing)
- [Known limitations](#known-limitations)

## Layout

```
billing/              the request side
├── billing.go        //encore:service — Temporal client, graceful shutdown
├── api.go            the five endpoints
├── health.go         WorkerHealth — is anything polling the queue we publish to?
├── validate.go       every validation rule, as free functions; AddLineItemParams
│                     also gets a Validate(), so Encore rejects a malformed item
│                     before the handler spends a round trip on Temporal. The
│                     size and shape bounds are taken from `workflow`, which
│                     enforces them too — see Design decisions
├── store.go          the projection's database and migrations, the page-token
│                     codec, and the mapping from stored rows to wire types.
│                     Reads only — the writer is in the other service
├── migrations/       1_create_bills.up.sql
├── types.go          wire types
└── config.go/.cue    Temporal address per environment

billingworker/        the execution side
├── billingworker.go  //encore:service — the worker, its registrations, and
│                     Health, which names where it polls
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

`workflow` sits at the top level rather than inside a service because both services need it, and
because Encore treats a package inside a service directory as internal to that service. The same is
true of `money` and `temporalconn`: a package with no endpoints in it is not a service, so shared code
has nowhere else to live.

`billstore` is top level for the same reason, and pays one price for it. Encore refuses to let a
package outside a service declare or name an infrastructure resource —
`E1814: Infrastructure resources can only be referenced within services` — so the database stays
declared in `billing`, with the migrations, and each service hands its own handle to `billstore.New`.
The schema lives with a service; the statements live with each other. It is the one part of this
layout that cannot be made tidy, and it is worth knowing before trying.

## Two services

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
reached Temporal through one client, so they could not disagree about where they were reaching it.
They are now two services with two `config.cue` files, and Encore config is per-service, so nothing
checks that the namespace and address in them match. (The queue name is exempt — it is derived rather
than configured; see [Design decisions](#design-decisions) on the task queue.) If those drift — or if
`billingworker` simply fails to start — nothing *looks* broken. `POST /bills` still answers 201, the
workflow is still created, and every bill sits at its first task indefinitely.

`GET /billing/worker-health` makes that loud. It asks Temporal how many workers are polling the queue
*this service publishes to* and fails with 503 when the answer is zero. Asking the server rather than
asking the worker is the point: a worker can be perfectly healthy against the wrong namespace or
cluster, and a liveness check aimed at it would say so. `GET /billingworker/health` answers the other
half — the namespace and address the worker actually reached — so the two replies side by side
separate a drifted config from a worker that is simply down, which is the diagnosis rather than just
the alarm. Both are private endpoints: operational signals, not part of the fees API.

The bodies otherwise look alike, and that is not the comparison: `task_queue` is identical by
construction in both, and a namespace or address mismatch has already shown up as the 503. What
distinguishes the two endpoints is what a *failure* of each one means, not what a success prints.

One thing the split does not change: the projection still has exactly one writer. `PersistBill` moved
to `billingworker` because that is where activities execute, and `billing` now only reads. The
database is declared in `billing`, which owns the schema and the migrations; the worker reaches it
with `sqldb.Named("billing")`.

Both then go through [`billstore`](billstore/billstore.go), so the single `INSERT` and the two
`SELECT`s cannot drift apart. Before it, the two halves of one table lived in two services, each
carrying its own copy of the status vocabulary and its own private knowledge of the column list, and
nothing checked that they still agreed. Because `billstore` cannot import `billing`, it also cannot
return a wire type — the row-to-JSON mapping is forced to stay in the service, where it belongs.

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
work, and the gap between the two was a race. The update does the work in one call, and there is no
gap to race.

What that does *not* buy is independence from the worker fleet. A query and an update are both
dispatched to a worker and both go unanswered when none is polling — see
[Known limitations](#known-limitations). The endpoint needed a live worker before this change too,
for the query; what went away is a round trip and a race, not a reason to keep workers up.

**The idempotency key is required, not optional.** `id` was once defaulted: omit it and the server
minted a UUID per call. That reads like a convenience and is actually the one place in this design
where an invariant was left to client discipline. Every other guarantee here is enforced — bill
uniqueness by the workflow id, one currency per bill by the id, non-overlapping periods by the clock
— and this one was documented instead.

The asymmetry is what makes it wrong rather than merely lax. A key the server invents is a *different*
key on every attempt, so it dedupes nothing: it satisfies the workflow's "ID is required" rule without
providing the property the rule exists for. And a client that timed out cannot distinguish a lost
request from a lost response, so retrying is the ordinary case rather than the exceptional one. The
default therefore turned the most common failure mode into a second fee on a customer's bill, which is
the only mistake in this API that costs real money. An absent key is now `400 invalid_argument`, and
the message says what the field is for rather than reciting the character class.

**A repeated item id replays the first response, and the Temporal server is what does the replaying.**
The item's key is sent as the update's `UpdateID`. An update id is unique within a workflow, so the
server recognises a resent add before it is delivered a second time and answers it with the outcome
the first update produced: `200` carrying the line item as first accrued — its `added_at`, its
amount — in the same fields a first-time add returns them in. A retry that arrives while the first
update is still running attaches to it and waits on the same outcome, so a client that timed out and
resent cannot race itself either.

The scope needs no arranging: an update id is unique per workflow, the workflow is the bill, and an
item id is unique per bill. The service sends the key *after* trimming, which is the property worth
naming — the server dedupes on exactly the string the workflow dedupes on, so `item-1` and ` item-1 `
are one fee and not two.

This is what an idempotency key means nearly everywhere else, Stripe included, and it is strictly
more useful than the alternative: a client that retried recovers the accrued figures programmatically
instead of parsing them out of an error string. It also costs nothing to hold — the field was always
there, and leaving it unset is what made the endpoint owe the caller an explanation.

Where it stops short of Stripe is a key reused with *different* content: that replays the first
accrual too, rather than reporting the mismatch. The server dedupes on the update id and never
delivers the second payload, so the workflow — the only thing holding the first item — is never in a
position to compare them. Catching it would mean fingerprinting each request against its key, which
is a store this design does not have and a second place for the truth to live. The response carries
the item the bill holds rather than the request echoed back, so a caller that reused a key by
accident can see that the amount it was given is not the amount it sent.

**The workflow still dedupes on the key, and that refusal is now the backstop.** `seen` catches what
the server cannot: an add that crossed transports — signalled in, then added again over an update —
or one resent by hand under a fresh update id. Those are two requests genuinely claiming one key
rather than one request arriving twice, so `409 already_exists` naming the amount already on the bill
is the right answer there. What it is no longer is the answer a retrying client gets.

Both halves are load-bearing and neither subsumes the other. Without `UpdateID` the fee still lands
once — the workflow would refuse the repeat — but the caller is told about it instead of being handed
it. Without `seen` the signal path has no dedupe at all. The service test pins the first (the update
carries the key from the payload as its id) and the workflow test pins the second (three adds, three
update ids, one item on the bill).

**`POST /bills/:id/items` reaches only the month in progress**, the same `EnsureCurrentPeriod` bound
the close has and for the same reason: the bill's period is in an id that arrives in the URL. An add
naming an earlier month is a 409 decided from the id and the clock, before Temporal is asked. That
bill was closed by its period-end timer, so the add was never going to land; what the bound changes
is that it is now the *same* refusal however long ago the month ended, rather than a 409 that turns
into a 404 the day Temporal's retention lapses — and a 404 would contradict `GET /bills/:id`, which
still has the bill. See [Design decisions](#design-decisions).

**`POST /bills/:id/close` is idempotent within the period it can address.** Closing an already-closed
bill is the same request arriving twice, not an error, and returns the invoice produced the first
time. Once the month has ended the bill has been closed by the period-end timer and the endpoint
refuses it outright — a 409 naming the period and pointing at `GET /bills/:id`, which keeps serving
the invoice for as long as it exists. That bound is deliberate and is what lets the endpoint consult
Temporal alone; see [Design decisions](#design-decisions).

**And it blocks on collection, deliberately.** The endpoint signals the workflow and then waits on its
result, which is what lets the invoice be returned inline with no polling and no eventually-consistent
read — the clearest payoff of modelling the bill as a workflow. The cost is that the request is held
for as long as collecting the money takes, and that cost is real: see
[Known limitations](#known-limitations) for the numbers and for why a caller who gives up loses
nothing.

**Encore specifics.** Typed Encore endpoints return 200 unless a response field carries the
`encore:"httpstatus"` tag, so the 201 on create is explicit. And Encore's `errs` code table has **no
422** — `InvalidArgument`, `FailedPrecondition` and `OutOfRange` all map to 400 — so a currency
mismatch is `400 invalid_argument` rather than the 422 that would otherwise be idiomatic.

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
what makes uniqueness free. You would key bills on a cycle number or an explicit period and enforce
non-overlap some other way: a per-customer workflow owning bill creation, or Postgres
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
  period back to the client, which is the mistake "the period is derived, never supplied" exists to
  prevent: a fee posted to `bill::cust_42::USD::2019-01` would open a bill for January 2019. Guarding
  it — create only when the id names the current month — closes that hole, at the cost of the item
  endpoint doing two jobs and requirement 2's "existing open bill" no longer being true.

Caller-driven creation keeps one writer of bill identity and leaves billing cadence to whoever owns
customers. If fees genuinely did arrive before bills in production, the guarded third option is the
one to add.

**The period-end timer is an addition, not a requirement.** The challenge closes bills by *signal* —
*"before finally signalling that the end of the month has been reached"* — so the service never
strictly needs to know when a period ends. The durable timer is added under the challenge's invitation
to add requirements that make the API more complete, and it earns its place: a bill that closes itself
with no external scheduler is the clearest demonstration of why Temporal is the right tool here, and it
costs one `workflow.NewTimer` in a `Select`.

Its cost is the `MaxPeriodSeconds` knob. A timer whose only observable firing is a month away is a
timer nobody will believe, so development environments cap the period. The rigorous proof is in the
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

Closing needs none of that, because its answer already arrives by another route. `CloseBill` reads the
execution's status, signals it if it is still running, and then blocks on the workflow's *result* —
and the result is the invoice — the thing the caller
actually wants, which no update handler could return any sooner, since it does not exist until the
charge has been attempted. A signal plus a result read is the natural shape for "end this and tell me
how it went". Modelling it as an update would mean a handler that blocks through a payment retry
budget to hand back what completion already provides.

The challenge also asks for signals specifically — *"before finally signalling that the end of the
month has been reached"* — and close is the signal it is describing. Accrual moving to Update is an
addition on top of that, not a substitution for it: the `add-line-item` signal is still registered
and still handled, so a bill can be driven entirely by signals from the Temporal CLI.

**The workflow enforces the input bounds, not just the state rules.** `validateLineItem` re-checks
everything the API checks, and the reason given has always been that an add can be sent straight to
Temporal with the CLI. That reason was sound and the implementation did not honour it: the status,
currency, dedupe and overflow rules were re-checked, but the *size and shape* bounds —
`MaxDescriptionLen`, `MaxItemIDLen`, the id character class, a non-zero amount — lived only in
`billing/validate.go`.

That is the wrong half to leave at the edge. Those bounds exist because a bill's history is
append-only and finite: unbounded descriptions are what eventually push a bill past Temporal's
history cap and get it **terminated**, taking every line item with it. History is the workflow's
problem, not the endpoint's, so a bound enforced only where it is convenient is not a bound on the
thing at risk. They now live in the `workflow` package and `billing` takes its constants from there,
the same way it already takes `PeriodLayout` — one bound, two enforcement points, no drift.

The validator still refuses without normalising. Trimming and case-folding stay in the API layer,
because a validator that rewrote its input would be one more place the two transports could come to
disagree.

**Closing completes the workflow.** The alternative is to keep the workflow running forever in a
`closed` state so it can keep answering queries. Completing is better: it makes "reject items on a
closed bill" an invariant enforced by Temporal, it lets the invoice be the workflow's return value,
and closed workflows can still be queried by replay, so nothing is lost.

**A closed month is closed for good — a fee arriving after close waits for the next bill.** Close a
bill on the 15th and that customer-and-currency pair is done for the month: a late
`POST /bills/:id/items` is a 409 because the workflow has completed, and a second `POST /bills` is a
409 because the period is derived from the clock, so the new bill's id names the same month the
closed one does. That is the invoice model taken seriously: an issued invoice is immutable, and a
billed period quietly reopening is what the create path exists to prevent. A fee that genuinely
lands in the gap belongs on the next period's bill, which is where the next create will put it.

**Temporal refuses that second create on its own, and the reason it is enough is the id space.**
`WorkflowIDConflictPolicy: FAIL` arbitrates the race — one create wins the id, concurrent ones get a
409 — and the reuse policy refuses an id whose run completed. Both are enforced against the execution
record, which sits on the namespace's retention clock, so the question is whether that record is
still there when a duplicate create could arrive. It always is: a create can only ever address **the
month in progress**, because the period comes from `time.Now()` and never from the request, so the
record being consulted is at most a month old. A retention window that outlives a billing period is
therefore the whole of the requirement, and 90 days against a 31-day period is the assumption this
design makes. It is the one infrastructure setting the correctness of the create path rests on, so
the service asserts it rather than assuming it: `initService` calls `DescribeNamespace` once at
startup and logs an error when retention is under 32 days — one day of margin on the longest month.
It logs rather than refuses to boot, because the setting is wrong for one path in one circumstance
while a fatal check would be wrong for every path, and because locally it is short by definition:
the dev server retains for 24 hours, so the same check doubles as the warning that re-running a month
under the same `customer_id` can open and charge a second bill.

**The other two write paths have to be given that bound, because their id arrives in the URL** and so
can name any month that ever existed. `EnsureCurrentPeriod` supplies it to both: a close or an add
aimed at an ended period is a 409 pointing at `GET /bills/:id`, decided from the id and the clock
before any I/O. That is what lets every write path consult Temporal alone.

Bounding the add is also what makes its answer *stable*, which is a second thing the bound is good
for. An add to a past month was always going to be refused — the period-end timer closed that bill —
but left to Temporal the refusal changes with time rather than with the request: 409 while the
execution record survives, then 404 once retention purges it. One unchanging request would get two
answers depending on when it was sent, and the second of them contradicts `GET /bills/:id`, which
goes on serving that bill from the projection long after Temporal has forgotten it. The bound gives
one answer that names the period instead.

**The reuse policy is `ALLOW_DUPLICATE_FAILED_ONLY`, not `REJECT_DUPLICATE`.** They differ on exactly
one thing: a run that closed *without* completing. Every bill that closes normally completes — the
invoice is the workflow's return value — so both policies refuse that id, and the invariant above is
untouched. What `REJECT_DUPLICATE` adds is refusing ids whose run failed, timed out or was
terminated, and since the id is derived from customer, currency and month, there is no second address
to retry at: the customer-month becomes unbillable. That is not hypothetical. The invoice write
retries forever precisely so a database outage leaves a bill *visibly stuck rather than quietly
unrecoverable* — and the only tool for a stuck workflow is `terminate`, which under `REJECT_DUPLICATE`
converts the one into the other at the moment the operator acts. The history cap does the same thing
without an operator. A run that died unsealed wrote no invoice, so nothing it left behind is worth
protecting, and its open projection row is simply upserted by the run that replaces it.

**One window survives the policy, and it is closed in the store rather than on the create path.** The
invoice row commits *before* the workflow completes, so a terminate landing in that gap leaves a
`Terminated` run with a sealed, charged invoice already in Postgres. Temporal reports it identically
to a run terminated *before* it sealed — which is the case that must stay reusable, or an operator
unwedging a stuck bill burns the customer-month — so the policy cannot tell them apart, and neither
can any question asked of Temporal. Only the store holding the invoice can.

So that is where the rule lives: `billstore.Upsert` makes the `invoice` column **write-once**. A
second bill under a reused id closes with an invoice of its own, and the write is refused rather than
allowed to replace one already charged. Refused *loudly* — an error, not a silent no-op — because the
persist activity retries without limit, so the second bill parks in `closing` and stays visibly stuck
until someone looks. The money is already gone by then (the charge precedes the seal), but the
original invoice survives and the incident announces itself, which is the same trade the retry policy
makes everywhere else here.

The guard permits an identical rewrite, and has to: activities are at-least-once, a replayed persist
carries the same input it did the first time, and a store that refused the second attempt would turn
an ordinary retry into a workflow that can never finish. `bills.invoice = EXCLUDED.invoice` is the
arm that allows it — jsonb equality, so key order cannot make a retry look like a conflict. Doing
this by run id instead would be stricter and needs a column; the sequence-segment discussion below
reaches that conclusion by another route.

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

**A bill with nothing to collect skips the charge** rather than asking a payment processor for
nothing. That is the zero-total bill, and equally the bill whose credits came to more than its fees:
credits are ordinary line items, so a total can land below zero, and passing that on would ask the
processor to move the money the other way — a refund arrived at by arithmetic. Both close as
`"charge":{"status":"skipped"}`, and the credit stays on the sealed invoice as a negative total.
Settling it — carried forward, or refunded — is a business decision, and neither is collection.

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

**A read model must not become a hard dependency of the read path.** Calling the projection "a read
model, not a second source of truth" is only true if the service degrades the way that description
implies, and it did not: every endpoint that touched the table returned 500 the moment Postgres was
unreachable. For `GET /bills/:id` that was a straight regression — an open bill's figures were never
in Postgres, they are in the workflow, so a database outage was taking out reads of every bill
currently accruing in order to protect a row that holds nothing but identity and status.

`GET /bills/:id` now carries the projection's error instead of returning it. It asks Temporal second
regardless, and the stored error surfaces only if Temporal then reports the bill missing — because
that is the one case where the two answers cannot be told apart. Temporal forgets a closed bill when
retention lapses, which is exactly what the projection covers, so "no execution" plus "no read" is not
evidence of absence; it is evidence nobody looked, and a 404 is an answer the caller would believe.

**The write paths do not touch it at all**, which is what finished the job that sentence started.
`POST /bills` and `POST /bills/:id/close` once read the projection to decide whether to proceed, and
a read model that gates a write is a read model in name only — it also meant creates and closes
returned 500 while Postgres was unreachable, for a question Temporal could answer. Both reads are
gone: the reuse and conflict policies arbitrate a create, an execution status arbitrates a close, and
`EnsureCurrentPeriod` bounds the close and the add to a month whose record is certain to still exist.
What the invoice column still enforces, it enforces as a **write** — the write-once guard in
`billstore.Upsert` — which is the store defending its own invariant rather than an endpoint asking it
for permission.

One read survives, and it is the one the table was built for: `GET /bills/:id`.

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

## History growth and continue-as-new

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

**Payload size bites before the event count does, and it bites in a worse place.** `PersistBillRequest`
carries the *whole* `BillState` on every write — every line item, not a delta — and so does the
`Invoice` the workflow returns and `CloseBill` reads. Both are single Temporal payloads, and the
server's default blob limit is 2 MB, with warnings well below it. At realistic line-item JSON that
lands nearer 8–10k items than the 12,500 the event arithmetic suggests, so the table above is the
optimistic bound rather than the operative one.

The reason it matters more than a lower ceiling: the sealing write retries *indefinitely* precisely
so that a database outage leaves a bill visibly stuck rather than quietly unrecoverable. A payload
that is too large is not a transient failure, so that policy converts "this bill cannot be persisted"
into "this bill is wedged forever" — the one failure mode the retry policy was chosen to avoid. The
fix is the same compaction described below, which is another reason it is the change to make first if
this service is ever pointed at per-request billing.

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
with no history to replay, which makes continue-as-new a natural version boundary.

None of this is built, because a monthly bill is two orders of magnitude from the limit, and
segmenting history you will never fill is speculative complexity. The limit is recorded because it is
the first thing that breaks if this service is ever pointed at per-request billing.

## Evolving the workflow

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
instead is the enforcement: the replay tests fail the moment a change alters the command sequence,
which is the point at which this section stops being theory.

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

[README.md § Testing](README.md#testing) lists what each package covers. The details worth recording:

**Replay fixtures.** Three real histories, captured from bills run end to end against a Temporal
server and committed under [`workflow/testdata/`](workflow/testdata/), are replayed against the
current code. They cover the three distinct command sequences a bill can produce: a manual close with
a charge, a close from the durable timer (`TIMER_FIRED` rather than `TIMER_CANCELED`), and a
zero-total bill that skips the charge activity entirely. Replay executes no activities and needs no
server, so these run under plain `go test` like the rest of the package.

All three are signal-driven, captured before line items moved to Update, and they are kept that way
deliberately: they are the evidence that a bill opened under the old code still replays under the new.
Registering an update handler issues no commands, which is why adding one leaves these passing — and
why that had to be verified rather than assumed.

Verified to actually catch a break, rather than passing vacuously: inserting one extra activity call
near the top of `BillWorkflow` fails all three fixtures. To capture a new one:

```bash
temporal workflow show --workflow-id 'bill::cust_42::USD::2026-08' --output json \
  > workflow/testdata/<name>.json
```

Capture against a warm app — a cold start records `WORKFLOW_TASK_TIMED_OUT` events that make a noisy
fixture. When a change legitimately alters the command sequence, add a fixture for the new shape
rather than re-capturing the old ones.

**The fake Temporal client.** The service depends on an eight-method `temporalClient` interface rather
than on `client.Client`, so a test can construct a `Service` by hand and drive the branches a real
server will not produce on demand: an add landing on a workflow that completed a millisecond earlier
(409, not 404), each refusal the update's validator can return mapped to its status, the
bill completing between being described as running and being signalled, a bill terminated by an
operator, and the full Temporal-error-to-HTTP-code table. Encore does not intercept a method call on a
hand-built struct, so `initService` never runs and nothing is dialled.

Several tests assert an absence, which the fake makes possible: it fails any call a test has not
wired, so leaving `queryWorkflow` unset is what pins "adding an item does not read the bill first".
The same trick, run the other way round, pins the write paths keeping clear of Postgres —
`TestCreateBillDoesNotConsultTheProjection` and `TestCloseBillDoesNotConsultTheProjection` seed a
sealed row under the very id being written and then require the endpoint to reach Temporal anyway. A
reintroduced read-before-write fails by name rather than as a latency regression nobody measures. The
period-bound tests take it furthest: the fake has *nothing* wired and the projection is never seeded,
so a close or an add aimed at a past month passes only by touching neither store.

`unreadableBill` is tested as a function rather than through an endpoint, because the interesting
input — a projection read that failed — is the one thing the fake Temporal client cannot produce. The
three cases are the whole rule: Temporal's `NotFound` plus a store error is a 500, `NotFound` with the
store healthy is a 404, and anything that is not a `NotFound` keeps its own code either way.

Also verified to bite: removing the branch that turns an add's `NotFound` into a 409 fails exactly one
test, with `error code = not_found, want aborted`. Commenting out the add's `UpdateID` fails exactly
one too — `UpdateID = "", want the item's idempotency key "item-1"` — which is the reason that test
exists. Everything else about a retry survives the field being dropped: the item still accrues once,
because the workflow's own dedupe catches the repeat. Only the answer the retry gets changes, and no
other test is looking at it.

**Health.** `billing/health_test.go` uses the same fake for the case the [split](#two-services)
created: Temporal answering perfectly well and reporting nobody polling. That is the one state no
other test can distinguish from a healthy system. It also covers a poller count reaching the response,
and an unreachable frontend staying distinguishable from an idle queue — both are 503, and sending
whoever is on call to the wrong service is the whole cost of confusing them.

**`billstore`, against real Postgres.** The two pieces of logic there have no Go branch to exercise,
so a fake would only re-assert the string literal under test; each of these runs against its own
`et.NewTestDatabase()`. The `ON CONFLICT` guard takes two tests because it makes two claims and a
one-armed guard satisfies either alone: a late retry of the opening write must not land on a closed
row, and the sealed write must still reach one so a partially written close can repair itself. The
keyset test pages one row at a time through five bills sharing an `opened_at`, which is where the two
plausible rewrites fail in opposite directions — `opened_at <` drops the rest of the tied run,
`opened_at <=` re-serves it forever.

A third test covers what the `SET` list is allowed to carry. When a run dies unsealed and the month is
opened again, the replacement bill takes over the existing row — same id, same table entry — and
`opened_at` has to move with it. It is the listing's sort key and half the keyset cursor, so a
replacement left holding the dead run's timestamp sorts by a moment belonging to a bill that no longer
exists. The identity columns are deliberately *not* in the list: customer, currency, period and
`period_start` are all derived from the id, so a row keyed on that id can never disagree with them.

Checked by mutation rather than by a green run: neutering the guard to always-true, reducing it to its
first arm, dropping the id from the tuple, making the bound inclusive, and dropping `opened_at` from
the `SET` list each fail these tests by name.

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
- **The create path's correctness rests on a retention setting this repo cannot assert.** Nothing in
  the code checks that the namespace retains an execution record for longer than a billing period.
  With retention shorter than the remainder of a month — 24 hours on the dev server — a bill closed
  early can have its record purged before the month ends, and a second `POST /bills` for that month
  then starts a fresh run under the id of a bill that has already been charged. The store's
  write-once guard stops it destroying the first invoice, and turns it into a stuck bill rather than a
  silent one, but it does not stop the second charge. **Retention must exceed 31 days**; 90 is the
  assumption here. `billing.checkRetention` asserts it against `DescribeNamespace` at startup, so a
  namespace that cannot support the guarantee says so on boot instead of on the day it matters — but
  the assertion is a log line, not a refusal to start, and nothing reconciles a namespace whose
  retention is lowered while the service is running.
- **`POST /bills/:id/close` cannot close a bill whose month has passed.** It answers 409 rather than
  repeating the invoice, which is the price of bounding its id space so it needs no projection read.
  For a bill closed by the period-end timer this costs nothing — there was never anything to do — but
  a caller retrying a close across a month boundary gets an error where it once got a 200. The error
  names the period and points at `GET /bills/:id`, which still serves the invoice.
  `POST /bills/:id/items` is bounded the same way and gives up nothing for it: an add to a month
  already over was refused before, just with an answer that drifted from 409 to 404 as retention
  lapsed.
- **`GET /bills` needs Postgres and has no fallback**, since a listing is the one thing only the
  projection can serve. `GET /bills/:id` is unaffected — it falls through to the workflow, so every
  bill currently accruing stays readable — and the write paths no longer read the projection at all,
  so creating and closing bills now survive a database outage that once took them out. Closing still
  *completes* only once Postgres is back, because the invoice write retries until it lands.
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
