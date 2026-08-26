# 06 — README

**Status:** ✅ done

## Goal

Replace the hello-world starter README. This is what the reviewer reads first and what the call is
built around, so it carries the reasoning, not just the commands.

## Sections

- [x] Overview + ASCII architecture diagram (client → Encore `billing` → Temporal; workflow as the
      store of state).
- [x] **Bill as a workflow** — why Temporal is the store of state here, and what that buys (durability,
      replay, no dual-write consistency problem, history as an audit log).
- [x] Run instructions: `temporal server start-dev`, `encore run`, `encore test ./...`.
- [x] Full curl walkthrough matching task 07.
- [x] **Money-type rationale** — the question the challenge asks outright. int64 minor units (exact,
      fast, chosen) vs. float (binary rounding, disqualified) vs. bigint/decimal (needed for FX and
      interest, overkill here) vs. string (transport-safe encoding, and the JS `2^53` caveat that
      motivates the `Decimal()` field).
- [x] **API semantics** — why 201/202, why `POST /items` is `202 Accepted` (a signal is asynchronous;
      pretending otherwise would be a lie), why close is idempotent.
- [x] **Design decisions** — signals vs. the Update API; close completes the workflow (and how that
      gives req 4 for free); one currency per bill vs. per-currency jars; invoice finalisation vs.
      payment capture as separate facts; temporalite → Temporal CLI; continue-as-new at scale.
- [x] **Known limitations** — the query-then-signal race on item adds; 400-not-422 because Encore's
      `errs` has no 422; the worker only polls while the Encore service is initialised.

## Notes

Every response quoted in the walkthrough is copied from a real run against the local dev server, not
hand-written. The money section answers the challenge's question directly and explains why each
amount is sent twice on the wire.
