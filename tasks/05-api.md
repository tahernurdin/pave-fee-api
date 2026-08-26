# 05 — REST API: 5 endpoints, validation, error mapping

**Status:** ⬜ todo

## Goal

A thin, correctly-typed REST surface over the workflow. Endpoints validate, then start / signal /
query — no business logic.

## Endpoints

| Endpoint | Semantics | Success | Failure |
|---|---|---|---|
| `POST /bills` | Start workflow, ID `bill::{customer}::{YYYY-MM}`, reuse policy `REJECT_DUPLICATE` | **201** | `WorkflowExecutionAlreadyStarted` → `errs.AlreadyExists` (409) |
| `GET /bills/:id` | Open → `get-bill` query; closed → workflow result | 200 | unknown → `errs.NotFound` (404) |
| `POST /bills/:id/items` | Validate against live state, generate item ID if absent, signal | **202** | closed → `errs.Aborted` (409); wrong currency → `errs.InvalidArgument` (400) |
| `POST /bills/:id/close` | Signal close, block on `we.Get` for the invoice. Idempotent: an already-completed workflow just returns its stored result | 200 | unknown → 404 |
| `GET /bills?status=&customer_id=` | Temporal visibility `ListWorkflow` | 200 | bad status → 400 |

## Encore specifics that bite

- **201/202 need `encore:"httpstatus"`.** Typed endpoints return 200 otherwise. One tagged `int` field
  on the response struct.
- **There is no 422.** Encore's `errs` table maps `InvalidArgument` / `FailedPrecondition` /
  `OutOfRange` all to 400; 409 comes from `AlreadyExists` or `Aborted`. Currency mismatch is therefore
  **400 `invalid_argument`**, not 422.
- **Tag every query param explicitly** — `query:"customer_id"` — rather than trusting Encore's default
  snake-casing of `CustomerID`.
- Endpoints are methods on `*Service`; Encore regenerates `billing/encore.gen.go` (gitignored).
- Doc comments on every endpoint — they become the API docs in the dev dashboard.

## Structure

- `billing/types.go` — request/response structs.
- `billing/validate.go` — **every** validation rule as a free function: currency parsing, bill-ID
  construction and parsing, item validation, status filter parsing.
- `billing/validate_test.go` — tests those functions directly, so the suite needs no Temporal server.
- `billing/api.go` — endpoint bodies, thin.

## Acceptance

- [ ] `go test ./billing/` green with no Temporal server running.
- [ ] `encore check` boots and every endpoint is registered.
