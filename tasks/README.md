# Tasks

Execution order for [`../PLAN.md`](../PLAN.md). Each task is self-contained and ends with something
verifiable; work through them top to bottom.

| # | Task | Status |
|---|---|---|
| 01 | [Clear the scaffold, add dependencies](01-scaffold.md) | ✅ done |
| 02 | [`billing/money` — exact money type](02-money.md) | ✅ done |
| 03 | [`billing/workflow` — BillWorkflow, signals, timer, activity](03-workflow.md) | ✅ done |
| 04 | [Service wiring — Temporal client, worker, config](04-service.md) | ✅ done |
| 05 | [REST API — 5 endpoints, validation, error mapping](05-api.md) | ✅ done |
| 06 | [README](06-readme.md) | ✅ done |
| 07 | [End-to-end verification and code review](07-verify.md) | 🔶 verification done, code review pending |

**Rule for every task:** `go vet ./...` clean, `encore test ./...` green, and a commit at the end.

Use `encore test`, not `go test`, for the `billing` package: `encore.Meta()` runs at package init and
panics outside the Encore runtime. `billing/money` and `billing/workflow` import nothing from Encore
and run under plain `go test`.

**Rule for `billing/workflow`:** it imports `encore.app/billing/money`, the Temporal SDK, and the
standard library — nothing from `encore.dev`. Its tests must pass with no Temporal server running.
