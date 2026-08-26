# 04 — Service wiring: Temporal client, worker, config

**Status:** ✅ done

## Goal

Stand up the Encore `billing` service so it owns a Temporal client and a running worker, following
https://encore.dev/docs/go/how-to/temporal.

## Design

`billing/billing.go`

```go
var (
    envName   = encore.Meta().Environment.Name
    taskQueue = envName + "-billing"
)

//encore:service
type Service struct {
    client client.Client
    worker worker.Worker
}

func initService() (*Service, error) { /* Dial, worker.New, RegisterWorkflow/Activity, Start */ }
func (s *Service) Shutdown(force context.Context) { /* worker.Stop, client.Close */ }
```

- **Environment-prefixed task queue.** Straight from the guide, and it matters here: without the
  prefix a worker started by `encore test` would steal tasks from `encore run`.
- **`billing/config.go` + `config.cue`** supply the Temporal host — `localhost:7233` when
  `#Meta.Environment.Cloud == "local"`, a real cluster otherwise. Environment-specific wiring with no
  code change, which is the Encore-idiomatic answer.
- **Search attribute registration is best-effort.** Registering `CustomerId` via the operator client
  can fail against the dev server's SQLite visibility, and on Temporal Cloud attributes are managed
  out-of-band. Log the failure and carry on — never fail `initService` over it.
- Package doc comment on `billing` — Encore renders it in the local dev dashboard.

Also added: an `encoreLogger` adapter so Temporal's client and worker logs come out through
`rlog` — structured, in the dev dashboard, alongside everything else instead of on raw stdout.

## Watch out

`initService` dials Temporal, so any test that calls a `*Service` method needs a live Temporal
server. That is why task 05 keeps all validation in free functions.

## Notes

Encore initialises the service struct **at startup**, not lazily on first request — `encore check`
with no endpoints defined still logged `Started Worker`. So the worker polls as soon as the process
is up, which is what makes the restart-resilience check in task 07 meaningful.

## Acceptance

- [x] `encore check` compiles and boots with a dev server running:
      `registered temporal search attribute`, then `Started Worker` on task queue `local-billing`.
- [x] Encore accepts a `//encore:service` struct with no endpoints yet.
