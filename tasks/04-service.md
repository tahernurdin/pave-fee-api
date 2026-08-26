# 04 — Service wiring: Temporal client, worker, config

**Status:** ⬜ todo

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

## Watch out

`initService` dials Temporal, and Encore initialises the service struct on first use. Any test that
calls a `*Service` method therefore needs a live Temporal server. That is why task 05 keeps all
validation in free functions.

## Acceptance

- [ ] `encore check` compiles and boots the app with a dev server running.
- [ ] Stopping `encore run` shuts the worker down cleanly.
