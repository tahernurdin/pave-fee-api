// Package billing is a fees API: it opens a bill per customer per billing
// period, accrues line items onto it, and closes it into an invoice.
//
// The bill's state lives in Temporal, not in a database. Each bill is one
// BillWorkflow execution; line items arrive as signals, reads are served by the
// workflow's query handler and by Temporal's visibility API, and closing the
// bill completes the workflow with the invoice as its result. There is no
// second copy of the truth to keep in step.
//
// This package holds the Encore surface — the service struct, the endpoints,
// and the translation between HTTP and Temporal. The deterministic core is in
// the workflow sub-package.
package billing

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"encore.app/billing/workflow"
	"encore.dev"
	"encore.dev/rlog"
)

// CustomerIDSearchAttribute lets the list endpoint filter bills by customer at
// the Temporal server rather than by paging through every workflow. It is
// registered best-effort at startup; see registerSearchAttributes.
const CustomerIDSearchAttribute = "CustomerId"

// searchAttributeTimeout bounds the best-effort registration at startup.
const searchAttributeTimeout = 10 * time.Second

var (
	envName = encore.Meta().Environment.Name

	// maxPeriod caps how long a bill stays open, so the period-end timer can be
	// watched firing locally. Zero in production: a bill runs to its month end.
	maxPeriod = time.Duration(cfg.MaxPeriodSeconds()) * time.Second

	// taskQueue is scoped to the environment so that environments sharing a
	// Temporal cluster cannot poll each other's tasks. Locally this also keeps
	// a worker started by `encore test` from stealing work from `encore run`.
	taskQueue = envName + "-billing"
)

// Service owns the Temporal client and the worker that executes bill
// workflows. Encore constructs it once via initService and hands it to every
// endpoint, which is what lets the endpoints stay free of global state.
//
//encore:service
type Service struct {
	client client.Client
	worker worker.Worker

	// searchAttributes records whether CustomerIDSearchAttribute is usable, so
	// the list endpoint can fall back to unfiltered listing rather than send a
	// query the server will reject.
	searchAttributes bool
}

func initService() (*Service, error) {
	c, err := client.Dial(client.Options{
		HostPort:  cfg.TemporalHostPort(),
		Namespace: cfg.TemporalNamespace(),
		Logger:    encoreLogger{},
	})
	if err != nil {
		return nil, fmt.Errorf("dial temporal at %s: %w", cfg.TemporalHostPort(), err)
	}

	svc := &Service{
		client:           c,
		searchAttributes: registerSearchAttributes(c),
	}

	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterWorkflow(workflow.BillWorkflow)
	w.RegisterActivity(workflow.ChargeBill)
	if err := w.Start(); err != nil {
		c.Close()
		return nil, fmt.Errorf("start temporal worker on %q: %w", taskQueue, err)
	}
	svc.worker = w

	rlog.Info("billing worker started", "task_queue", taskQueue,
		"namespace", cfg.TemporalNamespace(), "host_port", cfg.TemporalHostPort())
	return svc, nil
}

// Shutdown stops polling for new work, lets in-flight tasks finish, and then
// releases the connection. Workflows themselves are unaffected: their state is
// on the Temporal server, so a bill mid-period simply resumes when a worker is
// available again.
func (s *Service) Shutdown(force context.Context) {
	if s.worker != nil {
		s.worker.Stop()
	}
	if s.client != nil {
		s.client.Close()
	}
}

// registerSearchAttributes makes CustomerId filterable, reporting whether it is
// usable afterwards.
//
// This is deliberately best-effort. The dev server's SQLite visibility store
// does not always accept custom attributes, and on Temporal Cloud they are
// provisioned out of band, so a failure here says nothing about whether the
// service can bill anyone. Refusing to start over it would be the wrong trade;
// degrading the list endpoint to unfiltered listing is the right one.
func registerSearchAttributes(c client.Client) bool {
	// Bounded, because this runs synchronously inside initService: an
	// unreachable or wedged Temporal frontend must degrade to the
	// no-search-attribute path, not hang service startup forever.
	ctx, cancel := context.WithTimeout(context.Background(), searchAttributeTimeout)
	defer cancel()

	_, err := c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace: cfg.TemporalNamespace(),
		SearchAttributes: map[string]enums.IndexedValueType{
			CustomerIDSearchAttribute: enums.INDEXED_VALUE_TYPE_KEYWORD,
		},
	})

	var alreadyExists *serviceerror.AlreadyExists
	switch {
	case err == nil:
		rlog.Info("registered temporal search attribute", "name", CustomerIDSearchAttribute)
		return true
	case errors.As(err, &alreadyExists):
		// Registered by an earlier boot. Nothing to do.
		return true
	default:
		rlog.Warn("could not register temporal search attribute; "+
			"listing bills by customer will filter client-side",
			"name", CustomerIDSearchAttribute, "error", err)
		return false
	}
}

// encoreLogger adapts Temporal's logger to Encore's structured logging, so
// worker and client output shows up in the local dev dashboard and in Encore's
// log stream alongside everything else rather than on raw stdout.
type encoreLogger struct{}

var _ log.Logger = encoreLogger{}

func (encoreLogger) Debug(msg string, keyvals ...any) { rlog.Debug(msg, keyvals...) }
func (encoreLogger) Info(msg string, keyvals ...any)  { rlog.Info(msg, keyvals...) }
func (encoreLogger) Warn(msg string, keyvals ...any)  { rlog.Warn(msg, keyvals...) }
func (encoreLogger) Error(msg string, keyvals ...any) { rlog.Error(msg, keyvals...) }
