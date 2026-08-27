// Package billing is a fees API: it opens a bill per customer per billing
// period, accrues line items onto it, and closes it into an invoice.
//
// Temporal is the system of record. Each bill is one BillWorkflow execution;
// line items arrive as signals, an open bill's figures come from the workflow's
// query handler, and closing the bill completes the workflow with the invoice
// as its result.
//
// A SQL projection sits alongside it, holding sealed invoices and serving
// listings. It is written only by the workflows themselves, through the
// PersistBill activity, so there is still exactly one write path and no pair of
// writes that can disagree — see store.go for why it has to exist at all.
//
// This package holds the Encore surface — the service struct, the endpoints,
// and the translation between HTTP and Temporal. The deterministic core is in
// the workflow sub-package.
package billing

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"encore.app/billing/workflow"
	"encore.dev"
	"encore.dev/rlog"
)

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

// temporalClient is the slice of Temporal's client surface this service uses —
// six methods out of several dozen.
//
// Naming it is what makes the endpoints testable. The branches with the most
// error-mapping logic are exactly the ones a real server will not produce on
// demand: a signal landing on a workflow that completed underneath us, a
// workflow that terminated without ever yielding an invoice, a query against a
// bill that has just gone. A fake reaches them in a unit test; integration
// testing reaches them by luck.
//
// client.Client satisfies it — asserted below, so a drift in the SDK's
// signatures is a compile error rather than a surprise — and nothing changes at
// runtime.
type temporalClient interface {
	ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	GetWorkflow(ctx context.Context, workflowID, runID string) client.WorkflowRun
	SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error
	QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (converter.EncodedValue, error)
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	Close()
}

var _ temporalClient = (client.Client)(nil)

// Service owns the Temporal client and the worker that executes bill
// workflows. Encore constructs it once via initService and hands it to every
// endpoint, which is what lets the endpoints stay free of global state.
//
//encore:service
type Service struct {
	client temporalClient
	worker worker.Worker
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

	svc := &Service{client: c}

	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterWorkflow(workflow.BillWorkflow)
	w.RegisterActivity(workflow.ChargeBill)

	// Registered under the name the workflow package knows it by. The workflow
	// calls it by that name rather than by function value, which is what lets
	// the projection be written from a package the workflow cannot import.
	w.RegisterActivityWithOptions(PersistBill, activity.RegisterOptions{
		Name: workflow.PersistBillActivity,
	})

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

// encoreLogger adapts Temporal's logger to Encore's structured logging, so
// worker and client output shows up in the local dev dashboard and in Encore's
// log stream alongside everything else rather than on raw stdout.
type encoreLogger struct{}

var _ log.Logger = encoreLogger{}

func (encoreLogger) Debug(msg string, keyvals ...any) { rlog.Debug(msg, keyvals...) }
func (encoreLogger) Info(msg string, keyvals ...any)  { rlog.Info(msg, keyvals...) }
func (encoreLogger) Warn(msg string, keyvals ...any)  { rlog.Warn(msg, keyvals...) }
func (encoreLogger) Error(msg string, keyvals ...any) { rlog.Error(msg, keyvals...) }
