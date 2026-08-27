// Package billing is a fees API: it opens a bill per customer per billing
// period, accrues line items onto it, and closes it into an invoice.
//
// Temporal is the system of record. Each bill is one BillWorkflow execution;
// line items arrive as updates, which the workflow accepts or refuses in one
// atomic call, an open bill's figures come from the workflow's query handler,
// and closing the bill completes the workflow with the invoice as its result.
//
// A SQL projection sits alongside it, holding sealed invoices and serving
// listings. It is written only by the workflows themselves, through the
// PersistBill activity, so there is still exactly one write path and no pair of
// writes that can disagree — see store.go for why it has to exist at all.
//
// This package is the request side of the app: the endpoints, and the
// translation between HTTP and Temporal. It starts, signals and queries
// workflows but executes none of them — that is the billingworker service,
// which polls the same task queue. The deterministic core they share is the
// workflow package.
package billing

import (
	"context"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"encore.app/temporalconn"
	"encore.app/workflow"
	"encore.dev"
	"encore.dev/rlog"
)

var (
	// maxPeriod caps how long a bill stays open, so the period-end timer can be
	// watched firing locally. Zero in production: a bill runs to its month end.
	maxPeriod = time.Duration(cfg.MaxPeriodSeconds()) * time.Second

	// taskQueue is the queue this service starts bills onto. billingworker
	// derives it from the same function, which is the only thing keeping the two
	// ends of the split pointed at each other.
	taskQueue = workflow.TaskQueue(encore.Meta().Environment.Name)
)

// temporalClient is the slice of Temporal's client surface this service uses —
// nine methods out of several dozen.
//
// Naming it is what makes the endpoints testable. The branches with the most
// error-mapping logic are exactly the ones a real server will not produce on
// demand: a signal landing on a workflow that completed underneath us, a
// workflow that terminated without ever yielding an invoice, a query against a
// bill that has just gone. A fake reaches them in a unit test; integration
// testing reaches them by luck.
//
// temporalconn.Client satisfies it — asserted below, so a drift in the SDK's
// signatures is a compile error rather than a surprise — and nothing changes at
// runtime. It is the SDK's own client with DescribeNamespace narrowed to a
// context and a name; every other method here is the SDK's, promoted unchanged.
type temporalClient interface {
	ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	GetWorkflow(ctx context.Context, workflowID, runID string) client.WorkflowRun
	SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error
	UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
	QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (converter.EncodedValue, error)
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	DescribeTaskQueue(ctx context.Context, taskqueue string, taskqueueType enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error)
	DescribeNamespace(ctx context.Context, namespace string) (*workflowservice.DescribeNamespaceResponse, error)
	Close()
}

var _ temporalClient = (*temporalconn.Client)(nil)

// Service owns the Temporal client the endpoints issue their calls through.
// Encore constructs it once via initService and hands it to every endpoint,
// which is what lets the endpoints stay free of global state.
//
//encore:service
type Service struct {
	client temporalClient
}

func initService() (*Service, error) {
	dialled, err := temporalconn.Dial(cfg.TemporalHostPort(), cfg.TemporalNamespace())
	if err != nil {
		return nil, err
	}
	c := &temporalconn.Client{Client: dialled}

	// One bill per customer per currency per month is enforced by the Temporal
	// server, and the record it enforces it against is on the namespace's
	// retention clock — a setting this app reads but does not own. Assert it
	// here rather than leaving it to a deployment checklist nobody can grep.
	//
	// It logs rather than refusing to start. Short retention breaks one path in
	// one circumstance — a bill closed early, then re-created after its record
	// is purged — while refusing to boot would take down every path; and locally
	// it is short by definition, so a fatal check would mean the app could not be
	// run against `temporal server start-dev` at all. Locally that makes this a
	// warning about the hazard rather than a report of a misconfiguration.
	ctx, cancel := context.WithTimeout(context.Background(), retentionCheckTimeout)
	defer cancel()

	if err := checkRetention(ctx, c, cfg.TemporalNamespace()); err != nil {
		if encore.Meta().Environment.Cloud == encore.CloudLocal {
			rlog.Warn("temporal retention does not outlive a billing period — expected against the dev server, "+
				"which retains for 24 hours: a bill closed early can be purged before its month ends, and "+
				"re-running that month under the same customer_id then opens and charges a second bill",
				"err", err, "namespace", cfg.TemporalNamespace(), "required", retentionFloor.String())
		} else {
			rlog.Error("temporal retention cannot be trusted to outlive a billing period: a bill closed early "+
				"can have its execution record purged before its month ends, after which POST /bills for that "+
				"month starts a second run under an id that has already been charged",
				"err", err, "namespace", cfg.TemporalNamespace(), "required", retentionFloor.String())
		}
	}

	return &Service{client: c}, nil
}

// Shutdown releases the connection. Workflows themselves are unaffected: their
// state is on the Temporal server, and it is billingworker — not this service —
// that has to be running for a bill to make progress.
func (s *Service) Shutdown(force context.Context) {
	if s.client != nil {
		s.client.Close()
	}
}
