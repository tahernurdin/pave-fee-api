package billing

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/api/enums/v1"

	"encore.dev/beta/errs"
)

// WorkerHealthResponse reports what the queue this service publishes to looks
// like from the Temporal server's side.
type WorkerHealthResponse struct {
	// TaskQueue is the queue this service starts bills on, echoed back so the
	// answer says which queue it checked. It cannot disagree with
	// billingworker.Health's copy — both derive it from workflow.TaskQueue — so
	// it names the check rather than diagnosing anything.
	TaskQueue string `json:"task_queue"`
	// Namespace and HostPort are the two that can disagree, because they are
	// this service's config.cue and billingworker keeps its own. Either one
	// drifting produces the same symptom, an empty poller list, so both are
	// reported: comparing them against billingworker.Health's reply is what
	// separates a drifted config from a worker that is simply down.
	Namespace string `json:"namespace"`
	HostPort  string `json:"host_port"`
	// Pollers counts the workers polling that queue for workflow tasks.
	Pollers int `json:"pollers"`
}

// WorkerHealth reports whether anything is executing the bills this service
// starts.
//
// This is the check the split made necessary. While the worker ran in this
// process, the API and the worker reached Temporal through one client, so they
// could not disagree about where they were reaching it. They are now two
// services with two config.cue files, and if the namespace or the address in
// those drift — the queue name cannot, being derived by workflow.TaskQueue —
// or if billingworker simply fails to come up, nothing visible breaks:
// CreateBill still returns 201, the workflow is still created, and every bill
// sits at its first task forever. That is a silent failure, and this endpoint
// is what makes it loud.
//
// It asks Temporal rather than asking billingworker, which is the distinction
// that gives it its value. Calling the worker would only establish that the
// worker is alive; asking the server who polls *this* service's queue in *this*
// service's namespace establishes the thing that actually matters, and catches
// a worker that is perfectly healthy on the wrong queue.
//
// An empty poller list is an error rather than a field on a 200, so a probe or
// an alert can act on the status code without knowing the payload.
//
// Private: an operational signal, not part of the fees API.
//
//encore:api private method=GET path=/billing/worker-health
func (s *Service) WorkerHealth(ctx context.Context) (*WorkerHealthResponse, error) {
	resp, err := s.client.DescribeTaskQueue(ctx, taskQueue, enums.TASK_QUEUE_TYPE_WORKFLOW)
	if err != nil {
		return nil, errs.WrapCode(err, errs.Unavailable, "could not describe the task queue",
			"task_queue", taskQueue, "namespace", cfg.TemporalNamespace())
	}

	pollers := len(resp.GetPollers())
	if pollers == 0 {
		return nil, errs.B().Code(errs.Unavailable).
			Meta("task_queue", taskQueue, "namespace", cfg.TemporalNamespace()).
			Msgf("no workers are polling %q: bills can be created but will not progress", taskQueue).
			Err()
	}

	return &WorkerHealthResponse{
		TaskQueue: taskQueue,
		Namespace: cfg.TemporalNamespace(),
		HostPort:  cfg.TemporalHostPort(),
		Pollers:   pollers,
	}, nil
}

const (
	// retentionFloor is the shortest namespace retention the create path can be
	// trusted under.
	//
	// A create can only address the month in progress, so the execution record
	// its duplicate check consults is at most 31 days old — the length of the
	// longest month, for a bill opened in its first instant. A day of margin on
	// top of that is the floor; 90 days is the assumption everywhere else here.
	retentionFloor = 32 * 24 * time.Hour

	// retentionCheckTimeout bounds the startup check. It runs before the service
	// is ready to serve, so it must not be able to hang initialisation on a
	// frontend that accepts the connection and then stops answering.
	retentionCheckTimeout = 5 * time.Second
)

// checkRetention reports whether the namespace keeps a completed workflow's
// execution record for longer than a billing period.
//
// This is the one invariant in the design that Temporal enforces on our behalf
// but that a namespace setting can silently withdraw. "One bill per customer per
// currency per period" holds because a create is refused when an execution
// already exists under that id — and that record lives on the namespace's
// retention clock. Retain for less than a month and a bill closed early can have
// its record purged while its month is still running, after which a second
// POST /bills for that month is not a duplicate as far as the server can tell:
// it starts a fresh run under the id of a bill that has already been charged.
// The store's write-once guard stops the second run destroying the first
// invoice, but nothing stops the second charge.
//
// It returns an error rather than logging one so the caller decides how loud to
// be — the same shortfall is a misconfiguration in a cloud environment and an
// unavoidable property of the dev server locally.
func checkRetention(ctx context.Context, c temporalClient, namespace string) error {
	resp, err := c.DescribeNamespace(ctx, namespace)
	if err != nil {
		return fmt.Errorf("could not describe namespace %q to read its retention period: %w", namespace, err)
	}

	// Distinguished from a short retention on purpose: a namespace that reports
	// no TTL at all has told us nothing, and reporting that as "too short" would
	// send whoever reads the log to change a setting that may be correct.
	ttl := resp.GetConfig().GetWorkflowExecutionRetentionTtl()
	if ttl == nil {
		return fmt.Errorf("namespace %q reported no workflow execution retention period", namespace)
	}

	if retention := ttl.AsDuration(); retention < retentionFloor {
		return fmt.Errorf("namespace %q retains workflow executions for %s, short of the %s a billing period needs",
			namespace, retention, retentionFloor)
	}
	return nil
}
