package billing

import (
	"context"

	"go.temporal.io/api/enums/v1"

	"encore.dev/beta/errs"
)

// WorkerHealthResponse reports what the queue this service publishes to looks
// like from the Temporal server's side.
type WorkerHealthResponse struct {
	// TaskQueue and Namespace are the ones this service starts bills on, echoed
	// back so the answer says which queue it checked. A mismatch against
	// billingworker.Health's reply is the diagnosis.
	TaskQueue string `json:"task_queue"`
	Namespace string `json:"namespace"`
	// Pollers counts the workers polling that queue for workflow tasks.
	Pollers int `json:"pollers"`
}

// WorkerHealth reports whether anything is executing the bills this service
// starts.
//
// This is the check the split made necessary. While the worker ran in this
// process, the API and the worker could not disagree about which queue they
// were using — it was one variable. They are now two services with two configs,
// and if those drift, or if billingworker simply fails to come up, nothing
// visible breaks: CreateBill still returns 201, the workflow is still created,
// and every bill sits at its first task forever. That is a silent failure, and
// this endpoint is what makes it loud.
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
		Pollers:   pollers,
	}, nil
}
