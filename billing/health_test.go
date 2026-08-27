package billing

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"

	"encore.dev/beta/errs"
)

// The state WorkerHealth exists for: Temporal answers perfectly well, and says
// nobody is polling. Nothing else in the service can tell the difference
// between this and a healthy system — bills would keep being created, and keep
// not progressing — so an ordinary reply here has to become a failure.
func TestWorkerHealthFailsWhenNothingIsPolling(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describeQueue: func(_ context.Context, queue string, kind enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
			if queue != taskQueue {
				t.Errorf("described queue %q, want %q", queue, taskQueue)
			}
			if kind != enums.TASK_QUEUE_TYPE_WORKFLOW {
				t.Errorf("described queue type %v, want workflow", kind)
			}
			return &workflowservice.DescribeTaskQueueResponse{}, nil
		},
	})

	_, err := svc.WorkerHealth(context.Background())
	requireCode(t, err, errs.Unavailable)
}

func TestWorkerHealthCountsPollers(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describeQueue: func(context.Context, string, enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
			return &workflowservice.DescribeTaskQueueResponse{
				Pollers: []*taskqueuepb.PollerInfo{{Identity: "worker-1"}, {Identity: "worker-2"}},
			}, nil
		},
	})

	resp, err := svc.WorkerHealth(context.Background())
	if err != nil {
		t.Fatalf("WorkerHealth: %v", err)
	}
	if resp.Pollers != 2 {
		t.Errorf("pollers = %d, want 2", resp.Pollers)
	}
	if resp.TaskQueue != taskQueue {
		t.Errorf("task_queue = %q, want %q", resp.TaskQueue, taskQueue)
	}
}

// An unreachable frontend is also unavailable, but for a different reason, and
// the endpoint must not report it as "no workers" — that would send whoever is
// on call to the wrong service.
func TestWorkerHealthReportsAnUnreachableFrontend(t *testing.T) {
	t.Parallel()

	svc := serviceWith(t, &fakeTemporal{
		describeQueue: func(context.Context, string, enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
			return nil, errors.New("connection refused")
		},
	})

	_, err := svc.WorkerHealth(context.Background())
	requireCode(t, err, errs.Unavailable)
	if got := err.Error(); !strings.Contains(got, "describe the task queue") {
		t.Errorf("error = %q, want it to name the failed call", got)
	}
}
