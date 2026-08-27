package billing

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"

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

// retainingFor wires the fake to report one retention period for the namespace.
func retainingFor(d time.Duration) func(context.Context, string) (*workflowservice.DescribeNamespaceResponse, error) {
	return func(context.Context, string) (*workflowservice.DescribeNamespaceResponse, error) {
		return &workflowservice.DescribeNamespaceResponse{
			Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(d)},
		}, nil
	}
}

// The setting the create path's uniqueness guarantee actually rests on. Temporal
// refuses a duplicate create by consulting an execution record that retention
// can delete out from under it, so a namespace retaining for less than a month
// makes "one bill per customer per period" stop being an invariant — silently,
// and only for a bill that was closed early.
func TestCheckRetentionRejectsAShortWindow(t *testing.T) {
	t.Parallel()

	// The dev server's window, which is where this is met first.
	fake := &fakeTemporal{t: t, describeNS: retainingFor(24 * time.Hour)}

	err := checkRetention(context.Background(), fake, "default")
	if err == nil {
		t.Fatal("checkRetention accepted 24h retention, want an error")
	}
	if got := err.Error(); !strings.Contains(got, "24h") || !strings.Contains(got, "768h") {
		t.Errorf("error = %q, want it to name both the retention found and the one required", got)
	}
}

func TestCheckRetentionAcceptsALongWindow(t *testing.T) {
	t.Parallel()

	// Temporal Cloud's default, and the assumption this design documents.
	fake := &fakeTemporal{t: t, describeNS: retainingFor(90 * 24 * time.Hour)}

	if err := checkRetention(context.Background(), fake, "billing-prod"); err != nil {
		t.Errorf("checkRetention rejected 90d retention: %v", err)
	}
}

// A namespace that reports nothing has told us nothing, and the check must not
// dress that up as a retention of zero — that would send whoever reads the log
// to change a setting that may already be correct.
func TestCheckRetentionSeparatesUnreadableFromShort(t *testing.T) {
	t.Parallel()

	t.Run("no ttl reported", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTemporal{t: t, describeNS: func(context.Context, string) (*workflowservice.DescribeNamespaceResponse, error) {
			return &workflowservice.DescribeNamespaceResponse{}, nil
		}}

		err := checkRetention(context.Background(), fake, "default")
		if err == nil {
			t.Fatal("checkRetention accepted a namespace with no retention period, want an error")
		}
		if got := err.Error(); !strings.Contains(got, "reported no") {
			t.Errorf("error = %q, want it to report the setting as unread rather than as short", got)
		}
	})

	t.Run("describe fails", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTemporal{t: t, describeNS: func(context.Context, string) (*workflowservice.DescribeNamespaceResponse, error) {
			return nil, errors.New("connection refused")
		}}

		err := checkRetention(context.Background(), fake, "default")
		if err == nil {
			t.Fatal("checkRetention swallowed an unreachable frontend, want an error")
		}
		if got := err.Error(); !strings.Contains(got, "connection refused") {
			t.Errorf("error = %q, want it to carry the cause", got)
		}
	})
}
