// Package billingworker executes bills.
//
// It is the other half of the billing service. billing starts, signals and
// queries workflows; this service polls the shared task queue, runs
// BillWorkflow, and runs the activities the workflow schedules — charging a
// closed bill, and maintaining the SQL projection.
//
// It is a separate service so that it is a separate process: a worker
// co-located with the API scales with request traffic rather than with the
// number of bills in flight, shares a blast radius with it, and cannot be
// restarted without dropping requests. Splitting it also means workflow
// progress no longer stops when the API is redeployed.
//
// The split costs one thing: the two services now have to agree on a Temporal
// namespace and address — the task queue is derived by workflow.TaskQueue, so
// that one cannot drift — and if they disagree, or if this service simply fails
// to come up, the API keeps opening bills onto a queue nobody polls, answering
// 201 the entire time. billing.WorkerHealth is what detects that, from the side
// that publishes; Health below reports where this side polls, which is the
// other half of the same diagnosis.
package billingworker

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"encore.app/temporalconn"
	"encore.app/workflow"
	"encore.dev"
	"encore.dev/rlog"
)

// taskQueue is the queue this service polls. billing derives it from the same
// function, so the two cannot be configured apart.
var taskQueue = workflow.TaskQueue(encore.Meta().Environment.Name)

// Service owns the Temporal client and the worker that executes bill workflows.
//
// Unlike billing.Service the client is held whole rather than behind a narrow
// interface: nothing here calls it. It is a handle the worker was built from
// and that Shutdown has to close, and the code worth testing in this service is
// the workflow package, which needs no client at all.
//
//encore:service
type Service struct {
	client client.Client
	worker worker.Worker
}

func initService() (*Service, error) {
	c, err := temporalconn.Dial(cfg.TemporalHostPort(), cfg.TemporalNamespace())
	if err != nil {
		return nil, err
	}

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

	rlog.Info("billing worker started", "task_queue", taskQueue,
		"namespace", cfg.TemporalNamespace(), "host_port", cfg.TemporalHostPort())
	return &Service{client: c, worker: w}, nil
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

// HealthResponse names where this worker is polling.
type HealthResponse struct {
	// TaskQueue is shared with billing's by construction — both derive it from
	// workflow.TaskQueue — so it is here to name the queue, not to be compared.
	TaskQueue string `json:"task_queue"`
	// Namespace and HostPort come from this service's own config.cue, which is a
	// copy of billing's rather than a reference to it, so these are the two that
	// can drift. They are the half of that comparison that lives on this side.
	Namespace string `json:"namespace"`
	HostPort  string `json:"host_port"`
}

// Health reports that this worker is up and says where it is polling.
//
// Answering at all is the substance of it: Encore builds the service struct
// before it can serve a request, so a response means the Temporal dial and
// worker.Start both succeeded. It says nothing about polling still being live
// afterwards — a worker that started and then lost the frontend keeps answering
// 200 here, and only billing.WorkerHealth's poller count sees that.
//
// The namespace and address are reported because they are the half of a
// configuration mismatch that lives on this side — billing.WorkerHealth holds
// the other half, and it is the one that can see the two disagree.
//
// Private: an operational signal and a readiness probe, not part of the fees
// API.
//
//encore:api private method=GET path=/billingworker/health
func (s *Service) Health(ctx context.Context) (*HealthResponse, error) {
	return &HealthResponse{
		TaskQueue: taskQueue,
		Namespace: cfg.TemporalNamespace(),
		HostPort:  cfg.TemporalHostPort(),
	}, nil
}
