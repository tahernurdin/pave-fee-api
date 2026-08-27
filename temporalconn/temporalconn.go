// Package temporalconn opens Temporal client connections for the services that
// need one.
//
// Two of them now do: the billing API starts, signals and queries workflows,
// and the billing worker executes them. They dial separately — a client is a
// connection, not shared state — but they dial the same way, so the dial
// options and the logging adapter live here rather than being copied into both.
package temporalconn

import (
	"context"
	"fmt"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"

	"encore.dev/rlog"
)

// Client is a dialled Temporal client plus the one call this app needs that the
// SDK exposes only as raw gRPC.
//
// client.Client covers everything done to a workflow, but a namespace's
// configuration is reachable only through WorkflowService(), whose interface is
// the entire frontend API. Narrowing it to one method here keeps callers able to
// state their dependency as "describes a namespace" rather than "holds the whole
// frontend surface" — which matters for billing.temporalClient, whose value is
// that it is small enough to fake.
//
// It wraps rather than replaces, and the distinction is load-bearing:
// worker.New type-asserts its argument to the SDK's own client type and panics
// on anything else, so a worker must be built from the value Dial returns and
// never from this. That is why Dial hands back client.Client and this is
// assembled by the one caller that needs it.
type Client struct {
	client.Client
}

// DescribeNamespace reports a namespace's configuration, retention included.
func (c *Client) DescribeNamespace(ctx context.Context, namespace string) (*workflowservice.DescribeNamespaceResponse, error) {
	return c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{
		Namespace: namespace,
	})
}

// Dial connects to a Temporal frontend and verifies the connection before
// returning, so a misconfigured address fails at service initialisation rather
// than at the first bill.
func Dial(hostPort, namespace string) (client.Client, error) {
	c, err := client.Dial(client.Options{
		HostPort:  hostPort,
		Namespace: namespace,
		Logger:    encoreLogger{},
	})
	if err != nil {
		return nil, fmt.Errorf("dial temporal at %s: %w", hostPort, err)
	}
	return c, nil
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
