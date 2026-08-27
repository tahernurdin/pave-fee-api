package workflow

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
)

// Determinism regression tests.
//
// A bill workflow runs for up to a calendar month, so deploys land while
// executions are in flight, and Temporal replays a running workflow's recorded
// history against whatever code is deployed now. Any change to the *sequence of
// commands* the workflow issues — scheduling an activity, starting or
// cancelling a timer, the order a selector emits them in — stops matching that
// history and wedges every open bill with a non-determinism error.
//
// The histories in testdata/ are real, captured from bills run end to end
// against a Temporal server (see the README for the capture command). Replaying
// them here turns "did that refactor change the command sequence?" from a
// question nobody can answer by reading a diff into a test failure.
//
// Replay executes no activities and needs no Temporal server, no database and
// no Encore runtime: it compares commands against recorded events and nothing
// more. That is what lets this live beside the rest of this package's tests.
//
// When a change legitimately alters the command sequence, the fix is not to
// re-capture these files. It is to guard the change with workflow.GetVersion so
// that old histories still replay, and to add a *new* fixture for the new shape
// — keeping the old one until every bill that predates the change has closed.

func TestBillWorkflow_ReplaysCommittedHistories(t *testing.T) {
	t.Parallel()

	histories, err := filepath.Glob(filepath.Join("testdata", "*.json"))
	require.NoError(t, err)

	// A moved or emptied directory would otherwise turn this file into a test
	// that passes by doing nothing at all.
	require.NotEmpty(t, histories, "no history fixtures found in testdata/")

	for _, history := range histories {
		t.Run(filepath.Base(history), func(t *testing.T) {
			t.Parallel()

			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflow(BillWorkflow)

			// A nil logger keeps a passing run quiet; the returned error carries
			// the detail — which command diverged, and at which event.
			err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, history)
			require.NoError(t, err,
				"replaying %s failed: BillWorkflow no longer issues the same commands "+
					"this history recorded, so bills open across a deploy of this change "+
					"would break. Guard the change with workflow.GetVersion.", history)
		})
	}
}
