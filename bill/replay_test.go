package bill

import (
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// discardLogger keeps replay output off the test log; a failing replay reports
// through the returned error, not the logger.
func discardLogger() sdklog.Logger {
	return sdklog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr,
		&slog.HandlerOptions{Level: slog.LevelError})))
}

// TestReplayClosedBillHistory guards workflow determinism.
//
// Temporal reconstructs a running workflow by re-executing its code against the
// recorded event history. If a code change alters the sequence of commands the
// workflow issues — a new activity, a reordered loop, a different timer — then
// every bill that was mid-period when the change deployed becomes
// non-deterministic and wedges. For a workflow that stays alive for an entire
// billing period, that is not a hypothetical.
//
// testdata/closed_bill_history.json is a real history captured from a running
// server: a bill that accrued a USD item and a GEL item, rejected a third in an
// unsupported currency, then closed and settled. Replaying it against the
// current code proves the two still agree.
//
// If this test starts failing after a workflow change, that is the point: the
// change is not safe to deploy while bills are open without a versioning gate.
func TestReplayClosedBillHistory(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(BillWorkflow)

	err := replayer.ReplayWorkflowHistoryFromJSONFile(discardLogger(),
		"testdata/closed_bill_history.json")
	require.NoError(t, err,
		"BillWorkflow no longer replays its recorded history deterministically")
}

// TestReplayerRejectsAForeignHistory is a control: it confirms the replayer
// above is actually checking something, rather than passing because it
// silently accepts anything. A workflow that issues no commands at all cannot
// have produced a history containing three activities and a timer.
func TestReplayerRejectsAForeignHistory(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(
		func(ctx workflow.Context, in StartBillInput) (BillState, error) {
			return BillState{}, nil
		},
		workflow.RegisterOptions{Name: "BillWorkflow"},
	)

	err := replayer.ReplayWorkflowHistoryFromJSONFile(discardLogger(),
		"testdata/closed_bill_history.json")
	require.Error(t, err, "a workflow that issues no commands must not replay this history")
}
