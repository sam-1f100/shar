package error

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
	"google.golang.org/protobuf/proto"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/common/workflow"
	"gitlab.com/shar-workflow/shar/model"
)

func TestUnhandledError(t *testing.T) {
	t.Parallel()
	tv := tracer.Trace(tst.NatsURL)
	defer tv.Close()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testErrorUnhandledHandlerDef{finished: make(chan struct{})}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "error_handled_test_couldThrowError.yaml", d.willFail)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "error_handled_test_fixSituation.yaml", nil)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/errors.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestUnhandledError", WorkflowBPMN: b})
	require.NoError(t, err)

	// A hook to watch for completion
	err = cl.RegisterProcessComplete("Process_07lm3kx", d.processEnd)
	require.NoError(t, err)

	//Watch fatal errors
	nsvr, err := tst.GetNats()
	assert.NoError(t, err)
	sub, err := nsvr.Subscribe("WORKFLOW."+ns+".System.Process.FatalError.>", func(m *nats.Msg) {
		state := &model.ProcessHistoryEntry{}
		err := proto.Unmarshal(m.Data, state)
		assert.NoError(t, err)
		assert.Equal(t, model.CancellationState_errored, state.WorkflowState.State)
		close(d.finished)
	})
	assert.NoError(t, err)
	defer func() {
		if err := sub.Unsubscribe(); err != nil {
			panic(err)
		}
	}()
	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Process_07lm3kx"})
	require.NoError(t, err)

	// wait for the workflow to complete
	support.WaitForChan(t, d.finished, 30*time.Second)
}

type testErrorUnhandledHandlerDef struct {
	finished chan struct{}
}

// A "Hello World" service task
func (d *testErrorUnhandledHandlerDef) willFail(_ context.Context, _ task.JobClient, _ model.Vars) (model.Vars, error) {
	fmt.Println("Throw unhandled error")
	retVars := model.NewVars()
	retVars.SetBool("success", false)
	return retVars, &workflow.Error{Code: "102"}
}

func (d *testErrorUnhandledHandlerDef) processEnd(ctx context.Context, vars model.Vars, wfError *model.Error, state model.CancellationState) {
	close(d.finished)
}
