package error

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/common/workflow"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestErrorScenario3(t *testing.T) {
	dx := tracer.Trace(tst.NatsURL)
	defer dx.Close()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testErrorScenario3Def{finished: make(chan struct{}), t: t}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "canerror.yaml", d.mayFail3)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "haserrored.yaml", d.fixSituation)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/ErrorScenario3.bpmn")
	require.NoError(t, err)
	if _, err := cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "ErrorScenario3", WorkflowBPMN: b}); err != nil {
		panic(err)
	}

	js, err := tst.GetJetstream()
	require.NoError(t, err)
	cctx, err := watch.AddOrUpdateExecutionComplete(ctx, js, "WORKFLOW", "execComplete", func(state *model.WorkflowState) error {
		close(d.finished)
		return nil
	})
	assert.NoError(t, err)
	defer func() {
		err := watch.RemoveExecutionComplete(ctx, js, "WORKFLOW", "execComplete", cctx)
		if err != nil {
			panic(err)
		}
	}()
	err = cl.RegisterProcessComplete("Process_162flm2", d.processEnd)
	require.NoError(t, err)

	// Listen for service tasks and process completion events
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Process_162flm2"})
	require.NoError(t, err)

	// wait for the workflow to complete
	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testErrorScenario3Def struct {
	finished chan struct{}
	t        *testing.T
}

// A "Hello World" service task
func (d *testErrorScenario3Def) mayFail3(ctx context.Context, client task.JobClient, _ model.Vars) (model.Vars, error) { // nolint:ireturn
	logger := client.Logger()
	logger.Info("service task call completed successfully")
	return nil, &workflow.Error{Code: "501", WrappedError: errors.New("things went badly")}
}

// A "Hello World" service task
func (d *testErrorScenario3Def) fixSituation(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Handled")
	return model.NewVars(), nil
}

func (d *testErrorScenario3Def) processEnd(ctx context.Context, vars model.Vars, wfError *model.Error, state model.CancellationState) {
	close(d.finished)
}
