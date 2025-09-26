package error

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/workflow"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestErrorScenario3(t *testing.T) {
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()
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

	exec := new(string)

	tst.RegisterExecutionComplete(t, "TestErrorScenario3", true, func(state *model.WorkflowState, vars model.Vars) error {
		if *exec != state.ExecutionId {

			fmt.Println("***Wrong Execution" + state.ExecutionId)
		}
		fmt.Println("***Close Called")
		fmt.Printf("%+v\n", state)
		close(d.finished)
		return nil
	})

	// Listen for service tasks and process completion events
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	*exec, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Process_162flm2"})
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
