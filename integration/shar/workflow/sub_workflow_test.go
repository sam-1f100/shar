package workflow

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSubWorkflow(t *testing.T) {
	t.Parallel()
	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testSubWorkflowHandlerDef{finished: make(chan struct{}), t: t}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "sub_workflow_test_BeforeCallingSubProcess.yaml", d.beforeCallingSubProcess)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "sub_workflow_test_DuringSubProcess.yaml", d.duringSubProcess)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "sub_workflow_test_AfterCallingSubProcess.yaml", d.afterCallingSubProcess)
	require.NoError(t, err)

	err = cl.RegisterProcessComplete("WorkflowDemo", d.processEnd)
	require.NoError(t, err)

	// Load BPMN workflows
	w1, err := os.ReadFile("../../../testdata/sub-workflow-parent.bpmn")
	require.NoError(t, err)
	w2, err := os.ReadFile("../../../testdata/sub-workflow-child.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "MasterWorkflowDemo", WorkflowBPMN: w1})
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SubWorkflowDemo", WorkflowBPMN: w2})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "WorkflowDemo"})
	require.NoError(t, err)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSubWorkflowHandlerDef struct {
	finished chan struct{}
	t        *testing.T
}

func (d *testSubWorkflowHandlerDef) afterCallingSubProcess(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	x, err := vars.GetInt64("x")
	require.NoError(d.t, err)
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	fmt.Println(x)
	fmt.Println("carried", carried)
	return model.NewVars(), nil
}

func (d *testSubWorkflowHandlerDef) duringSubProcess(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	z, err := vars.GetInt64("z")
	require.NoError(d.t, err)
	newVars := model.NewVars()
	newVars.SetInt64("z", z+41)
	return newVars, nil
}

func (d *testSubWorkflowHandlerDef) beforeCallingSubProcess(_ context.Context, _ task.JobClient, _ model.Vars) (model.Vars, error) {
	newVars := model.NewVars()
	newVars.SetInt64("x", 1)
	return newVars, nil
}

func (d *testSubWorkflowHandlerDef) processEnd(ctx context.Context, vars model.Vars, wfError *model.Error, state model.CancellationState) {
	x, err := vars.GetInt64("x")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), x)
	close(d.finished)
}
