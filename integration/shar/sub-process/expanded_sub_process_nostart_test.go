package sub_process

import (
	"context"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestExpandedSubProcessNoStartElement(t *testing.T) {
	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns), client.WithOTELService("simple-test", "1.0.0"))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleNoStartElementHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_task_1_test.yaml", d.task1)
	require.NoError(t, err)

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_task_2_test.yaml", d.task2)
	require.NoError(t, err)

	err = cl.RegisterProcessComplete("SubProcessTest", d.processEnd)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/expanded-subprocess-no-start-element.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SubProcessTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	startingVars := model.NewVars()
	startingVars.SetInt64("inputVariable", 1)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SubProcessTest", Vars: startingVars})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleNoStartElementHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleNoStartElementHandlerDef) task1(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+1)
	return vars, nil
}

func (d *testSimpleNoStartElementHandlerDef) task2(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	taskInput, err := vars.GetInt64("taskInput")
	require.NoError(d.t, err)
	vars.SetInt64("taskOutput", taskInput+3)
	return vars, nil
}

func (d *testSimpleNoStartElementHandlerDef) processEnd(_ context.Context, vars model.Vars, _ *model.Error, _ model.CancellationState) {
	carried, err := vars.GetInt64("outputVariable")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(5), carried)
	close(d.finished)
}
