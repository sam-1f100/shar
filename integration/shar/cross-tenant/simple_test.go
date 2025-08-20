package cross_tenant

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimple(t *testing.T) {
	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns), client.WithOTELService("simple-test", "1.0.0"))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task with a client in a different namespace
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}
	client2 := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace("otherspace"))
	err = client2.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)
	taskId, err := support.RegisterTaskYamlFile(ctx, client2, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	err = client2.Listen(ctx)
	require.NoError(t, err)

	err = cl.RegisterProcessComplete("SimpleProcess", d.processEnd)
	require.NoError(t, err)
	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)
	js, err := tst.GetJetstream()
	require.NoError(t, err)
	cons, err := js.Consumer(ctx, natsobject.WORKFLOW_STREAM, "ServiceTask_"+ns+"_"+taskId)
	require.NoError(t, err)
	cif, err := cons.Info(ctx)
	require.NoError(t, err)
	fmt.Println(cif.Config.FilterSubject)
	assert.Equal(t, "WORKFLOW.*.State.Job.Execute.ServiceTask.YKk60mHqUWfPevXHOlL3338B7sGrxxefJAx7ak3Wny1", cif.Config.FilterSubject)
	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, 20*time.Second)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleHandlerDef) integrationSimple(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	ctx, span := jc.CreateTraceSpan(ctx, "integrationSimple")
	defer span.End()
	log := jc.Logger()
	log.WarnContext(ctx, "An example log message from the Integration Simple task handler")
	fmt.Println("Hi")
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	localVar, err := vars.GetInt64("localVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), localVar)
	vars.SetBool("Success", true)
	return vars, nil
}

func (d *testSimpleHandlerDef) processEnd(_ context.Context, vars model.Vars, _ *model.Error, _ model.CancellationState) {
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	processVar, err := vars.GetInt64("processVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), processVar)
	close(d.finished)
}
