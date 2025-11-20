package prune

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestPruneWorkflowVersionsNoneUsed(t *testing.T) {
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
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	//w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	//defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Load changed BPMN workflow
	b, err = os.ReadFile("../../../testdata/simple-workflow-changed.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	//err = cl.Listen(ctx)
	//require.NoError(t, err)

	// Launch the workflow
	//_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	//require.NoError(t, err)

	//support.WaitForChan(t, d.finished, support.DefaultWait)

	v, err := cl.GetWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, v, 2)
	dv, err := cl.PruneWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, dv, 1)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
	hold             chan struct{}
}

func (d *testSimpleHandlerDef) integrationSimple(ctx context.Context, jc task.JobClient, vars model.Vars) (model.Vars, error) {
	<-d.hold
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

func TestPruneWorkflowVersionsNoneUsedAndDeprecated(t *testing.T) {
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
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	//w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	//defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Load changed BPMN workflow
	b, err = os.ReadFile("../../../testdata/simple-workflow-changed.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	//err = cl.Listen(ctx)
	//require.NoError(t, err)

	// Launch the workflow
	//_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	//require.NoError(t, err)

	//support.WaitForChan(t, d.finished, support.DefaultWait)

	err = cl.DisableWorkflowExecution(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	v, err := cl.GetWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, v, 2)
	dv, err := cl.PruneWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, dv, 2)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func TestPruneWorkflowVersionsFirstOneUsed(t *testing.T) {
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
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), hold: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	//w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	//defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	require.NoError(t, err)

	// Load changed BPMN workflow
	b, err = os.ReadFile("../../../testdata/simple-workflow-changed.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	//support.WaitForChan(t, d.finished, support.DefaultWait)

	err = cl.DisableWorkflowExecution(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	v, err := cl.GetWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, v, 2)
	dv, err := cl.PruneWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, dv, 1) // should be the latest, disabled wf id to delete
	close(d.hold)        // resumes wf and allows completion of first version
	tst.AssertCleanKV(ns, t, 60*time.Second)
	dv, err = cl.PruneWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	assert.Len(t, dv, 1)
}
