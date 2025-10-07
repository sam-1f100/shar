package simple

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimpleHeaders(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleLaunchHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
	defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	processHeaderName := "testheader"
	processHeaderVal := "testval"
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess",
		LaunchHeaders: map[string]string{processHeaderName: processHeaderVal}})
	require.NoError(t, err)

	listExecutionProcessesResponse, err := cl.ListExecutionProcesses(ctx, executionId)
	require.NoError(t, err)

	require.Equal(t, 1, len(listExecutionProcessesResponse.ProcessInstanceId))
	headers, err := cl.GetProcessInstanceHeaders(ctx, listExecutionProcessesResponse.ProcessInstanceId[0])
	require.NoError(t, err)

	actualProcessHeaderVal, hasProcessHeader := headers[processHeaderName]

	assert.True(t, hasProcessHeader)
	assert.Equal(t, processHeaderVal, actualProcessHeaderVal)

	support.WaitForChan(t, d.finished, support.DefaultWait)

	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSimpleLaunchHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleLaunchHandlerDef) integrationSimple(ctx context.Context, client task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	localVar, err := vars.GetInt64("localVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), localVar)
	vars.SetBool("Success", true)
	hdr, err := client.Headers(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not get headers: %w", err)
	}
	assert.Equal(d.t, "testval", hdr["testheader"])
	return vars, nil
}

func (d *testSimpleLaunchHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	processVar, err := vars.GetInt64("processVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), processVar)
	close(d.finished)
	return nil
}
