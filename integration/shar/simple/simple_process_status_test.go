package simple

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"testing"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimpleProcessStatus(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testSimpleProcessStatsHandlerDef{t: t, finished: make(chan struct{}), waiter: make(chan struct{}), cl: cl, ctx: ctx, execId: make(chan string, 1)}

	// Register a service task
	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_process_status_test.yaml", d.integrationSimple)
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
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	require.NoError(t, err)

	d.execId <- executionId

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, support.DefaultWait)
}

type testSimpleProcessStatsHandlerDef struct {
	t        *testing.T
	finished chan struct{}
	waiter   chan struct{}
	cl       *client.Client
	ctx      context.Context
	execId   chan string
}

func (d *testSimpleProcessStatsHandlerDef) integrationSimple(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	executionId := <-d.execId
	piResponse, err := d.cl.ListExecutionProcesses(d.ctx, executionId)
	require.NoError(d.t, err)

	require.True(d.t, len(piResponse.ProcessInstanceId) == 1, "only expecting a single process instance")
	processHistory, err := d.cl.GetProcessInstanceStatus(ctx, piResponse.ProcessInstanceId[0])
	require.NoError(d.t, err)

	slog.Info("###", "processHistory", processHistory)
	assert.True(d.t, slices.IndexFunc(processHistory, func(entry *model.ProcessHistoryEntry) bool {
		return *entry.WorkflowState.Execute == "SimpleProcess"
	}) >= 0, "expected process instance status to be svc task SimpleProcess")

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

func (d *testSimpleProcessStatsHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	close(d.finished)
	return nil
}
