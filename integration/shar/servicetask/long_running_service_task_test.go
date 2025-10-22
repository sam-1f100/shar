package intTest

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

const pidVarName = "pId"

func TestLongRunningServiceTaskShouldOnlyBeExecutedOnce(t *testing.T) {
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	svcTaskConsumerAckTimeout := time.Second * 2
	svcTaskExecutionTime := svcTaskConsumerAckTimeout * 3

	// Register a service task
	d := &testLongRunningTaskHandlerDef{finished: make(chan struct{}), svcTaskExecTime: svcTaskExecutionTime, svcTaskInvokationCount: map[string]int{}, t: t}

	uid, err := support.RegisterTaskYamlFile(ctx, cl, "../simple/simple_test.yaml", d.longRunningSvcTask)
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

	svcTaskConsumerName := fmt.Sprintf("ServiceTask_%s_%s", ns, uid)
	//reduce ack wait to make test complete in reasonable time
	setSvcTaskConsumerAckWait(ctx, t, cl, svcTaskConsumerAckTimeout, svcTaskConsumerName)

	// Launch the workflow
	pid1 := "pid1"
	startVars, err := model.NewVarsFromMap(map[string]any{pidVarName: pid1})
	require.NoError(t, err)
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess", Vars: startVars})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
	assert.Equal(t, 1, d.svcTaskInvokationCount[pid1])
}

func setSvcTaskConsumerAckWait(ctx context.Context, t *testing.T, cl *client.Client, svcTaskConsumerAckTimeout time.Duration, svcTaskConsumerName string) {
	js, err := tst.GetJetstream()
	require.NoError(t, err)

	stream, err := js.Stream(ctx, natsobject.WORKFLOW_STREAM)
	require.NoError(t, err)
	consumer, err := stream.Consumer(ctx, svcTaskConsumerName)
	require.NoError(t, err)
	info, err := consumer.Info(ctx)
	require.NoError(t, err)
	conf := info.Config
	conf.AckWait = svcTaskConsumerAckTimeout

	_, err = js.UpdateConsumer(ctx, natsobject.WORKFLOW_STREAM, conf)
	require.NoError(t, err)

	//needed to ensure the svc task changes are picked up since consumer creation
	//now takes place inside the Listen func
	err = cl.Listen(ctx)
	require.NoError(t, err)
}

type testLongRunningTaskHandlerDef struct {
	finished               chan struct{}
	svcTaskExecTime        time.Duration
	svcTaskInvokationCount map[string]int
	lock                   sync.Mutex
	t                      *testing.T
}

func (h *testLongRunningTaskHandlerDef) longRunningSvcTask(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	pid, err := vars.GetString(pidVarName)
	require.NoError(h.t, err)

	h.lock.Lock()
	invokeCount, ok := h.svcTaskInvokationCount[pid]
	if !ok {
		invokeCount = 1
	} else {
		invokeCount++
	}
	h.svcTaskInvokationCount[pid] = invokeCount
	h.lock.Unlock()

	<-time.After(h.svcTaskExecTime)
	return vars, nil
}

func (h *testLongRunningTaskHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	close(h.finished)
	return nil
}
