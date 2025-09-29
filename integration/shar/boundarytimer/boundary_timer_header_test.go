package boundarytimer

import (
	"context"
	"fmt"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/model"
)

func TestBoundaryTimerHeaders(t *testing.T) {
	t.Parallel()
	complete := make(chan *model.WorkflowInstanceComplete, 100)
	d := &testBoundaryTimerHeaderDef{tst: tst, finished: make(chan struct{})}

	ns := ksuid.New().String()
	executeBoundaryTimerHeaderTest(t, complete, d, ns)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	fmt.Println("CanTimeOut Called:", d.CanTimeOutCalled)
	fmt.Println("NoTimeout Called:", d.NoTimeoutCalled)
	fmt.Println("TimedOut Called:", d.TimedOutCalled)
	fmt.Println("CheckResult Called:", d.CheckResultCalled)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func TestBoundaryTimerTimeoutHeaders(t *testing.T) {
	t.Parallel()
	complete := make(chan *model.WorkflowInstanceComplete, 100)
	d := &testBoundaryTimerHeaderDef{
		CanTimeOutPause:  time.Second * 5,
		CheckResultPause: time.Second * 4,
		tst:              tst,
		finished:         make(chan struct{}),
	}

	ns := ksuid.New().String()
	executeBoundaryTimerHeaderTest(t, complete, d, ns)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	fmt.Println("CanTimeOut Called:", d.CanTimeOutCalled)
	fmt.Println("NoTimeout Called:", d.NoTimeoutCalled)
	fmt.Println("TimedOut Called:", d.TimedOutCalled)
	fmt.Println("CheckResult Called:", d.CheckResultCalled)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func TestExclusiveGatewayHeaders(t *testing.T) {
	t.Parallel()
	complete := make(chan *model.WorkflowInstanceComplete, 100)
	d := &testBoundaryTimerHeaderDef{
		CheckResultPause: time.Second * 3,
		tst:              tst,
		finished:         make(chan struct{}),
	}

	ns := ksuid.New().String()
	executeBoundaryTimerHeaderTest(t, complete, d, ns)
	support.WaitForChan(t, d.finished, support.DefaultWait)
	fmt.Println("CanTimeOut Called:", d.CanTimeOutCalled)
	fmt.Println("NoTimeout Called:", d.NoTimeoutCalled)
	fmt.Println("TimedOut Called:", d.TimedOutCalled)
	fmt.Println("CheckResult Called:", d.CheckResultCalled)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func executeBoundaryTimerHeaderTest(t *testing.T, complete chan *model.WorkflowInstanceComplete, d *testBoundaryTimerHeaderDef, ns string) {
	d.t = t
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	ctx = header.Set(ctx, "sample", "ok")
	// Dial shar
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, d.tst.NatsURL)
	require.NoError(t, err)

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "boundary_timer_header_test_CanTimeout.yaml", d.canTimeout)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "boundary_timer_header_test_TimedOut.yaml", d.timedOut)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "boundary_timer_header_test_CheckResult.yaml", d.checkResult)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "boundary_timer_header_test_NoTimeout.yaml", d.noTimeout)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/possible-timeout-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "PossibleTimeout", WorkflowBPMN: b})
	require.NoError(t, err)

	err = cl.RegisterProcessComplete("Process_16piog5", d.processEnd)
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Process_16piog5"})
	require.NoError(t, err)
}

type testBoundaryTimerHeaderDef struct {
	mx                sync.Mutex
	CheckResultCalled int
	CanTimeOutCalled  int
	TimedOutCalled    int
	NoTimeoutCalled   int
	CanTimeOutPause   time.Duration
	CheckResultPause  time.Duration
	NoTimeoutPause    time.Duration
	t                 *testing.T
	tst               *support.Integration
	finished          chan struct{}
}

func (d *testBoundaryTimerHeaderDef) canTimeout(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	assert.Equal(d.t, "ok", header.Get(ctx, "sample"))
	d.mx.Lock()
	d.CanTimeOutCalled++
	d.mx.Unlock()
	time.Sleep(d.CanTimeOutPause)
	return vars, nil
}

func (d *testBoundaryTimerHeaderDef) noTimeout(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	assert.Equal(d.t, "ok", header.Get(ctx, "sample"))
	d.mx.Lock()
	d.NoTimeoutCalled++
	d.mx.Unlock()
	time.Sleep(d.NoTimeoutPause)
	return vars, nil
}

func (d *testBoundaryTimerHeaderDef) timedOut(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	assert.Equal(d.t, "ok", header.Get(ctx, "sample"))
	d.mx.Lock()
	d.TimedOutCalled++
	d.mx.Unlock()
	return vars, nil
}

func (d *testBoundaryTimerHeaderDef) checkResult(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	assert.Equal(d.t, "ok", header.Get(ctx, "sample"))
	d.mx.Lock()
	d.CheckResultCalled++
	d.mx.Unlock()
	time.Sleep(d.CheckResultPause)
	return vars, nil
}

func (d *testBoundaryTimerHeaderDef) processEnd(ctx context.Context, vars model.Vars, wfError *model.Error, state model.CancellationState) {
	d.finished <- struct{}{}
}
