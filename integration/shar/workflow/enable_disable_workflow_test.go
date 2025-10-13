package workflow

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/watch"
	integration_support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"google.golang.org/protobuf/proto"
)

func TestDisableEnableLaunchWorkflow(t *testing.T) {
	// create client
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &enableDisableWorkflowHandlerDef{finished: make(chan struct{})}
	_, err = integration_support.RegisterTaskYamlFile(ctx, cl, "../simple/simple_test.yaml", simpleTestSvcTaskFn)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	wfName := "SimpleWorkflowTest"
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: wfName, WorkflowBPMN: b})
	require.NoError(t, err)

	// register completion listener
	processId := "SimpleProcess"
	w := tst.RegisterExecutionComplete(ctx, t, d.processCompleteFn, watch.WithNamespace(ns), watch.WithProcessID(processId))
	defer w.Close(t, "")

	// start client listener
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// disable workflow
	err = cl.DisableWorkflowExecution(ctx, wfName)
	require.NoError(t, err)

	disableWfLaunchAttempted := make(chan struct{})
	integration_support.ListenForMsg(integration_support.ExpectedMessage{
		T:             t,
		NatsUrl:       tst.NatsURL,
		Subject:       subj.NS(messages.WorkflowSystemWorkflowDisableLaunchAttempted, ns),
		CreateModelFn: func() proto.Message { return &model.DisableWorkflowLaunch{} },
		MsgReceived:   disableWfLaunchAttempted,
	})

	// launch workflow
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId})
	require.ErrorContains(t, err, "the workflow is not executable")
	integration_support.WaitForChan(t, disableWfLaunchAttempted, time.Second*5)

	//enable wf
	err = cl.EnableWorkflowExecution(ctx, wfName)
	require.NoError(t, err)
	//launch wf
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId})
	require.NoError(t, err)

	integration_support.WaitForChan(t, d.finished, integration_support.DefaultWait)
	tst.AssertCleanKV(ns, t, integration_support.DefaultWait)
}

type enableDisableWorkflowHandlerDef struct {
	finished chan struct{}
}

func (d *enableDisableWorkflowHandlerDef) processCompleteFn(state *model.WorkflowState, vars model.Vars) error {
	d.finished <- struct{}{}
	return nil
}

func simpleTestSvcTaskFn(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	return vars, nil
}
