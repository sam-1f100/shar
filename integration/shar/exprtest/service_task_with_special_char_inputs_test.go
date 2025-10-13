package exprtest

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

const TICKET_ID = 555

func TestVarsWithAtCharacters(t *testing.T) {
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
	d := &testSpecialCharHandlerDef{t: t, finished: make(chan struct{})}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "create-halo-ticket-task.yaml", d.createHaloTicket)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "var-with-at-symbol-task.yaml", d.sendEmail100)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "send-sms-task.yaml", d.sendSMS)
	require.NoError(t, err)

	processId := "demoWorkflow-1-0-1-process-1"
	w := tst.RegisterExecutionComplete(ctx, t, func(state *model.WorkflowState, vars model.Vars) error {
		close(d.finished)
		return nil
	}, watch.WithNamespace(ns), watch.WithProcessID(processId))
	defer w.Close(t, "")
	
	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/demoWorkflow-1-0-1-diagram.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "ProcessWithSvcTaskAtSymbol", WorkflowBPMN: b})
	require.NoError(t, err)

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	launchVars := model.NewVars()
	launchVars.SetInt64("ClientID_number", 123)
	launchVars.SetInt64("TicketTypeID_number", 456)
	launchVars.SetString("Summary_string", "summaryString")
	launchVars.SetString("FirstName_string", "firstName")
	launchVars.SetString("LastName_string", "lastName")
	launchVars.SetInt64("Priority_number", 4)
	launchVars.SetString("CFdetails_string", "CDdetails")
	launchVars.SetString("CFticketDT_string", "ticketDt")
	launchVars.SetString("CFincidentDT_string", "fincidentDt")
	launchVars.SetString("CFopenReason_string", "openReason")
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{
		ProcessID: processId,
		Vars:      launchVars,
	})
	require.NoError(t, err)

	support.WaitForChan(t, d.finished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testSpecialCharHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testSpecialCharHandlerDef) sendEmail100(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) { // nolint:ireturn
	To, err := vars.GetString("To")
	require.NoError(d.t, err)
	assert.Equal(d.t, "fred.smith@altavista.com, joe.bloggs@lycos.com", To)
	Subject, err := vars.GetString("Subject")
	require.NoError(d.t, err)
	assert.Equal(d.t, fmt.Sprintf(`Halo ticket created %d`, TICKET_ID), Subject)
	Body, err := vars.GetString("Body")
	require.NoError(d.t, err)
	assert.Equal(d.t, fmt.Sprintf(`Halo ticket created %d`, TICKET_ID), Body)
	vars.SetBool("Success", true)

	return vars, nil
}

func (d *testSpecialCharHandlerDef) createHaloTicket(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) { // nolint:ireturn
	vars.SetInt64("ticketID", TICKET_ID)
	return vars, nil
}

func (d *testSpecialCharHandlerDef) sendSMS(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) { // nolint:ireturn
	return vars, nil
}
