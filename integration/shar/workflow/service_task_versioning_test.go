package workflow

import (
	"context"
	"fmt"
	"os"
	"testing"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common"
	task2 "gitlab.com/shar-workflow/shar/common/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestServiceTaskVersioning(t *testing.T) {

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Load service task
	d := &wfTestServiceTaskHandlerDef{t: t, finished: make(chan struct{})}
	_, err = support.RegisterTaskYamlFile(ctx, cl, "wf_versioning_SimpleProcess.yaml", d.integrationSimple)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	res, err := cl.ListWorkflows(ctx)
	require.NoError(t, err)
	assert.Equal(t, int32(1), res[0].Version)
	require.NoError(t, err)
	assert.Len(t, res, 1)
	res2, err := cl.GetWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	wfID := res2[0].Id
	//Get the stored workflow
	wf1, err := cl.GetWorkflow(ctx, wfID)
	require.NoError(t, err)
	fmt.Println(wfID)
	elems := make(map[string]*model.Element)
	common.IndexProcessElements(wf1.Process["SimpleProcess"].Elements, elems)
	assert.Equal(t, "f7npO3rAOhPxnNibxCaode1bn6ITtqGS3hmsWOZdDVc", *elems["Step1"].Version)
	taskV1, err := os.ReadFile("wf_versioning_SimpleProcess.yaml")
	require.NoError(t, err)
	ts1, err := client.ParseTaskSpec(string(taskV1))
	require.NoError(t, err)
	uid1, err := task2.CreateUID(ts1)
	assert.Equal(t, "f7npO3rAOhPxnNibxCaode1bn6ITtqGS3hmsWOZdDVc", uid1, "Version 1 incorrect")
	// Register a new service task
	cl2 := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err = cl2.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)
	// Load the new service task
	b, err = os.ReadFile("../../../testdata/simple-workflow.bpmn")
	_, err = support.RegisterTaskYamlFile(ctx, cl2, "wf_versioning_SimpleProcess_v2.yaml", d.integrationSimple2)
	require.NoError(t, err)
	taskV2, err := os.ReadFile("wf_versioning_SimpleProcess_v2.yaml")
	require.NoError(t, err)
	ts2, err := client.ParseTaskSpec(string(taskV2))
	require.NoError(t, err)
	uid2, err := task2.CreateUID(ts2)
	assert.Equal(t, "eNKyB4P20Nr8RgJZhtX3lAOVL8A3OqbFgJSSZzvj0Vl", uid2, "Version 2 incorrect")

	//Re-register the workflow
	b2, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl2.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b2})
	require.NoError(t, err)

	res3, err := cl2.GetWorkflowVersions(ctx, "SimpleWorkflowTest")
	require.NoError(t, err)
	require.Len(t, res3, 2, "Workflow should have 2 versions")
	wfID2 := res3[1].Id
	//Get the stored workflow
	wf2, err := cl2.GetWorkflow(ctx, wfID2)
	require.NoError(t, err)
	elems2 := make(map[string]*model.Element)
	common.IndexProcessElements(wf2.Process["SimpleProcess"].Elements, elems2)
	tskID2 := elems2["Step1"].Version
	assert.Equal(t, uid2, *tskID2, "Version 2 of workflow doesn't use the latest task")
}

type wfTestServiceTaskHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *wfTestServiceTaskHandlerDef) integrationSimple(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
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

func (d *wfTestServiceTaskHandlerDef) integrationSimple2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	vars.SetBool("Success", true)
	return vars, nil
}
