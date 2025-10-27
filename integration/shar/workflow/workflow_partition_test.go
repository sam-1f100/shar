package workflow

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

type testPartitionedWorkflow struct {
	allWfFinished    chan struct{}
	svcTask1CalledBy map[string]struct{}
	svcTask2CalledBy map[string]struct{}
	t                *testing.T
}

func TestSpikeListKeysFiltered(t *testing.T) {
	js, err := tst.GetJetstream()
	require.NoError(t, err)

	ctx := context.Background()
	cfg := jetstream.KeyValueConfig{
		Bucket: "FooKV",
	}
	fooKV, err := js.CreateKeyValue(ctx, cfg)
	require.NoError(t, err)

	entries := map[string][]byte{
		"someKey":         []byte("someKeyValue"),
		"anotherKey":      []byte("someKeyValue"),
		"app1.someKey":    []byte("someKeyValueApp1"),
		"app1.anotherKey": []byte("anotherSomeKeyValueApp1"),
		"app2.someKey":    []byte("someKeyValueApp2"),
		"app2.anotherKey": []byte("anotherSomeKeyValueApp2"),
	}

	for key, value := range entries {
		_, err = fooKV.Put(ctx, key, value)
		require.NoError(t, err)
	}

	//keyLister, err := fooKV.ListKeys(ctx)
	keyLister, err := fooKV.ListKeysFiltered(ctx, "app1.*")
	require.NoError(t, err)

	for keyMatchingFilter := range keyLister.Keys() {
		slog.Info("###", "keyMatchingFilter", keyMatchingFilter)
	}

}

func _TestPartitionedWorkflowsEvolveIndependently(t *testing.T) {
	// load svc tasks a and b
	// load wf1 no partition, refs svcTaskA
	// load wf1 partition A, refs svcTaskA only
	// load wf1 partition A w updated ref to, svcTaskB

	// launch wf1 no partition with val wf1NoPartition
	// launch wf1 partition A with val wf1PartitionA

	// assert svcTaskA calledBy wf1NoPartition, NOT wf1PartitionA
	// assert svcTaskB calledBy wf1PartitionA, NOT wf1NoPartition

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := &testPartitionedWorkflow{allWfFinished: make(chan struct{}), t: t}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "svcTask1.yaml", d.svcTask1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "svcTask2.yaml", d.svcTask2)
	require.NoError(t, err)

	// Load BPMN workflows
	wfV1, err := os.ReadFile("../../../testdata/test-partitioned-workflow.bpmn")
	require.NoError(t, err)
	wfV2, err := os.ReadFile("../../../testdata/test-partitioned-workflow-v2.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestWorkflow", WorkflowBPMN: wfV1})
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestWorkflow", Partition: "app1", WorkflowBPMN: wfV1})
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestWorkflow", Partition: "app1", WorkflowBPMN: wfV2})
	require.NoError(t, err)

	execCompleteWatcher := tst.RegisterExecutionComplete(ctx, t, func(state *model.WorkflowState, vars model.Vars) error {
		x, err := vars.GetInt64("parentOutVar")
		require.NoError(d.t, err)
		assert.Equal(d.t, int64(42), x)
		close(d.allWfFinished)
		return nil
	}, watch.WithNamespace(ns), watch.WithProcessID("processId"))
	defer execCompleteWatcher.Close(t, "")
	//TODO how to watch for app1 partition processId and non partitioned processId???
	//or maybe we don't need to and can just look for partition specific vars???

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the partitioned and non-partitioned workflows
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "WorkflowDemo"})
	require.NoError(t, err)

	support.WaitForChan(t, d.allWfFinished, support.DefaultWait)
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

//test the same thing with callable process calls and ensure that caller
//and callee wfs in different partitions can evolve independently

func (*testPartitionedWorkflow) svcTask1(ctx context.Context, client task.JobClient, vars model.Vars) (model.Vars, error) {
	return vars, nil
}

func (*testPartitionedWorkflow) svcTask2(ctx context.Context, client task.JobClient, vars model.Vars) (model.Vars, error) {
	return vars, nil
}
