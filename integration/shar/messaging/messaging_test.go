package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	"gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
)

func TestKVSpike(t *testing.T) {
	defaultPre := "default"

	js, err := tst.GetJetstream()
	require.NoError(t, err)

	ctx := context.Background()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  "testBucket",
		Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)

	kv.Put(ctx, "foo", []byte("foo"))
	kv.Put(ctx, "bar", []byte("bar"))
	kv.Put(ctx, "foobar", []byte("foobar"))
	kv.Put(ctx, "skip", []byte("skipbar"))

	_, err = kv.Get(ctx, "dontexist")

	require.True(t, errors.Is(err, jetstream.ErrKeyNotFound))
	//require.NoError(t, err)

	keyLister, err := kv.ListKeys(ctx)
	require.NoError(t, err)

	for k := range keyLister.Keys() {
		if strings.HasPrefix(k, defaultPre) || strings.HasPrefix(k, "skip") {
			continue
		}
		kvEntry, err := kv.Get(ctx, k)
		if err != nil {
			//log, continue, don't flag complete
		}
		v := kvEntry.Value()

		updatedV := string(v) + "." + defaultPre
		_, err = kv.Put(ctx, fmt.Sprintf("%s.%s", defaultPre, k), []byte(updatedV))
		if err != nil {
			//log, continue, don't flag complete
		}

		err = kv.Delete(ctx, k)
		if err != nil {
			//log, continue, don't flag complete
		}
	}

	keyLister, err = kv.ListKeys(ctx)
	require.NoError(t, err)

	for k := range keyLister.Keys() {
		v, er := kv.Get(ctx, k)
		slog.Info("$$$", "k", k, "string(v)", string(v.Value()), "er", er)
	}

	filtered, err := kv.ListKeysFiltered(ctx, "*")
	require.NoError(t, err)
	for k := range filtered.Keys() {
		slog.Info("$$$ filtered", "k", k)
	}
}

//goland:noinspection GoNilness
func TestMessaging(t *testing.T) {
	t.Parallel()

	ns := ksuid.New().String()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	handlers := &testMessagingHandlerDef{t: t, wg: sync.WaitGroup{}, tst: tst, finished: make(chan struct{})}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_step1.yaml", handlers.step1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_step2.yaml", handlers.step2)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/message-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestMessaging", WorkflowBPMN: b})
	require.NoError(t, err)

	err = cl.RegisterMessageSender(ctx, "TestMessaging", "continueMessage", handlers.sendMessage)
	require.NoError(t, err)
	w := tst.RegisterExecutionComplete(ctx, t, handlers.processEnd, watch.WithNamespace(ns), watch.WithProcessID("Process_03llwnm"))
	defer w.Close(t, "")

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the processes
	launchVars := model.NewVars()
	launchVars.SetInt64("orderId", 57)
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "Process_0hgpt6k", Vars: launchVars})
	if err != nil {
		t.Fatal(err)
		return
	}

	support.WaitForChan(t, handlers.finished, support.DefaultWait)

	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func TestMessageNameGlobalUniqueness(t *testing.T) {
	t.Parallel()
	ns := ksuid.New().String()
	ctx := context.Background()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	handlers := &testMessagingHandlerDef{t: t, wg: sync.WaitGroup{}, tst: tst, finished: make(chan struct{})}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_step1.yaml", handlers.step1)
	require.NoError(t, err)
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_step2.yaml", handlers.step2)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/message-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestMessaging", WorkflowBPMN: b})
	require.NoError(t, err)

	// try to load another bpmn with a message of the same name, should fail
	b, err = os.ReadFile("../../../testdata/message-workflow-duplicate-message.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestMessagingDupMessage", WorkflowBPMN: b})
	require.ErrorContains(t, err, "these messages already exist for other workflows:")

	tst.AssertCleanKV(ns, t, 60*time.Second)
}

func TestMessageNameGlobalUniquenessAcrossVersions(t *testing.T) {
	t.Parallel()
	ns := ksuid.New().String()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	messageEventHandlers := messageStartEventWorkflowEventHandler{
		completed: make(chan struct{}),
		t:         t,
	}

	// reg svc task
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_simple_service_step.yaml", messageEventHandlers.simpleServiceTaskHandler)
	require.NoError(t, err)

	w := tst.RegisterExecutionComplete(ctx, t, messageEventHandlers.processEnd, watch.WithNamespace(ns), watch.WithProcessID("Process_0w6dssp"))
	defer w.Close(t, "")

	// load bpmn
	b, err := os.ReadFile("../../../testdata/message-start-test.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestMessageStartEvent", WorkflowBPMN: b})
	require.NoError(t, err)

	b, err = os.ReadFile("../../../testdata/message-start-test-v2.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "TestMessageStartEvent", WorkflowBPMN: b})
	require.NoError(t, err)
}

const (
	app1PartitionName       = "app1"
	workflowName            = "TestMessageStartEvent"
	customerIdDefault       = int64(333)
	customerIdApp1Partition = int64(444)
)

var (
	partitionedWfNameOutVars = make(map[string]int64, 2)
)

func TestMessageStartEvent(t *testing.T) {
	t.Parallel()
	ns := ksuid.New().String()
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	messageEventHandlers := messageStartEventWorkflowEventHandler{
		completed: make(chan struct{}),
		t:         t,
	}

	// reg svc task
	_, err = support.RegisterTaskYamlFile(ctx, cl, "messaging_test_simple_service_step.yaml", messageEventHandlers.simpleServiceTaskHandler)
	require.NoError(t, err)

	w := tst.RegisterExecutionComplete(ctx, t, messageEventHandlers.processEnd, watch.WithNamespace(ns), watch.WithProcessID("Process_0w6dssp"))
	defer w.Close(t, "")

	// load bpmn
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/message-start-test.bpmn", constants.DEFAULT, workflowName)
	support.LoadWorkflow(ctx, t, cl, "../../../testdata/message-start-test.bpmn", app1PartitionName, workflowName)

	// listen for events from shar svr
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// send message
	msgVars := model.NewVars()
	msgVars.SetInt64("customerID", customerIdDefault)

	err = cl.SendMessage(ctx, "startDemoMsg", "", msgVars)
	require.NoError(t, err)

	anotherMsgVars := model.NewVars()
	anotherMsgVars.SetInt64("customerID", customerIdApp1Partition)

	err = cl.SendMessageWithPartition(ctx, app1PartitionName, "startDemoMsg", "", anotherMsgVars)
	require.NoError(t, err)

	// wait for completion
	support.WaitForChan(t, messageEventHandlers.completed, time.Second*10)

	// assert empty KV
	tst.AssertCleanKV(ns, t, 60*time.Second)
}

type testMessagingHandlerDef struct {
	wg       sync.WaitGroup
	tst      *support.Integration
	finished chan struct{}
	t        *testing.T
}

func (x *testMessagingHandlerDef) step1(_ context.Context, client task.JobClient, _ model.Vars) (model.Vars, error) {
	logger := client.Logger()
	logger.Info("step 1")
	logger.Info("a sample client log")
	return model.NewVars(), nil
}

func (x *testMessagingHandlerDef) step2(_ context.Context, client task.JobClient, vars model.Vars) (model.Vars, error) {
	logger := client.Logger()
	logger.Info("step2")
	x.tst.Mx.Lock()
	x.tst.FinalVars = vars
	x.tst.Mx.Unlock()
	return model.NewVars(), nil
}

func (x *testMessagingHandlerDef) sendMessage(ctx context.Context, client task.MessageClient, vars model.Vars) error {
	logger := client.Logger()
	logger.Info("Sending Message...")
	logger.Info("A sample messaging log")
	newVars := model.NewVars()
	carried, err := vars.GetString("carried")
	require.NoError(x.t, err)
	newVars.SetString("carried", carried)
	if err := client.SendMessage(ctx, "continueMessage", 57, newVars); err != nil {
		return fmt.Errorf("send continue message: %w", err)
	}
	return nil
}

func (x *testMessagingHandlerDef) processEnd(_ *model.WorkflowState, vars model.Vars) error {
	orderId, err := vars.GetInt64("orderId")
	require.NoError(x.t, err)
	assert.Equal(x.t, int64(57), orderId)
	close(x.finished)
	return nil

}

type messageStartEventWorkflowEventHandler struct {
	completed chan struct{}
	t         *testing.T
}

func (mse *messageStartEventWorkflowEventHandler) simpleServiceTaskHandler(ctx context.Context, client task.JobClient, vars model.Vars) (model.Vars, error) {
	logger := client.Logger()
	logger.Info("simpleServiceTaskHandler")

	return vars, nil
}

func (mse *messageStartEventWorkflowEventHandler) processEnd(state *model.WorkflowState, vars model.Vars) error {
	customerId, err := vars.GetInt64("customerID")
	require.NoError(mse.t, err)

	partitionedWfNameOutVars[common.JoinWithDot([]string{state.Partition, state.WorkflowName})] = customerId

	if len(partitionedWfNameOutVars) == 2 {
		wfNameDefaultPartition := fmt.Sprintf("%s.%s", constants.DEFAULT, workflowName)
		assert.Equal(mse.t, customerIdDefault, partitionedWfNameOutVars[wfNameDefaultPartition])

		wfNameAppPartition := fmt.Sprintf("%s.%s", app1PartitionName, workflowName)
		assert.Equal(mse.t, customerIdApp1Partition, partitionedWfNameOutVars[wfNameAppPartition])

		close(mse.completed)
	}

	return nil
}
