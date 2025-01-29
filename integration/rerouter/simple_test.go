package simple

import (
	"context"
	"fmt"
	"github.com/goccy/go-yaml"
	"github.com/nats-io/nats.go"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/rerouter/server"
	"gitlab.com/shar-workflow/shar/server/messages"
	sharserver "gitlab.com/shar-workflow/shar/server/server"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
	"google.golang.org/protobuf/proto"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

func TestSimple(t *testing.T) {
	t.Parallel()
	// Create a starting context
	ctx := context.Background()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	trace := tracer.Trace(tst.NatsURL)
	defer trace.Close()

	// create a re-router server
	cfg, err := os.ReadFile("transform.yaml")
	if os.IsNotExist(err) {
		panic("cannot open transform.yaml")
	} else if err != nil {
		panic(err)
	}

	tf := &server.TransformConfig{}
	if err := yaml.Unmarshal(cfg, tf); err != nil {
		panic(err)
	}

	nc, err := sharserver.ConnectNats("", tst.NatsURL, []nats.Option{nats.MaxReconnects(-1)}, false)
	if err != nil {
		panic(fmt.Errorf("connect nats: %w", err))
	}

	sub, err := nc.Conn.Subscribe("RIZE.>", func(msg *nats.Msg) {
		fmt.Println(msg.Subject)
		if strings.HasSuffix(msg.Subject, "CompleteExecution") {
			tst := &model.TestMessage{}
			err := proto.Unmarshal(msg.Data, tst)
			require.NoError(t, err)
			fmt.Println(tst.WorkflowNumber)
			v := reflect.ValueOf(tst).Elem()
			y := v.FieldByName("unknownFields").Bytes()
			assert.Equal(t, 0, len(y), "Unknown fields detected")
		}
	})
	require.NoError(t, err)
	defer sub.Unsubscribe()

	routing, err := server.New(ctx, nc, tf)
	require.NoError(t, err)
	routing.Start()

	rr, err := server.New(ctx, nc, tf)
	if err != nil {
		panic(err)
	}
	rr.Start()

	// Register a service task
	d := &testSimpleHandlerDef{t: t, finished: make(chan struct{}), trackingReceived: make(chan struct{}, 1)}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	err = cl.RegisterProcessComplete("SimpleProcess", d.processEnd)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	require.NoError(t, err)

	// Launch the workflow
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess", LaunchHeaders: client.LaunchHeaders{"TenantID": "exampleID"}})
	require.NoError(t, err)

	// Listen for service tasks
	go func() {
		err := cl.Listen(ctx)
		require.NoError(t, err)
	}()

	tst.AssertExpectedKVKey(ns, messages.KvTracking, executionId, 20*time.Second, t)

	support.WaitForChan(t, d.finished, 20*time.Second)
	tst.AssertCleanKV(ns, t, 60*time.Second)
	time.Sleep(2 * time.Second)
}

type testSimpleHandlerDef struct {
	t                *testing.T
	finished         chan struct{}
	trackingReceived chan struct{}
}

func (d *testSimpleHandlerDef) integrationSimple(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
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

func (d *testSimpleHandlerDef) processEnd(_ context.Context, vars model.Vars, _ *model.Error, _ model.CancellationState) {
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	processVar, err := vars.GetInt64("processVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), processVar)
	close(d.finished)
}
