package telemetry

/*
import (
	"context"
	"gitlab.com/shar-workflow/shar/client/task"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"os"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/common/namespace"
	"go.opentelemetry.io/otel/trace"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

// TestSimpleTelemetry is a test function that demonstrates the usage of simple telemetry.
func _TestSimpleTelemetry(t *testing.T) {
	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithOpenTelemetry()) // client.Experimental_WithNamespace("fooNS"),

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	sctx := trace.SpanContextFromContext(ctx)

	d := &testSimpleTelemetryHandlerDef{
		t:             t,
		finished:      make(chan struct{}),
		originalSpan:  sctx.SpanID(),
		originalTrace: sctx.TraceID(),
	}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.integrationSimple)
	require.NoError(t, err)
	w :=tst.RegisterExecutionComplete(ctx, t,  d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess")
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
	_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
	require.NoError(t, err)
	support.WaitForChan(t, d.finished, support.DefaultWait)

	tst.AssertCleanKV(namespace.Default, t, 120)
}

type testSimpleTelemetryHandlerDef struct {
	t             *testing.T
	finished      chan struct{}
	originalSpan  trace.SpanID
	originalTrace trace.TraceID
}

func (d *testSimpleTelemetryHandlerDef) integrationSimple(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	sctx := trace.SpanContextFromContext(ctx)
	assert.Equal(d.t, d.originalTrace.String(), sctx.TraceID().String())
	assert.NotEqual(d.t, d.originalSpan.String(), sctx.SpanID().String())
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	localVar, err := vars.GetInt64("localVar")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(42), localVar)
	vars.SetBool("Success", true)
	return vars, nil
}

func (d *testSimpleTelemetryHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	sctx := trace.SpanContextFromContext(ctx)
	assert.Equal(d.t, d.originalTrace.String(), sctx.TraceID().String())
	assert.NotEqual(d.t, d.originalSpan.String(), sctx.SpanID().String())
	close(d.finished)
}
*/
