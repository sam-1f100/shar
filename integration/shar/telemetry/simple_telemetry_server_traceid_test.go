package telemetry

import (
	"context"
	"crypto/rand"
	"os"
	"testing"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/namespace"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
	"go.opentelemetry.io/otel/trace"
)

func TestSimpleTelemetryServerTrace(t *testing.T) {
	testCases := map[string]struct {
		initCtx func(*testing.T) (context.Context, string)
	}{
		"traceId initialised": {
			initCtx: func(t *testing.T) (context.Context, string) {
				ctx, span := tst.CreateContext(context.Background(), t)
				expTraceId := span.Span.SpanContext().TraceID().String()
				return ctx, expTraceId
			},
		},
		"traceId passed in by caller": {
			initCtx: func(t *testing.T) (context.Context, string) {
				traceID := trace.TraceID{}
				_, err1 := rand.Read(traceID[:])
				require.NoError(t, err1)

				spanID := trace.SpanID{}
				_, err2 := rand.Read(spanID[:])
				require.NoError(t, err2)

				spanContext := trace.NewSpanContext(trace.SpanContextConfig{
					TraceID:    traceID,
					SpanID:     spanID,
					TraceFlags: trace.FlagsSampled,
				})

				ctx := trace.ContextWithRemoteSpanContext(
					context.Background(),
					spanContext,
				)
				expectedTraceId := spanContext.TraceID().String()

				ctx, _ = tst.CreateContext(ctx, t)
				return ctx, expectedTraceId
			},
		},
	}

	for name, testCaseParams := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, expectedTraceId := testCaseParams.initCtx(t)
			runTraceTest(t, ctx, expectedTraceId)
		})
	}
}

func runTraceTest(t *testing.T, ctx context.Context, expectedTraceId string) {
	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns), client.WithOpenTelemetry()) // client.Experimental_WithNamespace("fooNS"),

	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Register a service task
	d := &testSimpleTelemetrySvrTraceHandlerDef{t: t, finished: make(chan struct{})}

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_test.yaml", d.assertTraceIdSvcTask(expectedTraceId))
	require.NoError(t, err)
	err = cl.RegisterProcessComplete("SimpleProcess", d.assertTraceIdProcessEndFn(expectedTraceId))
	require.NoError(t, err)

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

type testSimpleTelemetrySvrTraceHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testSimpleTelemetrySvrTraceHandlerDef) assertTraceIdSvcTask(expectedTraceId string) task.ServiceFn {
	return func(ctx context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
		sc := trace.SpanContextFromContext(ctx)
		assert.True(d.t, sc.IsValid(), "Invalid span context")
		assert.Equal(d.t, expectedTraceId, sc.TraceID().String(), "unexpected trace ID")

		vars.SetBool("Success", true)
		return vars, nil
	}

}

func (d *testSimpleTelemetrySvrTraceHandlerDef) assertTraceIdProcessEndFn(expectedTraceId string) task.ProcessTerminateFn {
	return func(ctx context.Context, vars model.Vars, _ *model.Error, _ model.CancellationState) {
		sc := trace.SpanContextFromContext(ctx)
		assert.True(d.t, sc.IsValid(), "Invalid span context")

		assert.Equal(d.t, expectedTraceId, sc.TraceID().String(), "unexpected trace ID")
		close(d.finished)
	}
}
