package intTest

/* temporarily removed until NATS fixes memorystore support for stream sourcing

func TestSimpleTelemetry(t *testing.T) {
	tel := &server.MockExporter{}
	tel.On("ExportSpans", mock.AnythingOfType("*context.valueCtx"), mock.AnythingOfType("[]trace.ReadOnlySpan")).
		Run(func(args mock.Arguments) {
			sp := args.Get(1).([]trace.ReadOnlySpan)
			slog.Debug(fmt.Sprintf("###%v", sp[0].Name()))
		}).Times(6).Return(nil)

	tst := &support.Integration{WithTelemetrySpanExporter: tel}
	tst.Setup(t, nil, nil)
	tst.WithTrace = true
	defer tst.Teardown()

	d := &testTelSimpleHandlerDef{t: t, finished: make(chan struct{})}

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(100))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)
	defer cl.Shutdown()

	// Register a service task
	_, err = integration_support.RegisterTaskYamlFile(ctx, cl, "telemetry_simple_test_SimpleProcess.yaml", d.integrationSimple)
	require.NoError(t, err)

	w :=tst.RegisterExecutionComplete(ctx, t,  d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess")
defer w.Close(t, "")

	// Load BPMN workflow
	b, err := os.ReadFile("../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, "SimpleWorkflowTest", b)
	require.NoError(t, err)

	// Launch the workflow
	_, _, err = cl.LaunchProcess(ctx, "SimpleProcess", model.NewVars())
	require.NoError(t, err)

	// Listen for service tasks
	go func() {
		err := cl.Listen(ctx)
		require.NoError(t, err)
	}()
	support.WaitForChan(t, d.finished, support.DefaultWait)
	tel.AssertExpectations(t)
	tst.AssertCleanKV()
}

type testTelSimpleHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testTelSimpleHandlerDef) integrationSimple(_ context.Context, _ client.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	assert.Equal(d.t, int64(32768), vars["carried"].(int))
	vars.SetBool("Success", true)
	return vars, nil
}

func (d *testTelSimpleHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	close(d.finished)
}
*/
