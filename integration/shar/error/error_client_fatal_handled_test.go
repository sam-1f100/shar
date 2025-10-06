package error

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/messages"
	"google.golang.org/protobuf/proto"

	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/model"
)

type processCompletion struct {
	vars model.Vars
}

type bpmnDetails struct {
	processId string
	bpmnFile  string
	wfName    string
}

type executionParams struct {
	startVars        model.Vars
	expectingFailure bool
}

func TestFatalErrorPersistedWithPauseHandlingStrategy(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	execParams := []executionParams{
		{startVars: model.NewVars(), expectingFailure: true},
		{startVars: model.NewVars(), expectingFailure: true},
		{startVars: model.NewVars(), expectingFailure: true},
	}

	fatalErrorHandlerDef := fatalErrorHandledHandlerDef{test: t, fatalErr: make(chan *model.FatalError)}
	wfName := "TestHandleFatalError"
	workflowId, executionIds, _, tidyExecutionComplete := runExecutions(ctx, fatalErrorHandlerDef, cl, ns, execParams, bpmnDetails{
		processId: "SimpleProcess",
		bpmnFile:  "../../../testdata/simple-workflow.bpmn",
		wfName:    wfName,
	}, map[string]task.ServiceFn{"../simple/simple_test.yaml": willPanicAndCauseWorkflowFatalError})
	defer tidyExecutionComplete()

	assert.Eventually(t, func() bool {
		fatalErrors, err := cl.GetFatalErrors(ctx, wfName, workflowId, "", "")
		require.NoError(t, err)
		return len(fatalErrors) == len(executionIds)
	}, 3*time.Second, 100*time.Millisecond)

	for _, executionId := range executionIds {
		assert.Eventually(t, func() bool {
			fatalErrors, err := cl.GetFatalErrors(ctx, wfName, workflowId, executionId, "")
			require.NoError(t, err)
			return len(fatalErrors) == 1 && fatalErrors[0].WorkflowState.ExecutionId == executionId
		}, 3*time.Second, 100*time.Millisecond)
	}

	assert.Eventually(t, func() bool {
		fatalErrors, err := cl.GetFatalErrors(ctx, wfName, workflowId, "*", "*")
		require.NoError(t, err)
		return len(fatalErrors) == len(executionIds)
	}, 3*time.Second, 100*time.Millisecond)
}

func getWorkflowIdFrom(t *testing.T, ctx context.Context, cl *client.Client, name string) string {
	versions, err := cl.GetWorkflowVersions(ctx, name)
	require.NoError(t, err)
	require.Len(t, versions, 1) //should only be 1 version
	latestVersion := versions[len(versions)-1]
	return latestVersion.Id
}

func TestRetryFatalErroredProcess(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	pId1 := int64(1)
	pId2 := int64(2)

	newVars1 := model.NewVars()
	newVars1.SetBool("blowUp", false)
	newVars1.SetInt64("pId", int64(pId1))

	newVars2 := model.NewVars()
	newVars2.SetBool("blowUp", true)
	newVars2.SetInt64("pId", int64(pId2))

	execParams := []executionParams{
		{startVars: newVars1, expectingFailure: false},
		{startVars: newVars2, expectingFailure: true},
	}

	fatalErrorHandlerDef := fatalErrorHandledHandlerDef{test: t, fatalErr: make(chan *model.FatalError)}
	wfName := "TestHandleFatalError"
	workflowId, executionIds, completionChan, tidyExecutionComplete := runExecutions(ctx, fatalErrorHandlerDef, cl, ns, execParams, bpmnDetails{
		processId: "SimpleProcess",
		bpmnFile:  "../../../testdata/simple-workflow.bpmn",
		wfName:    wfName,
	}, map[string]task.ServiceFn{"../simple/simple_test.yaml": willConditionallyPanicDependingOnVar})
	defer tidyExecutionComplete()

	assert.Eventually(t, func() bool {
		successExecutionId := executionIds[0]
		fatalErrors, err := cl.GetFatalErrors(ctx, wfName, workflowId, successExecutionId, "")
		require.NoError(t, err)
		return len(fatalErrors) == 0
	}, 3*time.Second, 100*time.Millisecond)

	var fatalErrors []*model.FatalError
	failedExecutionId := executionIds[1]
	require.Eventually(t, func() bool {
		fatalErrors, err = cl.GetFatalErrors(ctx, wfName, workflowId, failedExecutionId, "")
		require.NoError(t, err)
		return len(fatalErrors) == 1 && fatalErrors[0].WorkflowState.ExecutionId == failedExecutionId
	}, 3*time.Second, 100*time.Millisecond)

	//attempt the retry here!!!
	wfState := fatalErrors[0].WorkflowState

	decodedVars := model.NewVars()
	err = decodedVars.Decode(ctx, wfState.Vars)
	require.NoError(t, err)

	decodedVars.SetBool("blowUp", false)
	encodedVars, err := decodedVars.Encode(ctx)
	require.NoError(t, err)

	err = cl.Retry(ctx, wfState.ProcessInstanceId, wfState.ElementId, encodedVars)
	require.NoError(t, err)

	//assert receipt of completion msg for both original and retried executions
	support.WaitForChan(t, completionChan, time.Second*20, func(ele processCompletion) {
		pId, err := ele.vars.GetInt64("pId")
		assert.NoError(t, err)
		assert.Equal(t, pId1, pId)
	})

	support.WaitForChan(t, completionChan, time.Second*20, func(ele processCompletion) {
		pId, err := ele.vars.GetInt64("pId")
		assert.NoError(t, err)
		assert.Equal(t, pId2, pId)
	})

	//assert non existence of FatalError
	assert.Eventually(t, func() bool {
		fatalErrors, err := cl.GetFatalErrors(ctx, wfName, workflowId, failedExecutionId, "")
		require.NoError(t, err)
		return len(fatalErrors) == 0
	}, 3*time.Second, 100*time.Millisecond)
}

func TestFatalErrorPersistedWhenRetriesAreExhaustedAndErrorActionIsPause(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx := context.Background()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	d := fatalErrorHandledHandlerDef{test: t, fatalErr: make(chan *model.FatalError)}

	// Register service tasks
	_, err = support.RegisterTaskYamlFile(ctx, cl, "../simple/simple_test_pause_on_retry_exhausted.yaml", d.willResultInRetryExhaustion)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)
	wfName := "TestHandleFatalError"
	if _, err := cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: wfName, WorkflowBPMN: b}); err != nil {
		panic(err)
	}

	processID := "SimpleProcess"
	cl.RegisterFatalErrorListener(processID, func(ctx context.Context, msg jetstream.Msg) error {
		fatalError := &model.FatalError{}
		if err := proto.Unmarshal(msg.Data(), fatalError); err != nil {
			return fmt.Errorf("proto unmarshal error: %w", err)
		}

		d.fatalErr <- fatalError
		return nil
	})

	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(t, err)

	// Launch the workflow
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processID, Vars: model.NewVars()})
	require.NoError(t, err)

	workflowId := getWorkflowIdFrom(t, ctx, cl, wfName)

	// wait for the fatal err to appear
	support.WaitForChan(t, d.fatalErr, support.DefaultWait, func(ele *model.FatalError) {
		require.Equal(t, executionId, ele.WorkflowState.ExecutionId)
	})

	expectedFatalErrorKey := fmt.Sprintf("%s.%s.%s.>", wfName, workflowId, executionId)
	tst.AssertExpectedKVKey(ns, messages.KvFatalError, expectedFatalErrorKey, support.DefaultWait, t)
}

type bpmnParams struct {
	bpmnDetails          bpmnDetails
	svcTasks             map[string]task.ServiceFn
	execParams           []executionParams
	getExpectedFatalErrs func(ctx context.Context, cl *client.Client, wfName string, workflowId string, executionIds []string) []*model.FatalError
	fatalErrorHandlerDef fatalErrorHandledHandlerDef
}

func TestRetryFatalErroredProcessFromPriorElement(t *testing.T) {
	const value1VarName = "value1"
	const value2VarName = "value2"
	const val11VarName = "val11"
	const val12VarName = "val12"

	t.Parallel()
	pId1 := int64(1)
	pId2 := int64(2)

	runFatallyErroringProcessesFn := func(ctx context.Context, ns string, cl *client.Client, bpmP bpmnParams) (chan processCompletion, string, []*model.FatalError, func()) { // run executions
		wfName := bpmP.bpmnDetails.wfName

		workflowId, executionIds, completionChan, tidyExecutionComplete := runExecutions(ctx, bpmP.fatalErrorHandlerDef, cl, ns, bpmP.execParams, bpmP.bpmnDetails, bpmP.svcTasks)

		fatalErrors := bpmP.getExpectedFatalErrs(ctx, cl, wfName, workflowId, executionIds)

		return completionChan, wfName, fatalErrors, tidyExecutionComplete
	}

	type retryParams struct {
		processInstanceId string
		elementId         string
		vars              []byte
		priorElementId    string
	}

	retryFatallyErroredProcessFn := func(ctx context.Context, cl *client.Client, fatalErrors []*model.FatalError, buildRetryParamsFn func(context.Context, []*model.FatalError) []retryParams, assertExpectedEerrorFn func(err error)) { //retry failures
		//attempt the retry here!!!
		rParams := buildRetryParamsFn(ctx, fatalErrors)

		for _, params := range rParams {
			err := cl.RetryFromPriorElement(ctx, params.processInstanceId, params.elementId, params.vars, params.priorElementId)
			assertExpectedEerrorFn(err)
		}
	}

	assertExpectedRetryResult := func(ctx context.Context, ts *testing.T, cl *client.Client, ns string, wfName string, completionChan chan processCompletion, processCompletionAssertions []func(e processCompletion)) { //assert expected retry result
		//assert receipt of completion msg for both original and retried executions

		for _, processCompletionAssertion := range processCompletionAssertions {
			support.WaitForChan(t, completionChan, time.Second*20, processCompletionAssertion)
		}

		//assert non existence of FatalError
		assert.Eventually(ts, func() bool {
			fatalErrors, err := cl.GetFatalErrors(ctx, wfName, "", "", "")
			require.NoError(t, err)
			return len(fatalErrors) == 0
		}, 3*time.Second, 100*time.Millisecond)

		tst.AssertCleanKV(ns, ts, 60*time.Second)
	}

	bpmParamsFn := func(fatalErrHandlerDef fatalErrorHandledHandlerDef) bpmnParams {
		execParams := buildExecutionParams(pId1, pId2, "stage3")
		return bpmnParams{
			bpmnDetails: bpmnDetails{
				processId: "Process_0ljss15",
				bpmnFile:  "../../../testdata/gateway-exclusive-out-and-in-test-retry-from.bpmn",
				wfName:    "ExclusiveGatewayRetry",
			},
			svcTasks: map[string]task.ServiceFn{
				"../gateway/gateway_test_stage0.yaml": fatalErrHandlerDef.excStage0,
				"../gateway/gateway_test_stage1.yaml": fatalErrHandlerDef.excStage1,
				"../gateway/gateway_test_stage2.yaml": fatalErrHandlerDef.excStage2,
				"../gateway/gateway_test_stage3.yaml": fatalErrHandlerDef.excStage3,
			},
			execParams: execParams,
			getExpectedFatalErrs: func(ctx context.Context, cl *client.Client, wfName string, workflowId string, executionIds []string) []*model.FatalError {
				fatalErrors := make([]*model.FatalError, 0)
				require.Eventually(t, func() bool {
					successExecutionId := executionIds[0]
					fErrs, err := cl.GetFatalErrors(ctx, wfName, workflowId, successExecutionId, "")
					require.NoError(t, err)
					fatalErrors = append(fatalErrors, fErrs...)
					return len(fErrs) == 0
				}, 3*time.Second, 100*time.Millisecond)

				require.Eventually(t, func() bool {
					failedExecutionId := executionIds[1]
					fErrs, err := cl.GetFatalErrors(ctx, wfName, workflowId, failedExecutionId, "")
					require.NoError(t, err)
					fatalErrors = append(fatalErrors, fErrs...)
					return len(fErrs) == 1 && fatalErrors[0].WorkflowState.ExecutionId == failedExecutionId
				}, 3*time.Second, 100*time.Millisecond)
				return fatalErrors
			},
			fatalErrorHandlerDef: fatalErrHandlerDef,
		}
	}

	completionAssertions := []func(e processCompletion){
		func(ele processCompletion) {
			pId, err := ele.vars.GetInt64("pId")
			assert.NoError(t, err)
			assert.Equal(t, pId1, pId)
			//assert vals from stage 2
			value1, err := ele.vars.GetInt64(value1VarName)
			assert.NoError(t, err)
			assert.Equal(t, int64(11), value1)
			value2, err := ele.vars.GetInt64(value2VarName)
			assert.NoError(t, err)
			assert.Equal(t, int64(22), value2)
		},
		func(ele processCompletion) {
			pId, err := ele.vars.GetInt64("pId")
			assert.NoError(t, err)
			assert.Equal(t, pId2, pId)
			//assert vals from stage 1
			value1, err := ele.vars.GetInt64(value1VarName)
			assert.NoError(t, err)
			assert.Equal(t, int64(1), value1)
			value2, err := ele.vars.GetInt64(value2VarName)
			assert.NoError(t, err)
			assert.Equal(t, int64(2), value2)
		},
	}

	scenarios := map[string]struct {
		buildBpmnParams             func(fatalErrorHandledHandlerDef) bpmnParams
		buildRetryParams            func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams
		assertExpectedRetryErr      func(err error)
		expectRetrySuccess          bool
		processCompletionAssertions []func(e processCompletion)
	}{
		"successfully retries fatally errored process from prior element": {
			buildBpmnParams: bpmParamsFn,
			buildRetryParams: func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState

				decodedVars := model.NewVars()
				err := decodedVars.Decode(ctx, wfState.Vars)
				require.NoError(t, err)

				decodedVars.SetStrings(svcTasksToFailKey, []string{})
				encodedVars, err := decodedVars.Encode(ctx)
				require.NoError(t, err)

				return []retryParams{{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: encodedVars, priorElementId: "Activity_1vtux4u"}} //stage 0 outside gateway
			},
			assertExpectedRetryErr:      func(err error) { assert.NoError(t, err) },
			expectRetrySuccess:          true,
			processCompletionAssertions: completionAssertions,
		},
		"errors when there is no fatal error found for element": {
			buildBpmnParams: bpmParamsFn,
			buildRetryParams: func(_ context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState
				elementId := "invalidElementId"
				return []retryParams{{processInstanceId: wfState.ProcessInstanceId, elementId: elementId, vars: wfState.Vars, priorElementId: "Activity_1vtux4u"}}
			},
			assertExpectedRetryErr:      func(err error) { assert.ErrorContains(t, err, "unable to find fatal errored workflow to retry") },
			expectRetrySuccess:          false,
			processCompletionAssertions: completionAssertions,
		},
		"errors when attempting to retry from a non executed element": {
			buildBpmnParams: bpmParamsFn,
			buildRetryParams: func(_ context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState
				invalidPriorElement := "Event_0gzaaxbzz"
				return []retryParams{{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: wfState.Vars, priorElementId: invalidPriorElement}}
			},
			assertExpectedRetryErr:      func(err error) { assert.ErrorContains(t, err, "cannot find prior element to retry") },
			expectRetrySuccess:          false,
			processCompletionAssertions: completionAssertions,
		},
		"successfully retries fatally errored process from element within gateway": {
			buildBpmnParams: bpmParamsFn,
			buildRetryParams: func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState

				decodedVars := model.NewVars()
				err := decodedVars.Decode(ctx, wfState.Vars)
				require.NoError(t, err)

				decodedVars.SetStrings(svcTasksToFailKey, []string{})
				encodedVars, err := decodedVars.Encode(ctx)
				require.NoError(t, err)

				return []retryParams{{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: encodedVars,
					priorElementId: "Activity_1kkc3w4"}} //stage 1 on branch of gateway
			},
			assertExpectedRetryErr:      func(err error) { assert.NoError(t, err) },
			expectRetrySuccess:          true,
			processCompletionAssertions: completionAssertions,
		},
		"successfully retries fatally errored process from within an element within a nested gateway": {
			buildBpmnParams: func(def fatalErrorHandledHandlerDef) bpmnParams {
				return bpmnParams{
					bpmnDetails: bpmnDetails{
						processId: "Process_0ljss15",
						bpmnFile:  "../../../testdata/gateway-multi-exclusive-out-and-in-test.bpmn",
						wfName:    "MultiExclusiveNestedGateway",
					},
					svcTasks: map[string]task.ServiceFn{
						"../gateway/nested_gateway_test_stage1.yaml":  def.nestedStage1,
						"../gateway/nested_gateway_test_stage11.yaml": def.nestedStage11,
						"../gateway/nested_gateway_test_stage2.yaml":  def.nestedStage2,
						"../gateway/nested_gateway_test_stage12.yaml": def.nestedStage12,
						"../gateway/nested_gateway_test_stage3.yaml":  def.nestedStage3,
					},
					execParams: []executionParams{{
						startVars:        startVarsFrom(t, map[string]any{"takeBranch": true, "takeSubBranch": true, "svcTasksToFail": []string{"stage11"}}),
						expectingFailure: true,
					}},
					getExpectedFatalErrs: func(ctx context.Context, cl *client.Client, wfName string, workflowId string, executionIds []string) []*model.FatalError {
						fatalErrors := make([]*model.FatalError, 0)
						require.Eventually(t, func() bool {
							failedExecId := executionIds[0]
							fErrs, err := cl.GetFatalErrors(ctx, wfName, workflowId, failedExecId, "")
							require.NoError(t, err)
							fatalErrors = append(fatalErrors, fErrs...)
							return len(fErrs) == 1
						}, 3*time.Second, 100*time.Millisecond)
						return fatalErrors
					},
					fatalErrorHandlerDef: def,
				}
			},
			buildRetryParams: func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState

				decodedVars := model.NewVars()
				err := decodedVars.Decode(ctx, wfState.Vars)
				require.NoError(t, err)

				decodedVars.SetStrings(svcTasksToFailKey, []string{})
				encodedVars, err := decodedVars.Encode(ctx)
				require.NoError(t, err)

				return []retryParams{{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: encodedVars,
					priorElementId: "Activity_04xle61"}} //stage 11 on branch of nested gateway
			},
			assertExpectedRetryErr: func(err error) { assert.NoError(t, err) },
			expectRetrySuccess:     true,
			processCompletionAssertions: []func(e processCompletion){
				func(e processCompletion) {
					value1, err := e.vars.GetInt64(value1VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(1), value1)

					val11, err := e.vars.GetInt64(val11VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(11), val11)
				},
			},
		},
		"successfully retries fatally errored process from within 2 elements within a nested parallel gateway": {
			buildBpmnParams: func(def fatalErrorHandledHandlerDef) bpmnParams {
				return bpmnParams{
					bpmnDetails: bpmnDetails{
						processId: "Process_0ljss15",
						bpmnFile:  "../../../testdata/gateway-nested-exclusive-parallel-test.bpmn",
						wfName:    "NestedExclusiveParallelNestedGateway",
					},
					svcTasks: map[string]task.ServiceFn{
						"../gateway/nested_gateway_test_stage0.yaml":  def.nestedStage0,
						"../gateway/nested_gateway_test_stage1.yaml":  def.nestedStage1,
						"../gateway/nested_gateway_test_stage11.yaml": def.nestedStage11,
						"../gateway/nested_gateway_test_stage2.yaml":  def.nestedStage2,
						"../gateway/nested_gateway_test_stage12.yaml": def.nestedStage12,
						"../gateway/nested_gateway_test_stage3.yaml":  def.nestedStage3,
					},
					execParams: []executionParams{{
						startVars:        startVarsFrom(t, map[string]any{"svcTasksToFail": []string{"stage11", "stage12"}}),
						expectingFailure: true,
					}},
					getExpectedFatalErrs: func(ctx context.Context, cl *client.Client, wfName string, workflowId string, executionIds []string) []*model.FatalError {
						fatalErrors := make([]*model.FatalError, 0)
						require.Eventually(t, func() bool {
							failedExecId := executionIds[0]
							fErrs, err := cl.GetFatalErrors(ctx, wfName, workflowId, failedExecId, "")
							require.NoError(t, err)
							fatalErrors = append(fatalErrors, fErrs...)
							return len(fErrs) == 2
						}, 3*time.Second, 100*time.Millisecond)
						return fatalErrors
					},
					fatalErrorHandlerDef: def,
				}
			},
			buildRetryParams: func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams {
				wfState := fatalErrors[0].WorkflowState

				decodedVars := model.NewVars()
				err := decodedVars.Decode(ctx, wfState.Vars)
				require.NoError(t, err)

				decodedVars.SetStrings(svcTasksToFailKey, []string{})
				encodedVars, err := decodedVars.Encode(ctx)
				require.NoError(t, err)

				wfState2 := fatalErrors[1].WorkflowState

				decodedVars2 := model.NewVars()
				err = decodedVars2.Decode(ctx, wfState2.Vars)
				require.NoError(t, err)

				decodedVars2.SetStrings(svcTasksToFailKey, []string{})
				encodedVars2, err := decodedVars2.Encode(ctx)
				require.NoError(t, err)

				return []retryParams{
					{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: encodedVars, priorElementId: "Activity_04xle61"},    //stage 11 on branch of nested gateway
					{processInstanceId: wfState2.ProcessInstanceId, elementId: wfState2.ElementId, vars: encodedVars2, priorElementId: "Activity_0baxcnj"}, //stage 12 on branch of nested gateway
				}
			},
			assertExpectedRetryErr: func(err error) { assert.NoError(t, err) },
			expectRetrySuccess:     true,
			processCompletionAssertions: []func(e processCompletion){
				func(e processCompletion) {
					value1, err := e.vars.GetInt64(value1VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(1), value1)

					val11, err := e.vars.GetInt64(val11VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(11), val11)

					val12, err := e.vars.GetInt64(val12VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(12), val12)
				},
			},
		},
		"successfully retries fatally errored process from outside failed gateway element": {
			buildBpmnParams: func(def fatalErrorHandledHandlerDef) bpmnParams {
				return bpmnParams{
					bpmnDetails: bpmnDetails{
						processId: "Process_0ljss15",
						bpmnFile:  "../../../testdata/gateway-nested-exclusive-parallel-test.bpmn",
						wfName:    "NestedExclusiveParallelNestedGateway",
					},
					svcTasks: map[string]task.ServiceFn{
						"../gateway/nested_gateway_test_stage0.yaml":  def.nestedStage0,
						"../gateway/nested_gateway_test_stage1.yaml":  def.nestedStage1,
						"../gateway/nested_gateway_test_stage11.yaml": def.nestedStage11,
						"../gateway/nested_gateway_test_stage2.yaml":  def.nestedStage2,
						"../gateway/nested_gateway_test_stage12.yaml": def.nestedStage12,
						"../gateway/nested_gateway_test_stage3.yaml":  def.nestedStage3,
					},
					execParams: []executionParams{{
						startVars:        startVarsFrom(t, map[string]any{"svcTasksToFail": []string{"stage11"}}),
						expectingFailure: true,
					}},
					getExpectedFatalErrs: func(ctx context.Context, cl *client.Client, wfName string, workflowId string, executionIds []string) []*model.FatalError {
						fatalErrors := make([]*model.FatalError, 0)
						require.Eventually(t, func() bool {
							failedExecId := executionIds[0]
							fErrs, err := cl.GetFatalErrors(ctx, wfName, workflowId, failedExecId, "")
							require.NoError(t, err)
							fatalErrors = append(fatalErrors, fErrs...)
							return len(fErrs) == 1
						}, 3*time.Second, 100*time.Millisecond)
						return fatalErrors
					},
					fatalErrorHandlerDef: def,
				}
			},
			buildRetryParams: func(ctx context.Context, fatalErrors []*model.FatalError) []retryParams {
				//avoid race condition where late arriving 2nd branch of a parallel gateway
				//recreates an entry in the gateway KV after it has been cleaned up by the retry function
				time.Sleep(50 * time.Millisecond)
				wfState := fatalErrors[0].WorkflowState

				decodedVars := model.NewVars()
				err := decodedVars.Decode(ctx, wfState.Vars)
				require.NoError(t, err)

				decodedVars.SetStrings(svcTasksToFailKey, []string{})
				decodedVars.SetBool("takeBranch", false)

				encodedVars, err := decodedVars.Encode(ctx)
				require.NoError(t, err)

				return []retryParams{
					{processInstanceId: wfState.ProcessInstanceId, elementId: wfState.ElementId, vars: encodedVars, priorElementId: "Activity_14mgadm"}, //stage 0
				}
			},
			assertExpectedRetryErr: func(err error) { assert.NoError(t, err) },
			expectRetrySuccess:     true,
			processCompletionAssertions: []func(e processCompletion){
				func(e processCompletion) {
					value2, err := e.vars.GetInt64(value2VarName)
					assert.NoError(t, err)
					assert.Equal(t, int64(2), value2)

					_, err = e.vars.GetInt64(value1VarName)
					assert.Error(t, err, "workflow var %s not present:", value1VarName)

					_, err = e.vars.GetInt64(val11VarName)
					assert.Error(t, err, "workflow var %s not present:", val11VarName)

					_, err = e.vars.GetInt64(val12VarName)
					assert.Error(t, err, "workflow var %s not present:", val12VarName)
				},
			},
		},
		//TODO test case for parallel gateway failure and a retry on a different branch (probably should detect and prevent this...)
		//TODO this should probably also be exercised with inclusive gateways where we retry from a branch that is not taken
		//^ both these cases should result in validation failures
		// need to have an awareness of what branch a failure is on and whether the retry point is on a different, successful branch
		// should we validate against this or leave it up to the user to understand this is a pointless retry attempt???

		//TODO retry from an element outside of a gateway with failed svc task
		//need to ensure the old gateway KV entry is cleaned up - should be picked up by assert clean KV
	}
	for name, testParams := range scenarios {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Create a starting context
			ctx, span := tst.CreateContext(context.Background(), t)
			defer span.End()

			// Dial shar
			ns := ksuid.New().String()
			cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
			err := cl.Dial(ctx, tst.NatsURL)
			require.NoError(t, err)

			fatalErrorHandlerDef := fatalErrorHandledHandlerDef{test: t, fatalErr: make(chan *model.FatalError)}

			completionChan, wfName, fatalErrors, tidyExecutionComplete := runFatallyErroringProcessesFn(ctx, ns, cl, testParams.buildBpmnParams(fatalErrorHandlerDef))
			defer tidyExecutionComplete()

			retryFatallyErroredProcessFn(ctx, cl, fatalErrors, testParams.buildRetryParams, testParams.assertExpectedRetryErr)
			if testParams.expectRetrySuccess {
				assertExpectedRetryResult(ctx, t, cl, ns, wfName, completionChan, testParams.processCompletionAssertions)
			}
		})
	}

}

const svcTasksToFailKey = "svcTasksToFail"
const pIdKey = "pId"

func startVarsFrom(t *testing.T, varsMap map[string]any) model.Vars {
	vars, err := model.NewVarsFromMap(varsMap)
	require.NoError(t, err)
	return vars
}

func buildExecutionParams(pId1 int64, pId2 int64, serviceTasksToFail ...string) []executionParams {
	newVars1 := model.NewVars()
	newVars1.SetStrings(svcTasksToFailKey, []string{})
	newVars1.SetInt64(pIdKey, int64(pId1))

	newVars2 := model.NewVars()
	newVars2.SetStrings(svcTasksToFailKey, serviceTasksToFail)
	newVars2.SetInt64(pIdKey, int64(pId2))

	execParams := []executionParams{
		{startVars: newVars1, expectingFailure: false},
		{startVars: newVars2, expectingFailure: true},
	}
	return execParams
}

func runExecutions(ctx context.Context, fatalErrHandlerDef fatalErrorHandledHandlerDef, cl *client.Client, ns string, executionParams []executionParams, bpmnDetails bpmnDetails, svcTasks map[string]task.ServiceFn) (string, []string, chan processCompletion, func()) {
	var err error
	// Register service tasks
	for svcTaskSpecFile, svcTaskFn := range svcTasks {
		_, err = support.RegisterTaskYamlFile(ctx, cl, svcTaskSpecFile, svcTaskFn)
		require.NoError(fatalErrHandlerDef.test, err)
	}
	processId := bpmnDetails.processId

	processCompletionChannel := make(chan processCompletion)

	// A hook to watch for completion
	w := tst.RegisterExecutionComplete(ctx, fatalErrHandlerDef.test, func(state *model.WorkflowState, vars model.Vars) error {
		processCompletionChannel <- processCompletion{vars}
		return nil
	}, watch.WithNamespace(ns), watch.WithProcessID(processId))
	tidyExecuteComplete := func() {
		w.Close(fatalErrHandlerDef.test, "")
	}

	require.NoError(fatalErrHandlerDef.test, err)

	cl.RegisterFatalErrorListener(processId, func(ctx context.Context, msg jetstream.Msg) error {
		fatalError := &model.FatalError{}
		if err := proto.Unmarshal(msg.Data(), fatalError); err != nil {
			return fmt.Errorf("proto unmarshal error: %w", err)
		}
		fatalErrHandlerDef.fatalErr <- fatalError
		return nil
	})

	// Load BPMN workflow
	b, err := os.ReadFile(bpmnDetails.bpmnFile)
	require.NoError(fatalErrHandlerDef.test, err)
	wfName := bpmnDetails.wfName
	if _, err := cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: wfName, WorkflowBPMN: b}); err != nil {
		panic(err)
	}
	workflowId := getWorkflowIdFrom(fatalErrHandlerDef.test, ctx, cl, bpmnDetails.wfName)

	executionIds := make([]string, 0, len(executionParams))
	// Listen for service tasks
	err = cl.Listen(ctx)
	require.NoError(fatalErrHandlerDef.test, err)

	for _, executionParam := range executionParams {
		// Launch the workflow
		executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: processId, Vars: executionParam.startVars})
		require.NoError(fatalErrHandlerDef.test, err)

		executionIds = append(executionIds, executionId)

		if executionParam.expectingFailure {
			support.WaitForChan(fatalErrHandlerDef.test, fatalErrHandlerDef.fatalErr, support.DefaultWait, func(fatalErr *model.FatalError) {
				slog.Info("%%%", "executionId", executionId, "fatalErr.WorkflowState.ExecutionId", fatalErr.WorkflowState.ExecutionId)
				require.Equal(fatalErrHandlerDef.test, executionId, fatalErr.WorkflowState.ExecutionId)
			})

			expectedFatalErrorKey := fmt.Sprintf("%s.%s.%s.>", bpmnDetails.wfName, workflowId, executionId)
			tst.AssertExpectedKVKey(ns, messages.KvFatalError, expectedFatalErrorKey, support.DefaultWait, fatalErrHandlerDef.test)
		}
	}
	return workflowId, executionIds, processCompletionChannel, tidyExecuteComplete
}

func willPanicAndCauseWorkflowFatalError(_ context.Context, _ task.JobClient, v model.Vars) (model.Vars, error) {
	//panic and cause a WorkflowFatalError
	if true {
		panic(fmt.Errorf("BOOM, cause an ErrWorkflowFatal to be thrown"))
	}
	retVars := model.NewVars()
	retVars.SetBool("success", true)
	retVars.SetInt64("myVar", 69) // nolint:ireturn
	return retVars, nil
}

type fatalErrorHandledHandlerDef struct {
	test     *testing.T
	fatalErr chan *model.FatalError
}

func (d *fatalErrorHandledHandlerDef) willResultInRetryExhaustion(ctx context.Context, jobClient task.JobClient, vars model.Vars) (model.Vars, error) {
	return nil, fmt.Errorf("test error: %w", errors.New("I will cause retry exhaustion"))
}

func willConditionallyPanicDependingOnVar(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	slog.Info("in willConditionallyPanicDependingOnVar", "vars", vars)
	blowUp, _ := vars.GetBool("blowUp")
	if blowUp {
		panic(fmt.Errorf("BLOW UP, cause an ErrWorkflowFatal to be thrown"))
	}

	return vars, nil
}

func (d *fatalErrorHandledHandlerDef) excStage0(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Stage 0")
	newVars := model.NewVars()
	pId, err := vars.GetInt64("pId")
	require.NoError(d.test, err)
	newVars.SetBool("takeBranch", pId%2 == 0)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) excStage1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Stage 1")

	d.maybePanic(vars, "stage1")

	newVars := model.NewVars()
	newVars.SetInt64("value1", 1)
	newVars.SetInt64("value2", 2)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) excStage2(_ context.Context, _ task.JobClient, _ model.Vars) (model.Vars, error) {
	fmt.Println("Stage 2")
	newVars := model.NewVars()
	newVars.SetInt64("value1", 11)
	newVars.SetInt64("value2", 22)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) excStage3(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Stage 3")

	d.maybePanic(vars, "stage3")

	newVars := model.NewVars()
	newVars.SetInt64("value3", 3)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) maybePanic(vars model.Vars, svcTaskName string) {
	svcTasksToFail, err := vars.GetStrings(svcTasksToFailKey)
	assert.NoError(d.test, err)

	if slices.Index(svcTasksToFail, svcTaskName) > -1 {
		panic(fmt.Errorf("fail this service task with fatal err"))
	}
}

func (d *fatalErrorHandledHandlerDef) nestedStage0(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 0")
	return vars, nil
}

func (d *fatalErrorHandledHandlerDef) nestedStage1(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 1")

	d.maybePanic(vars, "stage1")

	newVars := model.NewVars()
	newVars.SetInt64("value1", 1)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) nestedStage11(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 11")

	d.maybePanic(vars, "stage11")

	newVars := model.NewVars()
	newVars.SetInt64("val11", 11)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) nestedStage2(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 2")

	d.maybePanic(vars, "stage2")

	newVars := model.NewVars()
	newVars.SetInt64("value2", 2)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) nestedStage12(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 12")

	d.maybePanic(vars, "stage12")

	newVars := model.NewVars()
	newVars.SetInt64("val12", 12)
	return newVars, nil
}

func (d *fatalErrorHandledHandlerDef) nestedStage3(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Nested Stage 3")

	d.maybePanic(vars, "stage3")

	return vars, nil
}
