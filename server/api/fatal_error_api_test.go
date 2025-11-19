package api

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/internal/server/workflow"
	"gitlab.com/shar-workflow/shar/model"
)

func TestFatalErrorKeyPrefixBuilderWithAllSegments(t *testing.T) {
	wfName := "wfName"
	workflowId := "workflowId"
	executionId := "executionId"
	processInstanceId := "processInstanceId"

	req := &model.GetFatalErrorRequest{
		WfName:            wfName,
		WfId:              workflowId,
		ExecutionId:       executionId,
		ProcessInstanceId: processInstanceId,
		Partition:         constants.DEFAULT,
	}

	keyPrefix := fatalErrorKeyPrefixBuilder(req)

	assert.Equal(t, fmt.Sprintf("%s.%s.%s.%s.%s", constants.DEFAULT, wfName, workflowId, executionId, processInstanceId), keyPrefix)
}

func TestFatalErrorKeyPrefixBuilderWithPartialSegments(t *testing.T) {
	wfName := "wfName"
	executionId := ""
	processInstanceId := "processInstanceId"

	req := &model.GetFatalErrorRequest{
		WfName:            wfName,
		ExecutionId:       executionId,
		ProcessInstanceId: processInstanceId,
		Partition:         constants.DEFAULT,
	}

	keyPrefix := fatalErrorKeyPrefixBuilder(req)

	assert.Equal(t, fmt.Sprintf("%s.%s.%s.%s.%s", constants.DEFAULT, wfName, "*", "*", processInstanceId), keyPrefix)
}

func TestGetFatalErrorValidation(t *testing.T) {
	cases := map[string]struct {
		getFatalErrorRequest *model.GetFatalErrorRequest
		expectedError        string
	}{
		"AllParamsEmptyString": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				WfId:              "",
				ExecutionId:       "",
				ProcessInstanceId: "",
			},
			expectedError: invalidGetFatalErrorRequestEmptyParams,
		},
		"AllParamsWildcardString": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "*",
				WfId:              "*",
				ExecutionId:       "*",
				ProcessInstanceId: "*",
			},
			expectedError: invalidGetFatalErrorRequestWildcardedParams,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()

			mockOperations := &workflow.MockOps{}
			mockAuth := &MockAuth{}

			endpoints := NewEndpoints(mockOperations, nil, nil, mockAuth, nil)

			req := tc.getFatalErrorRequest

			//when
			gfe := endpoints.getFatalErrors(ctx, req)

			expectedErr := <-gfe
			//then
			assert.ErrorContains(t, expectedErr.Err, tc.expectedError)

			mockOperations.AssertNotCalled(t, "GetFatalErrors")
		})
	}

}

type USERNAME string

func TestFatalErrorAuth(t *testing.T) {
	cases := map[string]struct {
		getFatalErrorRequest *model.GetFatalErrorRequest

		authMethodCallMockFn func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context
	}{
		"WorkflowNameAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "workFlowName",
				ExecutionId:       "",
				ProcessInstanceId: "",
				Partition:         constants.DEFAULT,
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context {
				authCtx := context.WithValue(ctx, USERNAME("userName"), "foo-user")
				partitionedWfName := common.JoinWithDot([]string{req.Partition, req.WfName})
				mockAuth.On("authForNamedWorkflow", ctx, partitionedWfName).Return(authCtx, nil)
				return authCtx
			},
		},
		"WorkflowIdAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				WfId:              "workflowId",
				ExecutionId:       "",
				ProcessInstanceId: "",
				Partition:         constants.DEFAULT,
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context {
				authCtx := context.WithValue(ctx, USERNAME("userName"), "foo-user")
				mockAuth.On("authForWorkflowId", ctx, req.WfId).Return(authCtx, nil)
				return authCtx
			},
		},
		"ExecutionIdAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				ExecutionId:       "ExecutionId",
				ProcessInstanceId: "",
				Partition:         constants.DEFAULT,
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context {
				authCtx := context.WithValue(ctx, USERNAME("userName"), "foo-user")
				mockAuth.On("authFromExecutionID", ctx, req.ExecutionId).Return(authCtx, nil, nil)
				return authCtx
			},
		},
		"ProcessInstanceIdAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				ExecutionId:       "",
				ProcessInstanceId: "processInstanceId",
				Partition:         constants.DEFAULT,
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context {
				authCtx := context.WithValue(ctx, USERNAME("userName"), "foo-user")
				mockAuth.On("authFromProcessInstanceID", ctx, req.ProcessInstanceId).Return(authCtx, nil, nil)
				return authCtx
			},
		},
		"OnlyAuthAgainstOneParameter": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "wfName",
				ExecutionId:       "executionId",
				ProcessInstanceId: "processInstanceId",
				Partition:         constants.DEFAULT,
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest) context.Context {
				authCtx := context.WithValue(ctx, USERNAME("userName"), "foo-user")
				partitionedWfName := common.JoinWithDot([]string{req.Partition, req.WfName})
				mockAuth.On("authForNamedWorkflow", ctx, partitionedWfName).Return(authCtx, nil)
				return authCtx
			},
		},
	}

	for name, testParams := range cases {
		t.Run(name, func(t *testing.T) {
			mockOperations := &workflow.MockOps{}
			mockAuth := &MockAuth{}

			endpoints := NewEndpoints(mockOperations, nil, nil, mockAuth, nil)

			ctx := context.Background()

			req := testParams.getFatalErrorRequest

			authCtx := testParams.authMethodCallMockFn(mockAuth, ctx, req)

			expectedFatalErr := &model.FatalError{}
			mockOperations.EXPECT().GetFatalErrors(authCtx, fatalErrorKeyPrefixBuilder(req)).
				RunAndReturn(func(ctx context.Context, keyPrefix string) <-chan data.Result[*model.FatalError] {
					ch := make(chan data.Result[*model.FatalError])
					go func() {
						defer close(ch)
						ch <- data.Result[*model.FatalError]{Value: expectedFatalErr}
					}()
					return ch
				})

			gfe := endpoints.getFatalErrors(ctx, req)

			actualFatalErrResponse := <-gfe

			mockAuth.AssertExpectations(t)
			mockOperations.AssertExpectations(t)

			assert.Equal(t, expectedFatalErr, actualFatalErrResponse.Value)
		})
	}
}

func TestReturnsAuthErrorWhenAuthFails(t *testing.T) {
	cases := map[string]struct {
		getFatalErrorRequest *model.GetFatalErrorRequest

		authMethodCallMockFn func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest, expectedErr error)
	}{
		"WorkflowNameAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "workFlowName",
				ExecutionId:       "",
				ProcessInstanceId: "",
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest, expectedErr error) {
				partitionedWfName := common.JoinWithDot([]string{constants.DEFAULT, req.WfName})
				mockAuth.On("authForNamedWorkflow", ctx, partitionedWfName).Return(nil, expectedErr)
			},
		},
		"ExecutionIdAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				ExecutionId:       "ExecutionId",
				ProcessInstanceId: "",
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest, expectedErr error) {
				mockAuth.On("authFromExecutionID", ctx, req.ExecutionId).Return(nil, nil, expectedErr)
			},
		},
		"ProcessInstanceIdAuth": {
			getFatalErrorRequest: &model.GetFatalErrorRequest{
				WfName:            "",
				ExecutionId:       "",
				ProcessInstanceId: "processInstanceId",
			},
			authMethodCallMockFn: func(mockAuth *MockAuth, ctx context.Context, req *model.GetFatalErrorRequest, expectedErr error) {
				mockAuth.On("authFromProcessInstanceID", ctx, req.ProcessInstanceId).Return(nil, nil, expectedErr)
			},
		},
	}

	for name, testParams := range cases {
		t.Run(name, func(t *testing.T) {
			mockOperations := &workflow.MockOps{}
			mockAuth := &MockAuth{}

			endpoints := NewEndpoints(mockOperations, nil, nil, mockAuth, nil)

			ctx := context.Background()

			req := testParams.getFatalErrorRequest

			expectedErr := errors.New("auth error")
			testParams.authMethodCallMockFn(mockAuth, ctx, req, expectedErr)

			gfe := endpoints.getFatalErrors(ctx, req)

			actualErrResponse := <-gfe

			mockAuth.AssertExpectations(t)
			mockOperations.AssertNotCalled(t, "GetFatalErrors")

			assert.True(t, errors.Is(actualErrResponse.Err, expectedErr))
		})
	}
}
