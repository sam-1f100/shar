package api

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"time"

	"github.com/hashicorp/go-version"
	"github.com/vmihailenco/msgpack/v5"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/setup/upgrader"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/validation"
	version2 "gitlab.com/shar-workflow/shar/common/version"
	common2 "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/internal/server/workflow"
	"gitlab.com/shar-workflow/shar/model"
	errors2 "gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/messages"
)

func (s *Endpoints) getProcessInstanceStatus(ctx context.Context, req *model.GetProcessInstanceStatusRequest) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		// TODO: sharAuth for process
		ctx, _, err2 := s.auth.authFromProcessInstanceID(ctx, req.Id)
		if err2 != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)}
			return
		}
		ns := subj.GetNS(ctx)
		res := s.historyOperations.GetActiveStates(ctx, ns, req.Id)
		for r := range res {
			if r.Err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get active states: %w", r.Err)}
			}
			ret <- r
		}
	}()
	return ret
}

func (s *Endpoints) listExecutionProcesses(ctx context.Context, req *model.ListExecutionProcessesRequest) (*model.ListExecutionProcessesResponse, error) {
	ctx, instance, err2 := s.auth.authFromExecutionID(ctx, req.Id)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	res, err := s.operations.ListExecutionProcesses(ctx, instance.ExecutionId)
	if err != nil {
		return nil, fmt.Errorf("get execution status: %w", err)
	}
	return &model.ListExecutionProcessesResponse{ProcessInstanceId: res}, nil
}

func (s *Endpoints) listWorkflows(ctx context.Context, listWorkflowsRequest *model.ListWorkflowsRequest) <-chan data.Result[*model.ListWorkflowResponse] {
	ret := make(chan data.Result[*model.ListWorkflowResponse])
	go func() {
		defer close(ret)
		ctx, err2 := s.auth.authForNonWorkflow(ctx)
		if err2 != nil {
			ret <- data.Result[*model.ListWorkflowResponse]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)}
			return
		}
		wfs := s.workflowOperations.ListWorkflows(ctx, listWorkflowsRequest.Partition)
		for wf := range wfs {
			if wf.Err != nil {
				ret <- data.Result[*model.ListWorkflowResponse]{Err: fmt.Errorf("list workflows: %w", wf.Err)}
				return
			}
			ret <- wf
		}
	}()
	return ret
}

func (s *Endpoints) listUserTasks(ctx context.Context, req *model.ListUserTasksRequest) <-chan data.Result[*model.ListUserTasksResponse] {
	ret := make(chan data.Result[*model.ListUserTasksResponse])
	go func() {
		defer close(ret)
		ctx, err := s.auth.authForNonWorkflow(ctx)
		if err != nil {
			ret <- data.Result[*model.ListUserTasksResponse]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)}
			return
		}
		tasks := s.operations.ListUserTasks(ctx, req.Owner, req.Group)
		for t := range tasks {
			if t.Err != nil {
				ret <- data.Result[*model.ListUserTasksResponse]{Err: fmt.Errorf("list user tasks: %w", t.Err)}
			}
			ret <- t
		}
	}()
	return ret
}

func (s *Endpoints) saveUsertask(ctx context.Context, req *model.SaveUserTaskRequest) (*model.SaveUserTaskResponse, error) {
	ctx, _, err := s.auth.authFromJobID(ctx, req.Id)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}
	if err := s.operations.SaveUserTask(ctx, req.Id, req.Vars, req.Overwrite); err != nil {
		return nil, fmt.Errorf("save user task: %w", err)
	}
	return &model.SaveUserTaskResponse{}, nil
}

func (s *Endpoints) openUsertask(ctx context.Context, req *model.OpenUserTaskRequest) (*model.OpenUserTaskResponse, error) {
	ctx, _, err := s.auth.authFromJobID(ctx, req.Id)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}
	state, err := s.operations.OpenUserTask(ctx, req.Id, ctx.Value(ctxkey.SharUser).(string))
	if err != nil {
		return nil, fmt.Errorf("open user task: %w", err)
	}
	return &model.OpenUserTaskResponse{State: state}, nil
}

func (s *Endpoints) listExecutableProcesses(ctx context.Context, req *model.ListExecutableProcessesRequest) <-chan data.Result[*model.ListExecutableProcessesItem] {
	ret := make(chan data.Result[*model.ListExecutableProcessesItem])
	go func() {
		defer close(ret)
		ctx, err2 := s.auth.authForNonWorkflow(ctx)
		if err2 != nil {
			ret <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)}
			return
		}
		procs := s.operations.ListExecutableProcesses(ctx, req.Partition)
		for p := range procs {
			if p.Err != nil {
				ret <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("list executable processes: %w", p.Err)}
				return
			}
			ret <- p
		}
	}()
	return ret
}

func (s *Endpoints) sendMessage(ctx context.Context, req *model.SendMessageRequest) (*model.SendMessageResponse, error) {
	//TODO: how do we auth this?
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	messageName := req.Name
	if req.CorrelationKey == "" {
		if processId, err := s.operations.GetProcessIdFor(ctx, fmt.Sprintf("%s.%s", req.Partition, messageName)); err != nil {
			return nil, fmt.Errorf("error retrieving process id for message name: %w", err)
		} else {
			launchWorkflowRequest := &model.LaunchWorkflowRequest{
				ProcessId: processId,
				Vars:      req.Vars,
				Partition: req.Partition,
			}
			launchWorkflowResponse, err := s.launchProcess(ctx, launchWorkflowRequest)
			if err != nil {
				return nil, fmt.Errorf("failed to launch process with message: %w", err)
			}
			executionId := launchWorkflowResponse.ExecutionId
			workflowId := launchWorkflowResponse.WorkflowId
			return &model.SendMessageResponse{ExecutionId: executionId, WorkflowId: workflowId}, nil
		}
	} else {
		subject := fmt.Sprintf(messages.WorkflowMessage, subj.GetNS(ctx))
		sharMsg := &model.MessageInstance{
			Name:           messageName,
			CorrelationKey: req.CorrelationKey,
			Vars:           req.Vars,
			Partition:      req.Partition,
		}
		if err := s.operations.PublishMsg(ctx, subject, sharMsg); err != nil {
			return nil, fmt.Errorf("send message: %w", err)
		}
	}
	return &model.SendMessageResponse{}, nil
}

func (s *Endpoints) completeManualTask(ctx context.Context, req *model.CompleteManualTaskRequest) (*model.CompleteManualTaskResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.TrackingId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	if err := s.operations.CompleteManualTask(ctx, job, req.Vars); err != nil {
		return nil, fmt.Errorf("complete manual task: %w", err)
	}
	return nil, nil
}

func (s *Endpoints) completeServiceTask(ctx context.Context, req *model.CompleteServiceTaskRequest) (*model.CompleteServiceTaskResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.TrackingId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	if err := s.operations.CompleteServiceTask(ctx, job, req.Vars); err != nil {
		return nil, fmt.Errorf("complete service task: %w", err)
	}
	return nil, nil
}

func (s *Endpoints) completeSendMessageTask(ctx context.Context, req *model.CompleteSendMessageRequest) (*model.CompleteSendMessageResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.TrackingId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	if err := s.operations.CompleteSendMessageTask(ctx, job, req.Vars); err != nil {
		return nil, fmt.Errorf("complete send message task: %w", err)
	}
	return nil, nil
}

func (s *Endpoints) completeUserTask(ctx context.Context, req *model.CompleteUserTaskRequest) (*model.CompleteUserTaskResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.Id)
	if err2 != nil {
		return nil, fmt.Errorf("authorize complete user task: %w", err2)
	}
	if err := s.operations.CompleteUserTask(ctx, common.TrackingID(job.Id).ID()); err != nil {
		return nil, fmt.Errorf("complete user task: %w", err)
	}
	return nil, nil
}

func (s *Endpoints) getCompensationInputVariables(ctx context.Context, req *model.GetCompensationInputVariablesRequest) (*model.GetCompensationInputVariablesResponse, error) {
	ctx, _, err2 := s.auth.authFromProcessInstanceID(ctx, req.ProcessInstanceId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize get compensation input variables: %w", err2)
	}
	v, err := s.operations.GetCompensationInputVariables(ctx, req.ProcessInstanceId, req.TrackingId)
	if err != nil {
		return nil, fmt.Errorf("get compensation input variables: %w", err)
	}

	return &model.GetCompensationInputVariablesResponse{
		Vars: v,
	}, nil
}

func (s *Endpoints) getCompensationOutputVariables(ctx context.Context, req *model.GetCompensationOutputVariablesRequest) (*model.GetCompensationOutputVariablesResponse, error) {
	ctx, _, err2 := s.auth.authFromProcessInstanceID(ctx, req.ProcessInstanceId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize get compensation output variables: %w", err2)
	}
	v, err := s.operations.GetCompensationOutputVariables(ctx, req.ProcessInstanceId, req.TrackingId)
	if err != nil {
		return nil, fmt.Errorf("get compensation output variables: %w", err)
	}
	return &model.GetCompensationOutputVariablesResponse{
		Vars: v,
	}, nil
}

func (s *Endpoints) storeWorkflow(ctx context.Context, wfReq *model.StoreWorkflowRequest) (*model.StoreWorkflowResponse, error) {
	if wfReq.Partition == "" {
		wfReq.Partition = constants.DEFAULT
	}
	partitionedWfName := common2.JoinWithDot([]string{wfReq.Partition, wfReq.Workflow.Name})
	ctx, err2 := s.auth.authForNamedWorkflow(ctx, partitionedWfName)
	if err2 != nil {
		return nil, fmt.Errorf("authorize store workflow: %w", err2)
	}
	res, err := s.workflowOperations.LoadWorkflow(ctx, wfReq.Partition, wfReq.Workflow)
	if err != nil {
		return nil, fmt.Errorf("store workflow: %w", err)
	}
	return &model.StoreWorkflowResponse{WorkflowId: res}, nil
}

func (s *Endpoints) launchProcess(ctx context.Context, req *model.LaunchWorkflowRequest) (*model.LaunchWorkflowResponse, error) {
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	partitionedProcessId := common2.JoinWithDot([]string{req.Partition, req.ProcessId})
	ctx, err2 := s.auth.authForNamedWorkflow(ctx, partitionedProcessId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize launch process: %w", err2)
	}
	executionID, wfID, err := s.operations.Launch(ctx, req.Partition, req.ProcessId, req.Vars, req.Headers)
	if err != nil {
		return nil, fmt.Errorf("launch execution kv: %w", err)
	}
	return &model.LaunchWorkflowResponse{WorkflowId: wfID, ExecutionId: executionID}, nil
}

func (s *Endpoints) cancelProcessInstance(ctx context.Context, req *model.CancelProcessInstanceRequest) (*model.CancelProcessInstanceResponse, error) {
	ctx, instance, err2 := s.auth.authFromProcessInstanceID(ctx, req.Id)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	// TODO: get working state here
	state := &model.WorkflowState{
		ExecutionId:       instance.ExecutionId,
		ProcessInstanceId: instance.ProcessInstanceId,
		ProcessId:         instance.ProcessId,
		State:             req.State,
		Error:             req.Error,
	}
	err := s.operations.CancelProcessInstance(ctx, state)
	if err != nil {
		return nil, fmt.Errorf("cancel execution kv: %w", err)
	}
	return &model.CancelProcessInstanceResponse{}, nil
}

func (s *Endpoints) listExecution(ctx context.Context, req *model.ListExecutionRequest) <-chan data.Result[*model.ListExecutionItem] {
	ret := make(chan data.Result[*model.ListExecutionItem])
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	go func() {
		defer close(ret)
		partitionedWorkflowName := common2.JoinWithDot([]string{req.Partition, req.WorkflowName})
		ctx, err2 := s.auth.authForNamedWorkflow(ctx, partitionedWorkflowName)
		if err2 != nil {
			ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("authorize complete user task: %w", err2)}
		}
		executions := s.operations.ListExecutions(ctx, req.WorkflowName, req.Partition)
		for ex := range executions {
			if ex.Err != nil {
				ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("list executions: %w", ex.Err)}
				return
			}
			ret <- ex
		}
	}()
	return ret
}

func (s *Endpoints) handleWorkflowFatalError(ctx context.Context, req *model.HandleWorkflowFatalErrorRequest) (*model.HandleWorkflowFatalErrorResponse, error) {
	partition := req.WorkflowState.Partition
	if partition == "" {
		partition = constants.DEFAULT
	}
	//auth against the partitioned wf name
	ctx, err := s.auth.authorize(ctx, common2.JoinWithDot([]string{partition, req.WorkflowState.WorkflowName}))
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}
	s.operations.SignalFatalErrorPause(ctx, req.WorkflowState, logx.FromContext(ctx))
	return &model.HandleWorkflowFatalErrorResponse{}, nil
}

func (s *Endpoints) handleWorkflowError(ctx context.Context, req *model.HandleWorkflowErrorRequest) (*model.HandleWorkflowErrorResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.TrackingId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	// Sanity check
	if req.ErrorCode == "" {
		return nil, fmt.Errorf("ErrorCode may not be empty: %w", errors2.ErrMissingErrorCode)
	}

	err := s.operations.HandleWorkflowError(ctx, req.ErrorCode, req.Vars, job, false, req.Source)
	if errors.Is(err, errors2.ErrUnhandledWorkflowError) {
		return &model.HandleWorkflowErrorResponse{Handled: false}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("handle workflow error: %w", err)
	}
	return &model.HandleWorkflowErrorResponse{Handled: true}, nil
}

func (s *Endpoints) getUserTask(ctx context.Context, req *model.GetUserTaskRequest) (*model.GetUserTaskResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.TrackingId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	wf, err := s.workflowOperations.GetWorkflow(ctx, job.WorkflowId)
	if err != nil {
		return nil, fmt.Errorf("get user task failed to get workflow: %w", err)
	}
	els := make(map[string]*model.Element)
	for _, v := range wf.Process {
		common.IndexProcessElements(v.Elements, els)
	}
	return &model.GetUserTaskResponse{
		TrackingId:  common.TrackingID(job.Id).ID(),
		Owner:       req.Owner,
		Name:        els[job.ElementId].Name,
		Description: els[job.ElementId].Documentation,
		Vars:        job.Vars,
	}, nil
}

func (s *Endpoints) getJob(ctx context.Context, req *model.GetJobRequest) (*model.GetJobResponse, error) {
	ctx, job, err2 := s.auth.authFromJobID(ctx, req.JobId)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	return &model.GetJobResponse{
		Job: job,
	}, nil
}

func (s *Endpoints) getWorkflowVersions(ctx context.Context, req *model.GetWorkflowVersionsRequest) <-chan data.Result[*model.WorkflowVersion] {
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	res := make(chan data.Result[*model.WorkflowVersion])
	go func() {
		defer close(res)
		partitionedWfName := common2.JoinWithDot([]string{req.Partition, req.Name})
		ctx, err2 := s.auth.authForNamedWorkflow(ctx, partitionedWfName)
		if err2 != nil {
			res <- data.Result[*model.WorkflowVersion]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)}
			return
		}
		versions := s.workflowOperations.StreamWorkflowVersions(ctx, req.Partition, req.Name)
		for v := range versions {
			if v.Err != nil {
				res <- data.Result[*model.WorkflowVersion]{Err: fmt.Errorf("stream workflow versions: %w", v.Err)}
			}
			res <- v
		}
	}()
	return res
}

func (s *Endpoints) getWorkflow(ctx context.Context, req *model.GetWorkflowRequest) (*model.GetWorkflowResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	ret, err := s.workflowOperations.GetWorkflow(ctx, req.Id)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return &model.GetWorkflowResponse{Definition: ret}, nil
}

func (s *Endpoints) getProcessHistory(ctx context.Context, req *model.GetProcessHistoryRequest) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		ctx, _, err := s.auth.authFromProcessInstanceID(ctx, req.Id)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)}
			return
		}
		ns := subj.GetNS(ctx)
		res := s.historyOperations.Get(ctx, ns, req.Id)
		for r := range res {
			if r.Err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get history: %v: %w", ctx.Value(ctxkey.APIFunc), r.Err)}
				return
			}
			ret <- r
		}
	}()
	return ret
}

func fatalErrorKeyPrefixBuilder(req *model.GetFatalErrorRequest) string {
	keyPrefixSegments := []string{req.Partition, req.WfName, req.WfId, req.ExecutionId, req.ProcessInstanceId}
	mappedKeyPrefixSegments := make([]string, 0, len(keyPrefixSegments))

	for _, segment := range keyPrefixSegments {
		if segment == "" {
			mappedKeyPrefixSegments = append(mappedKeyPrefixSegments, "*")
		} else {
			mappedKeyPrefixSegments = append(mappedKeyPrefixSegments, segment)
		}
	}

	return strings.Join(mappedKeyPrefixSegments, ".")
}

func (s *Endpoints) getFatalErrors(ctx context.Context, req *model.GetFatalErrorRequest) <-chan data.Result[*model.FatalError] {
	ret := make(chan data.Result[*model.FatalError])
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	go func() {
		defer close(ret)
		if err := validateGetFatalErrorRequest(req); err != nil {
			ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("validate get fatal err request: %w", err)}
			return
		}

		var (
			authCtx context.Context
			err     error
		)
		if req.WfName != "" && req.WfName != "*" {
			partitionedWfName := common2.JoinWithDot([]string{req.Partition, req.WfName})
			if authCtx, err = s.auth.authForNamedWorkflow(ctx, partitionedWfName); err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("auth failed: %w", err)}
				return
			}
		} else if req.WfId != "" && req.WfId != "*" {
			if authCtx, err = s.auth.authForWorkflowId(ctx, req.WfId); err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("auth failed: %w", err)}
				return
			}
		} else if req.ExecutionId != "" && req.ExecutionId != "*" {
			if authCtx, _, err = s.auth.authFromExecutionID(ctx, req.ExecutionId); err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("auth failed: %w", err)}
				return
			}
		} else if req.ProcessInstanceId != "" && req.ProcessInstanceId != "*" {
			if authCtx, _, err = s.auth.authFromProcessInstanceID(ctx, req.ProcessInstanceId); err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("auth failed: %w", err)}
				return
			}
		} else {
			ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("invalid get fatal err request: %w", errors.New(invalidGetFatalErrorRequestEmptyParams))}
			return
		}

		fErrs := s.operations.GetFatalErrors(authCtx, fatalErrorKeyPrefixBuilder(req))
		for fErr := range fErrs {
			if fErr.Err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("get fatal errors: %w", fErr.Err)}
				return
			}
			ret <- fErr
		}
	}()
	return ret
}

const invalidGetFatalErrorRequestEmptyParams = "at least one of workflow name, execution id or process instance id must be specified"
const invalidGetFatalErrorRequestWildcardedParams = "all parameters cannot be wildcards"

func validateGetFatalErrorRequest(req *model.GetFatalErrorRequest) error {
	if req.WfName == "" && req.WfId == "" && req.ExecutionId == "" && req.ProcessInstanceId == "" {
		return fmt.Errorf("invalid get fatal err request: %w", errors.New(invalidGetFatalErrorRequestEmptyParams))
	}

	if req.WfName == "*" && req.WfId == "*" && req.ExecutionId == "*" && req.ProcessInstanceId == "*" {
		return fmt.Errorf("invalid get fatal err request: %w", errors.New(invalidGetFatalErrorRequestWildcardedParams))
	}

	return nil

}

func (s *Endpoints) retryActivity(ctx context.Context, req *model.RetryActivityRequest) (*model.RetryActivityResponse, error) {
	ctx, _, err := s.auth.authFromProcessInstanceID(ctx, req.ProcessInstanceId)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}

	if err := s.operations.RetryActivity(ctx, req.ProcessInstanceId, req.ElementId, req.Vars, req.PriorElementId); err != nil {
		return nil, fmt.Errorf("failed retrying activity: %w", err)
	}
	return &model.RetryActivityResponse{}, nil
}

func (s *Endpoints) versionInfo(ctx context.Context, req *model.GetVersionInfoRequest) (*model.GetVersionInfoResponse, error) {
	ctx, _, err2 := s.auth.authenticate(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	// For clients that can't supply the compatible version
	if req.CompatibleVersion == "" {
		return nil, fmt.Errorf("client version too old, please upgrade to %s", version2.Version)
	}

	v, err := version.NewVersion(req.CompatibleVersion)
	if err != nil {
		return nil, fmt.Errorf("parsing client version '%s': %w", req.ClientVersion, err)
	}
	ok, ver := upgrader.IsCompatible(v)
	ret := &model.GetVersionInfoResponse{
		ServerVersion:        version2.Version,
		MinCompatibleVersion: ver.String(),
		NatsServerVersion:    version2.NatsServerVersion,
		NatsClientVersion:    version2.NatsGoVersion,
		Connect:              ok,
		GoVersion:            runtime.Version(),
	}
	return ret, nil
}

func (s *Endpoints) registerTask(ctx context.Context, req *model.RegisterTaskRequest) (*model.RegisterTaskResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	if err := validation.ValidateTaskSpec(req.Spec); err != nil {
		return nil, fmt.Errorf("validate service task: %w", err)
	}
	uid, err := s.operations.PutTaskSpec(ctx, req.Spec)

	if err != nil {
		return nil, fmt.Errorf("register task spec: %w", err)
	}

	return &model.RegisterTaskResponse{Uid: uid}, nil
}

func (s *Endpoints) deprecateServiceTask(ctx context.Context, req *model.DeprecateServiceTaskRequest) (*model.DeprecateServiceTaskResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	usage, err := s.operations.GetTaskSpecUsage(ctx, []string{req.Name})
	if err != nil {
		return nil, fmt.Errorf("deprecate service task get initial task usage: %w", err)
	}

	if len(usage.ExecutingWorkflow)+len(usage.ExecutingProcessInstance) > 0 {
		return &model.DeprecateServiceTaskResponse{Usage: usage, Success: false}, nil
	}

	// Deprecate the task to ensure it can't get launched.
	err = s.operations.DeprecateTaskSpec(ctx, []string{req.Name})
	if err != nil {
		return nil, fmt.Errorf("delete service task get spec UID: %w", err)
	}
	return &model.DeprecateServiceTaskResponse{Usage: usage, Success: true}, nil
}
func (s *Endpoints) getTaskSpec(ctx context.Context, req *model.GetTaskSpecRequest) (*model.GetTaskSpecResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	spec, err := s.operations.GetTaskSpecByUID(ctx, req.Uid)
	if err != nil {
		return nil, fmt.Errorf("get task spec: %w", err)
	}
	return &model.GetTaskSpecResponse{Spec: spec}, nil
}

func (s *Endpoints) getTaskSpecVersions(ctx context.Context, req *model.GetTaskSpecVersionsRequest) (*model.GetTaskSpecVersionsResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	vers, err := s.operations.GetTaskSpecVersions(ctx, req.Name)
	if err != nil {
		return nil, fmt.Errorf("get task spec versions: %w", err)
	}
	return &model.GetTaskSpecVersionsResponse{Versions: vers}, nil
}

func (s *Endpoints) getTaskSpecUsage(ctx context.Context, req *model.GetTaskSpecUsageRequest) (*model.TaskSpecUsageReport, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	usage, err := s.operations.GetTaskSpecUsage(ctx, []string{req.Id})
	if err != nil {
		return nil, fmt.Errorf("get task spec versions: %w", err)
	}
	return usage, nil
}

func (s *Endpoints) listTaskSpecUIDs(ctx context.Context, req *model.ListTaskSpecUIDsRequest) (*model.ListTaskSpecUIDsResponse, error) {
	ctx, err2 := s.auth.authForNonWorkflow(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}

	uids, err := s.operations.ListTaskSpecUIDs(ctx, req.IncludeDeprecated)
	if err != nil {
		return nil, fmt.Errorf("list task spec uids: %w", err)
	}
	return &model.ListTaskSpecUIDsResponse{Uid: uids}, nil
}

func (s *Endpoints) heartbeat(ctx context.Context, req *model.HeartbeatRequest) (*model.HeartbeatResponse, error) {
	if err := s.operations.Heartbeat(ctx, req); err != nil {
		return nil, fmt.Errorf("heartbeat: %w", err)
	}
	return &model.HeartbeatResponse{}, nil
}

func (s *Endpoints) log(ctx context.Context, req *model.LogRequest) (*model.LogResponse, error) {
	if err := s.operations.Log(ctx, req); err != nil {
		return nil, fmt.Errorf("log: %w", err)
	}
	return &model.LogResponse{}, nil
}

func (s *Endpoints) resolveWorkflow(ctx context.Context, req *model.ResolveWorkflowRequest) (*model.ResolveWorkflowResponse, error) {
	wf := req.Workflow
	if wf.Partition == "" {
		wf.Partition = constants.DEFAULT
	}
	if err := s.operations.ProcessTasks(ctx, wf, workflow.NoOpWorkFlowProcessMappingFn); err != nil {
		return nil, fmt.Errorf("resolveWorkflow: %w", err)
	}

	return &model.ResolveWorkflowResponse{Workflow: wf}, nil
}

func (s *Endpoints) getProcessHeaders(ctx context.Context, req *model.GetProcessHeadersRequest) (*model.GetProcessHeadersResponse, error) {
	ctx, pi, err2 := s.auth.authFromProcessInstanceID(ctx, req.ProcessInstanceID)
	if err2 != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err2)
	}
	hdr := make(map[string]string)
	if len(pi.Headers) == 0 {
		return &model.GetProcessHeadersResponse{Headers: hdr}, nil
	}
	if err := msgpack.Unmarshal(pi.Headers, &hdr); err != nil {
		return nil, fmt.Errorf("decode headers: %w", err)
	}
	return &model.GetProcessHeadersResponse{Headers: hdr}, nil
}

func (s *Endpoints) disableWorkflow(ctx context.Context, req *model.DisableWorkflowRequest) (*model.DisableWorkflowResponse, error) {
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	partitionedWfName := common2.JoinWithDot([]string{req.Partition, req.WorkflowName})

	authCtx, err := s.auth.authForNamedWorkflow(ctx, partitionedWfName)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}

	err = s.workflowOperations.DisableWorkflow(authCtx, req.WorkflowName, req.Partition)
	if err != nil {
		return nil, fmt.Errorf("failed to disable workflow: %w", err)
	}

	return &model.DisableWorkflowResponse{}, nil
}

func (s *Endpoints) enableWorkflow(ctx context.Context, req *model.EnableWorkflowRequest) (*model.EnableWorkflowResponse, error) {
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	partitionedWfName := common2.JoinWithDot([]string{req.Partition, req.WorkflowName})

	authCtx, err := s.auth.authForNamedWorkflow(ctx, partitionedWfName)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}

	err = s.workflowOperations.EnableWorkflow(authCtx, req.WorkflowName, req.Partition)
	if err != nil {
		return nil, fmt.Errorf("failed to enable workflow: %w", err)
	}

	return &model.EnableWorkflowResponse{}, nil
}

func (s *Endpoints) pauseServiceTask(ctx context.Context, req *model.PauseServiceTaskRequest) (*model.PauseServiceTaskResponse, error) {
	authCtx, err := s.auth.authForNonWorkflow(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed auth: %w", err)
	}

	err = s.operations.PauseServiceTask(authCtx, req.Uid)
	if err != nil {
		return nil, fmt.Errorf("failed to pause svc task: %w", err)
	}

	ns := subj.GetNS(authCtx)
	err = s.operations.PublishMsg(authCtx, subj.NS(messages.WorkflowSystemTaskPause, ns), &model.TaskPaused{
		Timestamp: time.Now().UnixMilli(),
		TaskUid:   req.Uid,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to publish task paused notification: %w", err)
	}

	return &model.PauseServiceTaskResponse{}, nil
}

func (s *Endpoints) resumeServiceTask(ctx context.Context, req *model.ResumeServiceTaskRequest) (*model.ResumeServiceTaskResponse, error) {
	authCtx, err := s.auth.authForNonWorkflow(ctx)
	if err != nil {
		return nil, fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)
	}

	err = s.operations.ResumeServiceTask(authCtx, req.Uid)
	if err != nil {
		return nil, fmt.Errorf("failed to resume svc task: %w", err)
	}

	ns := subj.GetNS(authCtx)
	err = s.operations.PublishMsg(authCtx, subj.NS(messages.WorkflowSystemTaskResume, ns), &model.TaskResumed{
		Timestamp: time.Now().UnixMilli(),
		TaskUid:   req.Uid,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to publish task resumed notification: %w", err)
	}

	return &model.ResumeServiceTaskResponse{}, nil
}

func (s *Endpoints) ensureTaskSubject(ctx context.Context, req *model.EnsureTaskSubjectRequest) (*model.EnsureTaskSubjectResponse, error) {
	durable, subject, err := s.operations.GetServiceTaskConsumer(ctx, req.Zone, req.Task)
	if err != nil {
		return nil, fmt.Errorf("get service task consumer: %w", err)
	}
	return &model.EnsureTaskSubjectResponse{Durable: durable, Subject: subject}, nil
}

func (s *Endpoints) pruneWorkflowVersions(ctx context.Context, req *model.PruneWorkflowVersionsRequest) (*model.PruneWorkflowVersionsResponse, error) {
	if req.Partition == "" {
		req.Partition = constants.DEFAULT
	}
	partitionedWfName := common2.JoinWithDot([]string{req.Partition, req.WorkflowName})
	authCtx, err := s.auth.authForNamedWorkflow(ctx, partitionedWfName)
	if err != nil {
		return nil, fmt.Errorf("failed auth: %w", err)
	}
	vers, err := s.operations.PruneWorkflow(authCtx, req.WorkflowName, req.Partition)
	if err != nil {
		return nil, fmt.Errorf("prune workflow: %w", err)
	}
	return &model.PruneWorkflowVersionsResponse{
		WorkflowVersion: vers,
	}, nil
}

func (s *Endpoints) listNamespaces(ctx context.Context, req *model.ListNamespacesRequest) <-chan data.Result[*model.Namespace] {
	ret := make(chan data.Result[*model.Namespace])
	go func() {
		defer close(ret)
		ctx, err := s.auth.authForNonWorkflow(ctx)
		if err != nil {
			ret <- data.Result[*model.Namespace]{Err: fmt.Errorf("authorize %v: %w", ctx.Value(ctxkey.APIFunc), err)}
			return
		}
		res, err := s.operations.ListNamespaces(ctx)
		if err != nil {
			ret <- data.Result[*model.Namespace]{Err: fmt.Errorf("list namespaces: %w", err)}
			return
		}
		for _, r := range res {
			ret <- data.Result[*model.Namespace]{Value: &model.Namespace{Name: r}}
		}
	}()
	return ret
}
