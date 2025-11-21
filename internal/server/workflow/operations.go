package workflow

import (
	"context"
	_ "embed"
	errors2 "errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/setup"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	"gitlab.com/shar-workflow/shar/common/version"
	common2 "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	model2 "gitlab.com/shar-workflow/shar/internal/model"
	"gitlab.com/shar-workflow/shar/internal/store"
	"gitlab.com/shar-workflow/shar/internal/usertaskindexer"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"gitlab.com/shar-workflow/shar/server/vars"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/exp/slices"
	"google.golang.org/protobuf/proto"
)

// Ops is the interface for the Operations struct
type Ops interface {
	GetTaskSpecUID(ctx context.Context, name string) (string, error)
	GetTaskSpecVersions(ctx context.Context, name string) (*model.TaskSpecVersions, error)
	PutTaskSpec(ctx context.Context, spec *model.TaskSpec) (string, error)
	GetTaskSpecByUID(ctx context.Context, uid string) (*model.TaskSpec, error)
	GetTaskSpecUsageByName(ctx context.Context, name string) (*model.TaskSpecUsageReport, error)
	GetExecutableWorkflowIds(ctx context.Context) ([]string, error)
	GetTaskSpecUsage(ctx context.Context, uid []string) (*model.TaskSpecUsageReport, error)
	Launch(ctx context.Context, partition string, processId string, vars []byte, headers []byte) (string, string, error)
	LaunchWithParent(ctx context.Context, partition string, processId string, ID common.TrackingID, vrs []byte, headers []byte, parentpiID string, parentElID string, subProcessWorkflowID string) (string, string, error)
	CancelProcessInstance(ctx context.Context, state *model.WorkflowState) error
	CompleteManualTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error
	CompleteServiceTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error
	CompleteSendMessageTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error
	CompleteUserTask(ctx context.Context, jobId string) error
	ProcessTasks(ctx context.Context, wf *model.Workflow, wfProcessMappingFn WorkflowProcessMappingFn) error
	GetExecution(ctx context.Context, executionID string) (*model.Execution, error)
	GetJob(ctx context.Context, trackingID string) (*model.WorkflowState, error)
	DeleteJob(ctx context.Context, trackingID string) error
	ListExecutions(ctx context.Context, workflowName string, partition string) <-chan data.Result[*model.ListExecutionItem]
	ListExecutionProcesses(ctx context.Context, id string) ([]string, error)
	PublishWorkflowState(ctx context.Context, stateName string, state *model.WorkflowState, opts ...natz.MsgHeader) error
	SignalFatalErrorTeardown(ctx context.Context, state *model.WorkflowState, log *slog.Logger)
	SignalFatalErrorPause(ctx context.Context, state *model.WorkflowState, log *slog.Logger)
	PublishMsg(ctx context.Context, subject string, sharMsg proto.Message) error
	GetUserTaskIDs(ctx context.Context, owner string) (*model.UserTasks, error)
	OwnerID(ctx context.Context, name string) (string, error)
	OwnerName(ctx context.Context, id string) (string, error)
	GetProcessInstance(ctx context.Context, processInstanceID string) (*model.ProcessInstance, error)
	DeprecateTaskSpec(ctx context.Context, uid []string) error
	ListTaskSpecUIDs(ctx context.Context, deprecated bool) ([]string, error)
	GetProcessIdFor(ctx context.Context, partitionedStartEventMessageName string) (string, error)
	Heartbeat(ctx context.Context, req *model.HeartbeatRequest) error
	Log(ctx context.Context, req *model.LogRequest) error
	DeleteNamespace(ctx context.Context, ns string) error
	ListExecutableProcesses(ctx context.Context, partition string) <-chan data.Result[*model.ListExecutableProcessesItem]
	GetCompensationInputVariables(ctx context.Context, processInstanceId string, trackingId string) ([]byte, error)
	GetCompensationOutputVariables(ctx context.Context, processInstanceId string, trackingId string) ([]byte, error)
	HandleWorkflowError(ctx context.Context, errorCode string, inVars []byte, state *model.WorkflowState, errorIfUnhandled bool, source model.WorkflowErrorSource) error
	GetFatalErrors(ctx context.Context, keyPrefix string) <-chan data.Result[*model.FatalError]
	RetryActivity(ctx context.Context, processInstanceId string, elementId string, vars []byte, priorElementId string) error
	PersistFatalError(ctx context.Context, fatalError *model.FatalError) (bool, error)
	DeleteFatalError(ctx context.Context, state *model.WorkflowState) error
	ListUserTasks(ctx context.Context, owner string, group string) <-chan data.Result[*model.ListUserTasksResponse]
	SaveUserTask(ctx context.Context, id string, v []byte, overwrite bool) error
	OpenUserTask(ctx context.Context, id string, owner string) ([]byte, error)
	PauseServiceTask(ctx context.Context, uid string) error
	ResumeServiceTask(ctx context.Context, uid string) error
	GetServiceTaskConsumer(ctx context.Context, zone string, spec *model.TaskSpec) (string, string, error)
	PruneWorkflow(ctx context.Context, workflowId string, partition string) ([]string, error)
	ListNamespaces(ctx context.Context) ([]string, error)
}

// Features to be enabled or disabled.
type Features struct {
	// ExplicitProcessReturns indicates whether the process should return only explicitly declared variables.
	ExplicitProcessReturns bool
}

// Operations provides methods for executing and managing workflow processes.
// It provides methods for various tasks such as canceling process instances, completing tasks,
// retrieving workflow-related information, and managing workflow execution.
type Operations struct {
	natsService        *natz.NatsService
	tr                 trace.Tracer
	exprEngine         expression.Engine
	indexer            *usertaskindexer.UserTaskIndexer
	historyOperations  store.WorkflowHistoryOperations
	workflowOperations *WorkflowOperations
	gatewayOperations  *gatewayOperations
	taskOperations     *TaskOperations
	Feature            Features
}

// NewOperations constructs a new Operations instance
func NewOperations(natsService *natz.NatsService, natsConn *natz.NatsConnConfiguration, exprEngine *expression.ExprEngine, historyOperations store.WorkflowHistoryOperations, workflowOperations *WorkflowOperations, taskOperations *TaskOperations, tracerProvider trace.TracerProvider) (*Operations, error) {
	indexer, err := usertaskindexer.New(natsConn.Conn, usertaskindexer.IndexOptions{
		IndexToDisk: false,
		WarmupDelay: 20 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("usertaskindexer: %w", err)
	}
	if err := indexer.Start(context.Background()); err != nil {
		return nil, fmt.Errorf("start indexer: %w", err)
	}

	gatewayOperations := newGatewayOperations(workflowOperations, natsService)

	return &Operations{
		natsService:        natsService,
		tr:                 tracerProvider.Tracer("shar", trace.WithInstrumentationVersion(version.Version)),
		exprEngine:         exprEngine,
		indexer:            indexer,
		historyOperations:  historyOperations,
		workflowOperations: workflowOperations,
		gatewayOperations:  gatewayOperations,
		taskOperations:     taskOperations,
	}, nil
}

// Launch starts a new instance of a workflow and returns an execution ID.
func (c *Operations) Launch(ctx context.Context, partition string, processId string, vars []byte, headers []byte) (string, string, error) {
	return c.LaunchWithParent(ctx, partition, processId, []string{}, vars, headers, "", "", "")
}

// LaunchWithParent contains the underlying logic to start a workflow.  It is also called to spawn new instances of child workflows.
func (c *Operations) LaunchWithParent(ctx context.Context, partition string, processId string, ID common.TrackingID, vrs []byte, headers []byte, parentpiID string, parentElID string, subProcessWorkflowID string) (string, string, error) {
	if partition == "" {
		partition = constants.DEFAULT
	}

	var reterr error

	var (
		wfVersionID string
		processID   string
		wf          *model.Workflow
	)

	// find the correct workflow to launch if launched from an element
	if parentpiID != "" {
		if subProcessWorkflowID != "" {
			wfVersionID = subProcessWorkflowID
		} else {
			parentPI, err := c.GetProcessInstance(ctx, parentpiID)
			if err != nil {
				return "", "", fmt.Errorf("get parent process instance: %w", err)
			}
			parentWf, err := c.workflowOperations.GetWorkflow(ctx, parentPI.WorkflowId)
			if err != nil {
				return "", "", fmt.Errorf("get parent workflow: %w", err)
			}
			parentEl := common.SeekElement(parentWf, parentElID)
			wfVersionID = *parentEl.Version
		}
		wfRes, err := c.workflowOperations.GetWorkflow(ctx, wfVersionID)
		if err != nil {
			return "", "", fmt.Errorf("get workflow: %w", err)
		}
		wf = wfRes
	} else {
		var err error
		processID = processId
		wfVersionID, err = c.workflowOperations.getLatestWorkflowVersionIDByProcess(ctx, partition, processID)
		if err != nil {
			return "", "", fmt.Errorf("get workflow: %w", err)
		}
		wf, err = c.workflowOperations.GetWorkflow(ctx, wfVersionID)
		if err != nil {
			return "", "", fmt.Errorf("get workflow: %w", err)
		}
	}
	partitionedWorkflowName := fmt.Sprintf("%s.%s", partition, wf.Name)

	wfv, err := c.getWorkflowVersions(ctx, partitionedWorkflowName)
	if err != nil {
		reterr = engineErr(ctx, "get versions of workflow", err,
			slog.String(keys.ParentInstanceElementID, parentElID),
			slog.String(keys.ParentProcessInstanceID, parentpiID),
			slog.String(keys.WorkflowName, partitionedWorkflowName),
		)
		return "", "", reterr
	}

	if wfv.IsExecutionDisabled {
		ns := subj.GetNS(ctx)
		if err = c.PublishMsg(ctx, subj.NS(messages.WorkflowSystemWorkflowDisableLaunchAttempted, ns), &model.DisableWorkflowLaunch{Timestamp: time.Now().UnixMilli(), WorkflowName: partitionedWorkflowName}); err != nil {
			return "", "", fmt.Errorf("failed to publish disable workflow launch notification: %w", err)
		}

		reterr = engineErr(ctx, "the workflow is not executable", errors2.New("the workflow is not executable"),
			slog.String(keys.ParentInstanceElementID, parentElID),
			slog.String(keys.ParentProcessInstanceID, parentpiID),
			slog.String(keys.WorkflowName, partitionedWorkflowName),
		)
		return "", "", reterr
	}

	if subProcessWorkflowID != "" {
		wfVersionID = subProcessWorkflowID
	}

	if err := c.checkProcessTaskDeprecation(ctx, wf, processId); err != nil {
		return "", "", fmt.Errorf("check task deprecation: %w", err)
	}

	var executionId string

	if parentpiID == "" {
		e, err := c.createExecution(ctx, &model.Execution{
			WorkflowId:   wfVersionID,
			WorkflowName: wf.Name,
			Partition:    partition,
		})

		if err != nil {
			reterr = engineErr(ctx, "create execution", err,
				slog.String(keys.ParentInstanceElementID, parentElID),
				slog.String(keys.ParentProcessInstanceID, parentpiID),
				slog.String(keys.WorkflowName, partitionedWorkflowName),
				slog.String(keys.WorkflowID, wfVersionID),
			)
			return "", "", reterr
		}

		defer func() {
			if reterr != nil {
				c.rollBackLaunch(ctx, e)
			}
		}()
		executionId = e.ExecutionId
	} else {
		pi, err := c.GetProcessInstance(ctx, parentpiID)
		if err != nil {
			reterr = fmt.Errorf("launch failed to get process instance for parent: %w", err)
			return "", "", reterr
		}
		headers = pi.Headers
		e, err := c.GetExecution(ctx, pi.ExecutionId)
		if err != nil {
			reterr = fmt.Errorf("launch failed to get execution for parent: %w", err)
			return "", "", reterr
		}

		executionId = e.ExecutionId
	}

	if parentpiID == "" { // only publish on creation of top level process as this is the only place an execution is defined at
		wiState := &model.WorkflowState{
			ExecutionId:  executionId,
			WorkflowId:   wfVersionID,
			WorkflowName: wf.Name,
			Partition:    partition,
			Vars:         vrs,
			Id:           []string{executionId},
		}

		telemetry.CtxWithTraceParentToWfState(ctx, wiState)

		// fire off the new workflow state
		if err := c.PublishWorkflowState(ctx, messages.WorkflowExecutionExecute, wiState); err != nil {
			reterr = engineErr(ctx, "publish workflow instance execute", err,
				slog.String(keys.WorkflowName, partitionedWorkflowName),
				slog.String(keys.WorkflowID, wfVersionID),
			)
			return "", "", reterr
		}
	}
	partOfCollaboration := false
	collabProcesses := make([]*model.Process, 0, len(wf.Collaboration.Participant))

	for _, collaborationParticipant := range wf.Collaboration.Participant {
		if collaborationParticipant.ProcessId == processId {
			partOfCollaboration = true
		}
		pr, ok := wf.Process[collaborationParticipant.ProcessId]
		if !ok {
			return "", "", fmt.Errorf("find collaboration process with name %s: %w", processId, err)
		}
		collabProcesses = append(collabProcesses, pr)
	}
	var launchProcesses []*model.Process
	if partOfCollaboration {
		launchProcesses = collabProcesses
	} else {
		pr, ok := wf.Process[processId]
		if !ok {
			return "", "", fmt.Errorf("find process with name %s: %w", processId, err)
		}
		launchProcesses = append(launchProcesses, pr)
	}
	for _, pr := range launchProcesses {
		if pr.SubProcess != (subProcessWorkflowID != "") {
			continue
		}
		err2 := c.launchProcess(ctx, ID, pr.Id, pr, partition, wf.Name, wfVersionID, executionId, vrs, parentpiID, parentElID, headers, nil)
		if err2 != nil {
			return "", "", err2
		}
	}

	return executionId, wfVersionID, nil
}

func (c *Operations) launchProcess(ctx context.Context, ID common.TrackingID, prId string, pr *model.Process, partition string, workflowName string, wfID string, executionId string, vrs []byte, parentpiID string, parentElID string, headers []byte, startPoints []*model.Element) error {
	ctx, sp := c.tr.Start(ctx, "launchProcess")
	ns := subj.GetNS(ctx)
	defer func() {
		sp.End()
	}()
	var reterr error

	testVars := model2.NewServerVars()
	if err := testVars.Decode(ctx, vrs); err != nil {
		return fmt.Errorf("decode variables during launch: %w", err)
	}

	//if parentpiID != "" {
	//	parentPI, err := c.GetProcessInstance(ctx, parentpiID)
	//	if err != nil {
	//		return fmt.Errorf("get parent process instance: %w", err)
	//	}
	//	parentWF, err := c.workflowOperations.GetWorkflow(ctx, parentPI.WorkflowId)
	//	if err != nil {
	//		return fmt.Errorf("get parent workflow: %w", err)
	//	}
	//	parentEL = common.SeekElement(parentWF, parentElID)
	//}

	if startPoints == nil {
		stp, err := element.CalculateStartPoints(pr)
		if err != nil {
			return fmt.Errorf("calculate process start points: %w", err)
		}
		startPoints = stp
	}

	// Test to see if all variables are present.
	for _, el := range startPoints {
		if element.IsStartElement(el.Type) {
			if el.OutputTransform != nil {
				for _, v := range el.OutputTransform {
					evs, err := expression.GetVariables(ctx, c.exprEngine, v)
					if err != nil {
						return fmt.Errorf("extract variables from workflow during launch: %w", err)
					}
					for _, ev := range evs {
						if _, ok := testVars.Vals[ev.Name]; !ok {
							return fmt.Errorf("workflow expects variable '%s': %w", ev, errors.ErrExpectedVar)
						}
					}
				}
			}
		} else {
			if el.InputTransform != nil {
				for _, v := range el.InputTransform {
					evs, err := expression.GetVariables(ctx, c.exprEngine, v)
					if err != nil {
						return fmt.Errorf("extract variables from workflow during launch: %w", err)
					}
					for _, ev := range evs {
						if _, ok := testVars.Vals[ev.Name]; !ok {
							return fmt.Errorf("workflow expects variable '%s': %w", ev, errors.ErrExpectedVar)
						}
					}
				}
			}
		}
	}

	if len(startPoints) > 0 {

		pi, err := c.createProcessInstance(ctx, executionId, parentpiID, parentElID, pr.Id, wfID, headers)
		if err != nil {
			reterr = fmt.Errorf("launch failed to create new process instance: %w", err)
			return reterr
		}

		errs := make(chan error)

		// for each start element, launch a workflow thread
		for _, el := range startPoints {
			trackingID := ID.Push(pi.ProcessInstanceId).Push(ksuid.New().String())
			exec := &model.WorkflowState{
				ElementType: el.Type,
				ElementId:   el.Id,
				ElementName: el.Name,
				WorkflowId:  wfID,
				//WorkflowInstanceId: wfi.WorkflowInstanceId,
				ExecutionId:       executionId,
				Id:                trackingID,
				Vars:              vrs,
				Partition:         partition,
				WorkflowName:      workflowName,
				ProcessId:         prId,
				ProcessInstanceId: pi.ProcessInstanceId,
			}

			if trace.SpanContextFromContext(ctx).IsValid() {
				telemetry.CtxWithTraceParentToWfState(ctx, exec)
			} else {
				// If there is no valid span, then use the traceparent.
				exec.TraceParent = ctx.Value(ctxkey.Traceparent).(string)
			}
			ctx, log := common.ContextLoggerWithWfState(ctx, exec)
			//log.Debug("just prior to publishing start msg")

			processWfState := proto.Clone(exec).(*model.WorkflowState)
			processTrackingId := ID.Push(executionId).Push(pi.ProcessInstanceId)
			processWfState.Id = processTrackingId

			if err := c.PublishWorkflowState(ctx, subj.NS(messages.WorkflowProcessExecute, subj.GetNS(ctx)), processWfState); err != nil {
				return fmt.Errorf("publish workflow timed process execute: %w", err)
			}
			if err := c.historyOperations.Record(ctx, ns, exec, model.ProcessHistoryType_processExecute); err != nil {
				log.Error("start events record process start", "error", err)
				return fmt.Errorf("publish initial traversal: %w", err)
			}
			if err := c.PublishWorkflowState(ctx, messages.WorkflowTraversalExecute, exec); err != nil {
				log.Error("publish initial traversal", "error", err)
				return fmt.Errorf("publish initial traversal: %w", err)
			}
		}

		// wait for all paths to be started
		close(errs)
		if err := <-errs; err != nil {
			reterr = engineErr(ctx, "initial traversal", err,
				slog.String(keys.ParentInstanceElementID, parentElID),
				slog.String(keys.ParentProcessInstanceID, parentpiID),
				slog.String(keys.WorkflowName, workflowName),
				slog.String(keys.WorkflowID, wfID),
			)
			return reterr
		}
	}
	return nil
}

func (c *Operations) rollBackLaunch(ctx context.Context, e *model.Execution) {
	log := logx.FromContext(ctx)
	log.Info("rolling back workflow launch")
	partition := e.Partition
	if partition == "" {
		partition = constants.DEFAULT
	}
	err := c.PublishWorkflowState(ctx, messages.WorkflowExecutionAbort, &model.WorkflowState{
		//Id:           []string{e.WorkflowInstanceId},
		Id:           []string{e.ExecutionId},
		ExecutionId:  e.ExecutionId,
		WorkflowName: e.WorkflowName,
		Partition:    partition,
		WorkflowId:   e.WorkflowId,
		State:        model.CancellationState_terminated,
	})
	if err != nil {
		log.Error("workflow fatally terminated, however the termination signal could not be sent", "error", err)
	}
}

// CancelProcessInstance cancels a workflow instance with a reason.
func (c *Operations) CancelProcessInstance(ctx context.Context, state *model.WorkflowState) error {
	if state.State == model.CancellationState_executing {
		return fmt.Errorf("executing is an invalid cancellation state: %w", errors.ErrInvalidState)
	}
	if err := c.xDestroyProcessInstance(ctx, state); err != nil {
		return fmt.Errorf("cancel workflow instance: %w", errors.ErrCancelFailed)
	}
	return nil
}

// CompleteManualTask completes a manual workflow task
func (c *Operations) CompleteManualTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error {
	el, err := c.getElement(ctx, job)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	job.Vars = newvars
	err = vars.CheckVars(ctx, c.exprEngine, job, el)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	if err := c.PublishWorkflowState(ctx, messages.WorkflowJobManualTaskComplete, job); err != nil {
		return fmt.Errorf("complete manual task: publish manual task complete message: %w", err)
	}
	return nil
}

// CompleteServiceTask completes a workflow service task
func (c *Operations) CompleteServiceTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error {
	ns := subj.GetNS(ctx)
	if job.State != model.CancellationState_compensating {
		if _, err := c.historyOperations.GetItem(ctx, ns, job.ProcessInstanceId, common.TrackingID(job.Id).ParentID(), model.ProcessHistoryType_activityExecute); errors2.Is(err, jetstream.ErrKeyNotFound) {
			if err := c.PublishWorkflowState(ctx, subj.NS(messages.WorkflowJobServiceTaskAbort, subj.GetNS(ctx)), job); err != nil {
				return fmt.Errorf("complete service task: publish workflow state: %w", err)
			}
			return nil
		} else if err != nil {
			return fmt.Errorf("complete service task: get old state: %w", err)
		}
	}
	el, err := c.getElement(ctx, job)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	job.Vars = newvars
	err = vars.CheckVars(ctx, c.exprEngine, job, el)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	if err := c.PublishWorkflowState(ctx, messages.WorkflowJobServiceTaskComplete, job); err != nil {
		return fmt.Errorf("complete service task: publish service task complete message: %w", err)
	}
	return nil
}

// CompleteSendMessageTask completes a send message task
func (c *Operations) CompleteSendMessageTask(ctx context.Context, job *model.WorkflowState, newvars []byte) error {
	_, err := c.getElement(ctx, job)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	if err := c.PublishWorkflowState(ctx, messages.WorkflowJobSendMessageComplete, job); err != nil {
		return fmt.Errorf("complete send message task: publish send message complete nats message: %w", err)
	}
	return nil
}

// CompleteUserTask completes and closes a user task with variables
func (c *Operations) CompleteUserTask(ctx context.Context, jobId string) error {
	job, err := c.GetJob(ctx, jobId)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: fmt.Errorf("get job: %w", err)}
	}
	el, err := c.getElement(ctx, job)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: fmt.Errorf("get job definition: %w", err)}
	}
	ns := subj.GetNS(ctx)
	nsKVs, err := c.natsService.KvsFor(ctx, ns)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: fmt.Errorf("get KVs: %w", err)}
	}
	taskState := &model.TaskState{Id: jobId, Owner: ctx.Value(ctxkey.SharUser).(string)}
	if err := common.LoadObj(ctx, nsKVs.WfUserTaskState, jobId, taskState); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("task not in progress: %w", err)
	} else if err != nil {
		return fmt.Errorf("load task state: %w", err)
	}
	if taskState.Owner != ctx.Value(ctxkey.SharUser).(string) {
		return fmt.Errorf("task unavailable: %w", errors.ErrTaskLocked)
	}
	job.Vars = taskState.Vars
	err = vars.CheckVars(ctx, c.exprEngine, job, el)
	if err != nil {
		return &errors.ErrWorkflowFatal{Err: err}
	}
	if err := c.PublishWorkflowState(ctx, messages.WorkflowJobUserTaskComplete, job); err != nil {
		return fmt.Errorf("complete user task: publish user task complete message: %w", err)
	}
	if err := c.closeUserTask(ctx, common.TrackingID(job.Id).ID()); err != nil {
		return fmt.Errorf("complete user task: close user task: %w", err)
	}
	return nil
}

// SaveUserTask saves the user task's state, either by overwriting or merging with existing state based on the `overwrite` flag.
func (s *Operations) SaveUserTask(ctx context.Context, id string, b []byte, overwrite bool) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get kvs: %w", err)
	}
	oldVars := model2.NewServerVars()
	taskState := &model.TaskState{}
	if err := common.LoadObj(ctx, nsKVs.WfUserTaskState, id, taskState); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("load task state: %w", errors.ErrTaskNotOpen)
	} else if err != nil {
		return fmt.Errorf("load task state: %w", err)
	}
	newVars := model2.NewServerVars()
	if err := newVars.Decode(ctx, b); err != nil {
		return fmt.Errorf("decode new vars: %w", err)
	}
	if overwrite {
		oldVars = newVars
	} else {
		for k, v := range newVars.Vals {
			oldVars.Vals[k] = v
		}
	}
	b, err = oldVars.Encode(ctx)
	if err != nil {
		return fmt.Errorf("encode vars: %w", err)
	}
	if err := common.SaveObj(ctx, nsKVs.WfUserTaskState, id, &model.TaskState{Vars: b, Id: id, Owner: taskState.Owner}); err != nil {
		return fmt.Errorf("save overwritten task state: %w", err)
	}
	return nil
}

// ProcessTasks iterates over service tasks in the processes of a given workflow setting, validating them and setting their uid into their element definitions
func (s *Operations) ProcessTasks(ctx context.Context, wf *model.Workflow, wfProcessMappingFn WorkflowProcessMappingFn) error {
	return s.workflowOperations.ProcessTasks(ctx, wf, wfProcessMappingFn)
}

// WorkflowProcessMappingFn defines the type of a function that creates a workflow to process mapping
type WorkflowProcessMappingFn func(ctx context.Context, wf *model.Workflow, i *model.Process) (uint64, error)

// NoOpWorkFlowProcessMappingFn no op workflow to process mapping fn
func NoOpWorkFlowProcessMappingFn(_ context.Context, _ *model.Workflow, _ *model.Process) (uint64, error) {
	return 0, nil
}

// ServiceTaskConsumerFn defines the type of a function that ensures existence of a service task consumer
type ServiceTaskConsumerFn func(ctx context.Context, taskSpec *model.TaskSpec) error

// NoOpServiceTaskConsumerFn no op service task consumer fn
func NoOpServiceTaskConsumerFn(_ context.Context, _ *model.TaskSpec) error {
	return nil
}

// forEachStartElement finds all start elements for a given process and executes a function on the element.
func forEachTimedStartElement(pr *model.Process, fn func(element *model.Element) error) error {
	for _, i := range pr.Elements {
		if i.Type == element.TimedStartEvent {
			err := fn(i)
			if err != nil {
				return fmt.Errorf("timed start event execution: %w", err)
			}
		}
	}
	return nil
}

/*
// getWorkflowIDFor - get the workflow ID a process is associated with
func (s *Operations) getWorkflowIDFor(ctx context.Context, processId string) (string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	wp := &model.WorkflowProcess{}
	if err := common.LoadObj(ctx, nsKVs.WfProcess, processId, wp); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return "", fmt.Errorf(fmt.Sprintf("get workflow name for process %s: %%w", processId), errors.ErrProcessNotFound)
	} else if err != nil {
		return "", fmt.Errorf("load workflow name for process: %w", err)
	} else {
		return wp.WorkflowID, nil
	}
}
*/
// createExecution given a workflow, starts a new execution and returns its ID
func (s *Operations) createExecution(ctx context.Context, execution *model.Execution) (*model.Execution, error) {
	executionID := ksuid.New().String()
	log := logx.FromContext(ctx)
	log.DebugContext(ctx, "creating execution", slog.String(keys.ExecutionID, executionID))
	execution.ExecutionId = executionID
	execution.ProcessInstanceId = []string{}

	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	wf, err := s.workflowOperations.GetWorkflow(ctx, execution.WorkflowId)

	if err := common.SaveObj(ctx, nsKVs.WfExecution, executionID, execution); err != nil {
		return nil, fmt.Errorf("save execution object to KV: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow object from KV: %w", err)
	}
	for _, m := range wf.Messages {
		if err := setup.EnsureBucket(ctx, s.natsService.Js, jetstream.KeyValueConfig{
			Bucket:      subj.NS("MsgTx_%s_", subj.GetNS(ctx)) + m.Name,
			Description: "Message transmit for " + m.Name,
		}, s.natsService.StorageType, func(_ *jetstream.KeyValueConfig) {}); err != nil {
			return nil, fmt.Errorf("ensuring bucket '%s':%w", m.Name, err)
		}
	}
	return execution, nil
}

// GetExecution retrieves an execution given its ID.
func (s *Operations) GetExecution(ctx context.Context, executionID string) (*model.Execution, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	e := &model.Execution{}
	if err := common.LoadObj(ctx, nsKVs.WfExecution, executionID, e); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("get execution failed to load object: %w", errors.ErrExecutionNotFound)
	} else if err != nil {
		return nil, fmt.Errorf("load execution from KV: %w", err)
	}
	return e, nil
}

// xDestroyProcessInstance terminates a running process instance with a cancellation reason and error
func (s *Operations) xDestroyProcessInstance(ctx context.Context, state *model.WorkflowState) error {
	log := logx.FromContext(ctx)
	log.Info("destroying process instance", slog.String(keys.ProcessInstanceID, state.ProcessInstanceId))

	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	// TODO: soft error
	execution, err := s.GetExecution(ctx, state.ExecutionId)
	if err != nil {
		return fmt.Errorf("x destroy process instance, get execution: %w", err)
	}
	pi, err := s.GetProcessInstance(ctx, state.ProcessInstanceId)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("x destroy process instance, get process instance: %w", err)
	}
	err = s.destroyProcessInstance(ctx, state, pi.ProcessInstanceId, execution.ExecutionId)
	if err != nil {
		return fmt.Errorf("x destroy process instance, kill process instance: %w", err)
	}
	// get the workflow
	wf := &model.Workflow{}
	if execution.WorkflowId != "" {
		if err := common.LoadObj(ctx, nsKVs.Wf, execution.WorkflowId, wf); err != nil {
			log.Warn("fetch workflow definition",
				slog.String(keys.ExecutionID, execution.ExecutionId),
				slog.String(keys.WorkflowID, execution.WorkflowId),
				slog.String(keys.WorkflowName, wf.Name),
			)
		}
	}
	tState := common.CopyWorkflowState(state)

	if tState.Error != nil {
		tState.State = model.CancellationState_errored
	}

	return nil
}

func (s *Operations) deleteExecution(ctx context.Context, state *model.WorkflowState) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if err := nsKVs.WfExecution.Delete(ctx, state.ExecutionId); err != nil && !errors2.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("delete workflow instance: %w", err)
	}

	//TODO: Loop through all messages checking for process subscription and remove

	return nil
}

// getWorkflowVersions queries the workflow versions table for the latest entry
func (s *Operations) getWorkflowVersions(ctx context.Context, partitionedWorkflowName string) (*model.WorkflowVersions, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	wfVers := &model.WorkflowVersions{}
	if err := common.LoadObj(ctx, nsKVs.WfVersion, partitionedWorkflowName, wfVers); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("get latest workflow version: %w", errors.ErrWorkflowNotFound)
	} else if err != nil {
		return nil, fmt.Errorf("load object whist getting latest versiony: %w", err)
	} else {
		return wfVers, nil
	}
}

// createJob stores a workflow task state for user tasks.
func (s *Operations) createJob(ctx context.Context, job *model.WorkflowState) (string, error) {
	//TODO move into engine.go
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	tid := ksuid.New().String()
	job.Id = common.TrackingID(job.Id).Push(tid)
	if err := common.SaveObj(ctx, nsKVs.Job, tid, job); err != nil {
		return "", fmt.Errorf("save job to KV: %w", err)
	}
	return tid, nil
}

// GetJob gets a workflow task state.
func (s *Operations) GetJob(ctx context.Context, trackingID string) (*model.WorkflowState, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	job := &model.WorkflowState{}
	if err := common.LoadObj(ctx, nsKVs.Job, trackingID, job); err == nil {
		return job, nil
	} else if errors2.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("load job: %w", errors.ErrJobNotFound)
	} else if err != nil {
		return nil, fmt.Errorf("load job from KV: %w", err)
	} else {
		return job, nil
	}
}

// DeleteJob removes a workflow task state.
func (s *Operations) DeleteJob(ctx context.Context, trackingID string) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if err := common.Delete(ctx, nsKVs.Job, trackingID); err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	return nil
}

var emptyVars = model.NewVars()

// OpenUserTask opens a user task by its ID and owner, ensuring the task is not locked by another owner.
func (s *Operations) OpenUserTask(ctx context.Context, id string, owner string) ([]byte, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	_, err = s.GetJob(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	empty, err := emptyVars.Encode(ctx)
	if err != nil {
		return nil, fmt.Errorf("encode empty vars: %w", err)
	}
	state := &model.TaskState{Id: id, Owner: owner, Vars: empty}
	if err := common.LoadObj(ctx, nsKVs.WfUserTaskState, id, state); err == nil {
		if state.Owner == owner {
			return state.Vars, nil
		}
		return nil, fmt.Errorf("load task: %w", errors.ErrTaskLocked)
	} else if errors2.Is(err, jetstream.ErrKeyNotFound) {
		if err := common.CreateObj(ctx, nsKVs.WfUserTaskState, id, state); err != nil {
			return nil, fmt.Errorf("create workflow task state: %w", err)
		}
		return state.Vars, nil
	} else if err != nil {
		return nil, fmt.Errorf("get workflow task state: %w", err)
	}
	return nil, fmt.Errorf("open task: %w", errors.ErrTaskLocked)
}

// ListUserTasks lists user tasks based on the specified owner or group and returns results to the provided channel.
func (s *Operations) ListUserTasks(ctx context.Context, owner string, group string) <-chan data.Result[*model.ListUserTasksResponse] {
	ns := subj.GetNS(ctx)
	res := make(chan data.Result[*model.ListUserTasksResponse])
	go func() {
		defer close(res)
		var states <-chan data.Result[*model.WorkflowState]
		if len(owner) != 0 {
			states = s.indexer.QueryByUser(ctx, ns, owner)
		} else {
			states = s.indexer.QueryByGroup(ctx, ns, group)
		}
		specMap := make(map[string]string)
		for state := range states {
			if state.Err != nil {
				res <- data.Result[*model.ListUserTasksResponse]{Err: fmt.Errorf("list user tasks: %w", state.Err)}
				return
			}
			if state.Value == nil {
				return
			}
			specId, ok := specMap[state.Value.WorkflowId+"\u001C"+state.Value.ElementId]
			if !ok {
				elem, err := s.getElement(ctx, state.Value)
				if err != nil {
					res <- data.Result[*model.ListUserTasksResponse]{Err: fmt.Errorf("get workflow for indexItem: %w", err)}
					return
				}
				specId = *elem.Version
				specMap[state.Value.WorkflowId+"\u001C"+state.Value.ElementId] = specId
			}

			res <- data.Result[*model.ListUserTasksResponse]{Value: &model.ListUserTasksResponse{
				Id:       common.TrackingID(state.Value.Id).ID(),
				SpecUid:  specId,
				State:    state.Value.Vars,
				LockedBy: "",
			}}
		}
	}()
	return res
}

// ListExecutions returns a list of running workflows and versions given a workflow Name
func (s *Operations) ListExecutions(ctx context.Context, workflowName string, partition string) <-chan data.Result[*model.ListExecutionItem] {
	ret := make(chan data.Result[*model.ListExecutionItem])
	if partition == "" {
		partition = constants.DEFAULT
	}
	go func() {
		defer close(ret)
		log := logx.FromContext(ctx)

		ns := subj.GetNS(ctx)
		nsKVs, err := s.natsService.KvsFor(ctx, ns)
		if err != nil {
			err2 := fmt.Errorf("get KVs for ns %s: %w", ns, err)
			log.Error("list exec get KVs", "error", err)
			ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("get nats kvs: %w", err2)}
			return
		}

		ver := make(map[string]*model.WorkflowVersion)
		if workflowName != "" {
			wfv := &model.WorkflowVersions{}
			if err := common.LoadObj(ctx, nsKVs.WfVersion, common2.JoinWithDot([]string{partition, workflowName}), wfv); err != nil {
				ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("load workflow versions: %w", err)}
				return
			}

			for _, v := range wfv.Version {
				ver[v.Id] = v
			}
		}

		ks, err := nsKVs.WfExecution.Keys(ctx)
		if errors2.Is(err, jetstream.ErrNoKeysFound) {
			ks = []string{}
		} else if err != nil {
			log.Error("obtaining keys", "error", err)
			ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("get execution keys: %w", err)}
			return
		}
		for _, k := range ks {
			v := &model.Execution{}
			err := common.LoadObj(ctx, nsKVs.WfExecution, k, v)
			if _, ok := ver[v.WorkflowId]; workflowName == "" || ok {
				if err != nil && errors2.Is(err, jetstream.ErrKeyNotFound) {
					ret <- data.Result[*model.ListExecutionItem]{Err: fmt.Errorf("load execution: %w", err)}
					log.Error("loading object", "error", err)
					return
				}

				ret <- data.Result[*model.ListExecutionItem]{Value: &model.ListExecutionItem{
					Id:      k,
					Version: v.WorkflowId,
				}}
			}
		}
	}()
	return ret
}

// ListExecutionProcesses gets the current processIDs for an execution.
func (s *Operations) ListExecutionProcesses(ctx context.Context, id string) ([]string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	v := &model.Execution{}
	err = common.LoadObj(ctx, nsKVs.WfExecution, id, v)
	if err != nil {
		return nil, fmt.Errorf("load execution from KV: %w", err)
	}
	return v.ProcessInstanceId, nil
}

// PublishWorkflowState publishes a SHAR state object to a given subject
func (s *Operations) PublishWorkflowState(ctx context.Context, stateName string, state *model.WorkflowState, headers ...natz.MsgHeader) error {
	if err := publishWorkflowState(ctx, s.natsService.Publisher, stateName, state, headers...); err != nil {
		return fmt.Errorf("publish workflow state: %w", err)
	}
	return nil
}

func publishWorkflowState(ctx context.Context, publisher *natz.Publisher, stateName string, state *model.WorkflowState, headers ...natz.MsgHeader) error {
	pubHeaders := make([]natz.MsgHeader, 0, len(headers)+4)
	pubHeaders = append(pubHeaders, headers...)
	pubHeaders = append(pubHeaders, []natz.MsgHeader{
		natz.SetMessageHeader("Type", "*model.WorkflowState"),
		natz.TraceParentFromCtxToNatsHeader(ctx, state.TraceParent),
		natz.CtxVarsToNatsHeader(ctx),
		natz.SetMessageHeader(header.SharNamespace, subj.GetNS(ctx)),
	}...)

	state.UnixTimeNano = time.Now().UnixNano()
	err := publisher.Publish(ctx, subj.NS(stateName, subj.GetNS(ctx)), pubHeaders, natz.ProtoSerializer(state))
	if err != nil {
		return fmt.Errorf("publish message: %w", err)
	}

	return nil
}

// SignalFatalErrorTeardown publishes a FatalError message on FatalErr of a process in a workflow with a Teardown strategy
func (s *Operations) SignalFatalErrorTeardown(ctx context.Context, state *model.WorkflowState, log *slog.Logger) {
	s.signaFatalError(ctx, state, log, model.HandlingStrategy_TearDown)
}

// SignalFatalErrorPause publishes a FatalError message on FatalErr of a process in a workflow with a Pause strategy
func (s *Operations) SignalFatalErrorPause(ctx context.Context, state *model.WorkflowState, log *slog.Logger) {
	s.signaFatalError(ctx, state, log, model.HandlingStrategy_Pause)
}

func (s *Operations) signaFatalError(ctx context.Context, state *model.WorkflowState, log *slog.Logger, handlingStrategy model.HandlingStrategy) {
	fataError := &model.FatalError{
		HandlingStrategy: handlingStrategy,
		WorkflowState:    state,
	}
	err := s.PublishMsg(ctx, subj.NS(messages.WorkflowSystemProcessFatalError, subj.GetNS(ctx))+"."+state.ProcessId, fataError)
	if err != nil {
		log.Error("failed publishing fatal err", "err", err)
	}
}

// PublishMsg publishes a proto message.
func (s *Operations) PublishMsg(ctx context.Context, subject string, msg proto.Message) error {
	err := s.natsService.Publisher.Publish(ctx, subject, []natz.MsgHeader{
		natz.CtxVarsToNatsHeader(ctx),
		natz.SetMessageHeader(header.SharNamespace, subj.GetNS(ctx)),
	}, natz.ProtoSerializer(msg))
	if err != nil {
		return fmt.Errorf("publish message: %w", err)
	}

	return nil
}

// getElement gets the definition for the current element given a workflow state.
func (s *Operations) getElement(ctx context.Context, state *model.WorkflowState) (*model.Element, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	wf := &model.Workflow{}
	if err := common.LoadObj(ctx, nsKVs.Wf, state.WorkflowId, wf); errors2.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("load object during get element: %w", err)
	}
	els := common.ElementTable(wf)
	if el, ok := els[state.ElementId]; ok {
		return el, nil
	}
	return nil, fmt.Errorf("get element failed to locate %s: %w", state.ElementId, errors.ErrElementNotFound)
}

// hasValidProcess - checks for a valid process and instance for a workflow process and instance ids
func (s *Operations) hasValidProcess(ctx context.Context, processInstanceId, executionId string) (*model.ProcessInstance, *model.Execution, error) {
	execution, err := s.hasValidExecution(ctx, executionId)
	if err != nil {
		return nil, nil, err
	}
	pi, err := s.GetProcessInstance(ctx, processInstanceId)
	if errors2.Is(err, errors.ErrProcessInstanceNotFound) {
		return nil, nil, fmt.Errorf("orphaned activity: %w", err)
	}
	if err != nil {
		return nil, nil, err
	}
	return pi, execution, err
}

// hasValidExecution checks to see whether an execution exists for the executionId
func (s *Operations) hasValidExecution(ctx context.Context, executionId string) (*model.Execution, error) {
	execution, err := s.GetExecution(ctx, executionId)
	if errors2.Is(err, errors.ErrExecutionNotFound) {
		return nil, fmt.Errorf("orphaned activity: %w", err)
	}
	if err != nil {
		return nil, err
	}
	return execution, err
}

func remove[T comparable](slice []T, member T) []T {
	for i, v := range slice {
		if v == member {
			slice = append(slice[:i], slice[i+1:]...)
			break
		}
	}
	return slice
}

// closeUserTask removes a completed user task.
func (s *Operations) closeUserTask(ctx context.Context, trackingID string) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	job := &model.WorkflowState{}
	if err := common.LoadObj(ctx, nsKVs.Job, trackingID, job); err != nil {
		return fmt.Errorf("load job when closing user task: %w", err)
	}

	// TODO: abstract group and user names, return all errors
	var retErr error
	allIDs := append(job.Owners, job.Groups...)
	for _, i := range allIDs {
		if err := common.UpdateObj(ctx, nsKVs.WfUserTasks, i, &model.UserTasks{}, func(msg *model.UserTasks) (*model.UserTasks, error) {
			msg.Id = remove(msg.Id, trackingID)
			return msg, nil
		}); err != nil {
			retErr = fmt.Errorf("faiiled to update user tasks object when closing user task: %w", err)
		}
	}
	return retErr
}

func (s *Operations) createUserTask(ctx context.Context, state *model.WorkflowState) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if err := common.SaveObj(ctx, nsKVs.WfUserTasks, common.TrackingID(state.Id).ID(), state); err != nil {
		return fmt.Errorf("create user task object: %w", err)
	}
	return nil
}

// GetUserTaskIDs gets a list of tasks given an owner.
func (s *Operations) GetUserTaskIDs(ctx context.Context, owner string) (*model.UserTasks, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	ut := &model.UserTasks{}
	if err := common.LoadObj(ctx, nsKVs.WfUserTasks, owner, ut); err != nil {
		return nil, fmt.Errorf("load user task IDs: %w", err)
	}
	return ut, nil
}

// OwnerID gets a unique identifier for a task owner.
func (s *Operations) OwnerID(ctx context.Context, name string) (string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if name == "" {
		name = "AnyUser"
	}
	nm, err := nsKVs.OwnerID.Get(ctx, name)
	if err != nil && !errors2.Is(err, jetstream.ErrKeyNotFound) {
		return "", fmt.Errorf("get owner id: %w", err)
	}
	if nm == nil {
		id := ksuid.New().String()
		if _, err := nsKVs.OwnerID.Put(ctx, name, []byte(id)); err != nil {
			return "", fmt.Errorf("write owner ID: %w", err)
		}
		if _, err = nsKVs.OwnerName.Put(ctx, id, []byte(name)); err != nil {
			return "", fmt.Errorf("store owner name in kv: %w", err)
		}
		return id, nil
	}
	return string(nm.Value()), nil
}

// OwnerName retrieves an owner name given an ID.
func (s *Operations) OwnerName(ctx context.Context, id string) (string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	nm, err := nsKVs.OwnerName.Get(ctx, id)
	if err != nil {
		return "", fmt.Errorf("get owner name for id: %w", err)
	}
	return string(nm.Value()), nil
}

// createProcessInstance creates a new instance of a process and attaches it to the workflow instance.
func (s *Operations) createProcessInstance(ctx context.Context, executionId string, parentProcessID string, parentElementID string, processId string, workflowId string, headers []byte) (*model.ProcessInstance, error) {
	id := ksuid.New().String()
	pi := &model.ProcessInstance{
		ProcessInstanceId: id,
		ProcessId:         processId,
		ParentProcessId:   &parentProcessID,
		ParentElementId:   &parentElementID,
		ExecutionId:       executionId,
		Headers:           headers,
	}

	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	wf, err := s.workflowOperations.GetWorkflow(ctx, workflowId)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	pi.WorkflowName = wf.Name
	partition := wf.Partition
	if partition == "" {
		partition = constants.DEFAULT
	}
	pi.Partition = partition
	pi.WorkflowId = workflowId
	pi.Headers = headers
	err = common.SaveObj(ctx, nsKVs.WfProcessInstance, pi.ProcessInstanceId, pi)
	if err != nil {
		return nil, fmt.Errorf("save process instance: %w", err)
	}

	if err = s.natsService.Publisher.Publish(ctx, subj.NS(messages.WorkflowSystemProcessCreate, ns), []natz.MsgHeader{
		natz.AddMessageHeader(header.ProtoFullName, string(pi.ProtoReflect().Descriptor().FullName())),
		natz.AddMessageHeader("Type", reflect.TypeOf(pi).String()),
	}, natz.ProtoSerializer(pi)); err != nil {
		return nil, fmt.Errorf("publish process instance system message to nats: %w", err)
	}
	if _, err := s.addExecutionProcessInstance(ctx, executionId, pi.ProcessInstanceId); err != nil {
		return nil, fmt.Errorf("add process instance to execution: %w", err)
	}
	return pi, nil
}

func (s *Operations) addExecutionProcessInstance(ctx context.Context, executionId string, processInstanceId string) (*model.Execution, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	exec, err := s.GetExecution(ctx, executionId)
	if err != nil {
		return nil, fmt.Errorf("get execution: %w", err)
	}
	err = common.UpdateObj(ctx, nsKVs.WfExecution, executionId, exec, func(v *model.Execution) (*model.Execution, error) {
		v.ProcessInstanceId = append(v.ProcessInstanceId, processInstanceId)
		return v, nil
	})
	if err != nil {
		return nil, fmt.Errorf("update execution: %w", err)
	}
	return exec, nil
}

func (s *Operations) completeExecutionProcessInstance(ctx context.Context, executionID string, processInstanceId string) (*model.Execution, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	e := &model.Execution{}
	err = common.UpdateObj(ctx, nsKVs.WfExecution, executionID, e, func(v *model.Execution) (*model.Execution, error) {
		v.ProcessInstanceId = remove(v.ProcessInstanceId, processInstanceId)
		v.CompletedProcessInstanceId = append(v.CompletedProcessInstanceId, processInstanceId)
		return v, nil
	})
	if err != nil {
		return nil, fmt.Errorf("update execution: %w", err)
	}
	return e, nil
}

// GetProcessInstance returns a process instance for a given process ID
func (s *Operations) GetProcessInstance(ctx context.Context, processInstanceID string) (*model.ProcessInstance, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	pi := &model.ProcessInstance{}
	err = common.LoadObj(ctx, nsKVs.WfProcessInstance, processInstanceID, pi)
	if errors2.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("load instance: %w", errors.ErrProcessInstanceNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("load instance: %w", err)
	}
	return pi, nil
}

// destroyProcessInstance deletes a process instance and removes the workflow instance dependent on all process instances being satisfied.
func (s *Operations) destroyProcessInstance(ctx context.Context, state *model.WorkflowState, processInstanceId string, executionId string) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	e, err := s.completeExecutionProcessInstance(ctx, executionId, processInstanceId)
	if err != nil {
		return fmt.Errorf("complete execution process instance: %w", err)
	}

	if err != nil {
		return fmt.Errorf("update execution: %w", err)
	}
	err = common.Delete(ctx, nsKVs.WfProcessInstance, processInstanceId)
	// TODO: Key not found
	if err != nil {
		return fmt.Errorf("delete process instance: %w", err)
	}

	if err := s.PublishWorkflowState(ctx, messages.WorkflowProcessTerminated, state); err != nil {
		return fmt.Errorf("initiaite completing workflow instance: %w", err)
	}
	if len(e.ProcessInstanceId) == 0 {
		if err := s.PublishWorkflowState(ctx, messages.WorkflowExecutionComplete, state); err != nil {
			return fmt.Errorf("initiaite completing workflow instance: %w", err)
		}
	}
	return nil
}

// DeprecateTaskSpec deprecates one or more task specs by ID.
func (s *Operations) DeprecateTaskSpec(ctx context.Context, uid []string) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	for _, u := range uid {
		ts := &model.TaskSpec{}
		err := common.UpdateObj(ctx, nsKVs.WfTaskSpec, u, ts, func(v *model.TaskSpec) (*model.TaskSpec, error) {
			if v.Behaviour == nil {
				v.Behaviour = &model.TaskBehaviour{}
			}
			v.Behaviour.Deprecated = true
			return v, nil
		})
		if err != nil {
			return fmt.Errorf("deprecate task spec update task: %w", err)
		}
	}
	return nil
}

// checkProcessTaskDeprecation checks if all the tasks in a process have not been deprecated.
func (s *Operations) checkProcessTaskDeprecation(ctx context.Context, workflow *model.Workflow, processId string) error {
	pr := workflow.Process[processId]
	for _, el := range pr.Elements {
		if el.Type == element.ServiceTask {
			st, err := s.GetTaskSpecByUID(ctx, *el.Version)
			if err != nil {
				return fmt.Errorf("get task spec by uid: %w", err)
			}
			if st.Behaviour != nil && st.Behaviour.Deprecated {
				return fmt.Errorf("process %s contains deprecated task %s", processId, el.Execute)
			}
		}
	}
	return nil
}

// ListTaskSpecUIDs lists UIDs of active (and optionally deprecated) tasks specs.
func (s *Operations) ListTaskSpecUIDs(ctx context.Context, deprecated bool) ([]string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	ret := make([]string, 0, 50)
	vers, err := nsKVs.WfTaskSpecVer.Keys(ctx)
	if err != nil {
		return nil, fmt.Errorf("get task spec version keys: %w", err)
	}
	for _, v := range vers {
		ver := &model.TaskSpecVersions{}
		err := common.LoadObj(ctx, nsKVs.WfTaskSpecVer, v, ver)
		if err != nil {
			return nil, fmt.Errorf("get task spec version: %w", err)
		}
		latestVer := ver.Id[len(ver.Id)-1]
		latest, err := s.GetTaskSpecByUID(ctx, latestVer)
		if err != nil {
			return nil, fmt.Errorf("get task spec: %w", err)
		}
		if deprecated || (latest.Behaviour != nil && !latest.Behaviour.Deprecated) {
			ret = append(ret, latestVer)
		}
	}
	return ret, nil
}

// GetProcessIdFor retrieves the processId that a begun by a message start event
func (s *Operations) GetProcessIdFor(ctx context.Context, partitionedStartEventMessageName string) (string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	messageReceivers := &model.MessageReceivers{}
	err = common.LoadObj(ctx, nsKVs.WfMsgTypes, partitionedStartEventMessageName, messageReceivers)

	if errors2.Is(err, jetstream.ErrKeyNotFound) || messageReceivers.MessageReceiver == nil || len(messageReceivers.MessageReceiver) == 0 {
		return "", fmt.Errorf("no message receivers for %q: %w", partitionedStartEventMessageName, err)
	}

	for _, recvr := range messageReceivers.MessageReceiver {
		if recvr.ProcessIdToStart != "" {
			return recvr.ProcessIdToStart, nil
		}
	}

	return "", fmt.Errorf("no message receivers for %q: %w", partitionedStartEventMessageName, err)
}

// Heartbeat saves a client status to the client KV.
func (s *Operations) Heartbeat(ctx context.Context, req *model.HeartbeatRequest) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if err := common.SaveObj(ctx, nsKVs.WfClients, req.Host+"-"+req.Id, req); err != nil {
		return fmt.Errorf("heartbeat write to kv: %w", err)
	}
	return nil
}

// Log publishes LogRequest to WorkflowTelemetry Logs subject
func (s *Operations) Log(ctx context.Context, req *model.LogRequest) error {
	if err := s.natsService.Publisher.Publish(ctx, messages.WorkflowTelemetryLog, []natz.MsgHeader{
		natz.AddMessageHeader(header.ProtoFullName, string(req.ProtoReflect().Descriptor().FullName())),
		natz.AddMessageHeader("Type", reflect.TypeOf(req).String()),
	}, natz.ProtoSerializer(req)); err != nil {
		return fmt.Errorf("publish object: %w", err)
	}
	return nil
}

// DeleteNamespace deletes the key-value store for the specified namespace in SHAR.
// It iterates over all the key-value stores and deletes them one by one.
// The function returns nil if all key-value stores are successfully deleted.
func (s *Operations) DeleteNamespace(ctx context.Context, ns string) error {
	lister := s.natsService.Js.KeyValueStores(ctx)
	toDelete := make([]string, 0)
	for i := range lister.Status() {
		toDelete = append(toDelete, i.Bucket())
	}
	for _, bucket := range toDelete {
		err := s.natsService.Js.DeleteKeyValue(ctx, bucket)
		if err != nil {
			return fmt.Errorf("delete key value %s: %w", bucket, err)
		}
	}
	return nil
}

// ListExecutableProcesses returns a list of all the executable processes in SHAR.
// It retrieves the current SHAR namespace from the context and fetches the workflow versions
// for that namespace from the key-value store. It then iterates through each workflow version
// and loads the corresponding workflow. For each process in the workflow, it creates a
// ListExecutableProcessesItem object and populates it with the process name, workflow name,
// and the executable start parameters obtained from the workflow's start events. It sends
// each ListExecutableProcessesItem object to the wch channel.
//
// Parameters:
// - ctx: The context containing the SHAR namespace.
// - wch: The channel for sending the list of executable processes.
// - errs: The channel for sending any errors that occur.
//
// Returns: Nothing. Errors are sent to the errs channel if encountered.
func (s *Operations) ListExecutableProcesses(ctx context.Context, partition string) <-chan data.Result[*model.ListExecutableProcessesItem] {
	res := make(chan data.Result[*model.ListExecutableProcessesItem])
	if partition == "" {
		partition = constants.DEFAULT
	}
	go func() {
		defer close(res)
		ns := subj.GetNS(ctx)
		nsKVs, err := s.natsService.KvsFor(ctx, ns)
		if err != nil {
			res <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("get KVs for ns %s: %w", ns, err)}
			return
		}
		filteredKeysLister, err := nsKVs.WfVersion.ListKeysFiltered(ctx, partition+".>")
		if err != nil {
			res <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("get workflow keys: %w", err)}
			return
		}

		for k := range filteredKeysLister.Keys() {
			wfv := &model.WorkflowVersions{}
			if err := common.LoadObj(ctx, nsKVs.WfVersion, k, wfv); err != nil {
				if errors2.Is(err, jetstream.ErrKeyNotFound) {
					continue
				}
				res <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("load workflow versions: %w", err)}
			}
			latest := wfv.Version[len(wfv.Version)-1]
			wf := &model.Workflow{}
			if err := common.LoadObj(ctx, nsKVs.Wf, latest.Id, wf); err != nil {
				if errors2.Is(err, jetstream.ErrKeyNotFound) {
					continue
				}
				res <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("load workflow: %w", err)}
				return
			}
			for _, p := range wf.Process {
				ret := &model.ListExecutableProcessesItem{Parameter: make([]*model.ExecutableStartParameter, 0)}
				ret.ProcessId = p.Id
				ret.WorkflowName = wf.Name
				startParam := make(map[string]struct{})
				for _, el := range p.Elements {
					if el.Type == element.StartEvent {
						for _, ex := range el.OutputTransform {
							v, err := expression.GetVariables(ctx, s.exprEngine, ex)
							if err != nil {
								res <- data.Result[*model.ListExecutableProcessesItem]{Err: fmt.Errorf("get expression variables: %w", err)}
								return
							}
							for _, n := range v {
								startParam[n.Name] = struct{}{}
							}
						}
					}
					for n := range startParam {
						ret.Parameter = append(ret.Parameter, &model.ExecutableStartParameter{Name: n})
					}
				}
				res <- data.Result[*model.ListExecutableProcessesItem]{Value: ret}
			}
		}
	}()
	return res
}

// startJob launches a user/service task
func (s *Operations) startJob(ctx context.Context, subject string, job *model.WorkflowState, el *model.Element, v []byte) error {
	job.Execute = &el.Execute
	// el.Version is only used for versioned tasks such as service tasks
	if el.Version != nil {
		job.ExecuteVersion = *el.Version
	}
	// skip if this job type requires no input transformation
	if el.Type != element.MessageIntermediateCatchEvent {
		job.Vars = nil
		if err := vars.InputVars(ctx, s.exprEngine, v, &job.Vars, el.InputTransform); err != nil {
			return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job failed to get input variables: %w", err)}
		}
	}
	// if this is a user task, find out who can perform it
	if el.Type == element.UserTask {
		vx := model2.NewServerVars()
		if err := vx.Decode(ctx, v); err != nil {
			return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job failed to decode input variables: %w", err)}
		}

		owners, err := s.evaluateOwners(ctx, el.Candidates, vx)
		if err != nil {
			return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job: evaluate owners: %w", err)}
		}
		groups, err := s.evaluateOwners(ctx, el.CandidateGroups, vx)
		if err != nil {
			return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job failed to evaluate groups: %w", err)}
		}

		job.Owners = owners
		job.Groups = groups
	}
	if el.Type == element.ServiceTask {
		def, err := s.GetTaskSpecByUID(ctx, *el.Version)
		if err != nil {
			return fmt.Errorf("get task spec by uid: %w", err)
		}
		if def.Behaviour != nil && def.Behaviour.Mock {
			subject += ".Mock"
		}
	}

	// create the job
	_, err := s.createJob(ctx, job)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}

	/*
		//Save Iterator State
		common.SaveLargeObj

		// Multi-instance
		if el.Iteration != nil {
			if el.Iteration.Execute == model.ThreadingType_Sequential {
				// Launch as usual, just with iteration parameters
				seqVars, err := vars.Decode(ctx, job.Vars)
				if err != nil {
					return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job failed to decode input variables: %w", err)}
				}
				collection, ok := seqVars[el.Iteration.Collection]
				if !ok {
					return &errors.ErrWorkflowFatal{Err: fmt.Errorf("start job failed to decode input variables: %w", err)}
				}
				seqVars[el.Iteration.Iterator] = getCollectionIndex[collection]
			} else if model.ThreadingType_Parallel {

			}
		}
	*/
	ns := subj.GetNS(ctx)
	// Single instance launch
	if el.Iteration == nil {
		if err := s.PublishWorkflowState(ctx, subj.NS(subject, ns), job); err != nil {
			return fmt.Errorf("start job failed to publish: %w", err)
		}
		if err := s.historyOperations.Record(ctx, ns, job, model.ProcessHistoryType_jobExecute); err != nil {
			return fmt.Errorf("job start failed to record history: %w", err)
		}
		// finally tell the engine that the job is ready for a client
		return nil
	}
	return nil
}

// evaluateOwners builds a list of groups
func (s *Operations) evaluateOwners(ctx context.Context, owners string, vars *model2.ServerVars) ([]string, error) {
	jobGroups := make([]string, 0)
	groups, err := expression.Eval[interface{}](ctx, s.exprEngine, owners, vars.Vals)
	if err != nil {
		return nil, &errors.ErrWorkflowFatal{Err: err}
	}
	switch groups := groups.(type) {
	case string:
		jobGroups = append(jobGroups, groups)
	case []string:
		jobGroups = append(jobGroups, groups...)
	}
	return jobGroups, nil
}

// GetCompensationInputVariables is a method of the Operations struct that retrieves the original input variables
// for a specific process instance and tracking ID. It returns the variables in byte array format.
func (s *Operations) GetCompensationInputVariables(ctx context.Context, processInstanceId string, trackingId string) ([]byte, error) {
	ns := subj.GetNS(ctx)
	entry, err := s.historyOperations.GetItem(ctx, ns, processInstanceId, trackingId, model.ProcessHistoryType_jobExecute)
	if err != nil {
		return nil, fmt.Errorf("get compensation history entry: %w", err)
	}
	return entry.WorkflowState.Vars, nil
}

// GetCompensationOutputVariables is a method of the Operations struct that retrieves the original output variables
// of a compensation history entry for a specific process instance and tracking ID.
// It returns the output variables as a byte array.
func (s *Operations) GetCompensationOutputVariables(ctx context.Context, processInstanceId string, trackingId string) ([]byte, error) {
	ns := subj.GetNS(ctx)
	entry, err := s.historyOperations.GetItem(ctx, ns, processInstanceId, trackingId, model.ProcessHistoryType_jobComplete)
	if err != nil {
		return nil, fmt.Errorf("get compensation history entry: %w", err)
	}
	return entry.WorkflowState.Vars, nil
}

// HandleWorkflowError handles a workflow error by looking up the error definitions in the workflow,
// determining the appropriate action, and publishing the necessary workflow state updates.
// It returns an error if there was an issue retrieving the workflow definition, if the workflow
// doesn't support the specified error code.
func (c *Operations) HandleWorkflowError(ctx context.Context, errorCode string, inVars []byte, state *model.WorkflowState, errorIfUnhandled bool, source model.WorkflowErrorSource) error {
	errHandler, wfErr, err := c.locateHandler(ctx, state, errorCode)
	if err != nil {
		return c.noErrorHandlerFound(ctx, err, errorIfUnhandled, state)
	}
	wf, err := c.workflowOperations.GetWorkflow(ctx, errHandler.workflowId)
	if err != nil {
		return fmt.Errorf("get workflow definition for handle workflow error: %w", err)
	}

	process := wf.Process[errHandler.processId]
	elem := common.SeekElement(wf, errHandler.elementId)

	slog.InfoContext(ctx, "handling workflow error", "process.Id", process.Id, "elem.Name", elem.Name, "errHandler", errHandler)

	if isSubProcessErrorHandler(errHandler) {
		slog.InfoContext(ctx, "workflow process error traversal to ", "elementId", errHandler.elementId)
		err := c.runProcessErrorHandler(ctx, state, errHandler, process, wf, elem)
		if err != nil {
			return fmt.Errorf("fun sub process error handler: %w ", err)
		}
	} else {
		err := c.runElementErrorHandler(ctx, errHandler, state, elem, wf, wfErr, source, inVars)
		if err != nil {
			return fmt.Errorf("run element error handler: %w ", err)
		}
	}
	// Abort job and activity.
	if err := c.abortJob(ctx, state); err != nil {
		return fmt.Errorf("abort job: %w", err)
	}
	// Abort the current process instance if we are not starting a new one.
	if err := c.AbortProcess(ctx, state, errHandler.processInstanceId); err != nil {
		return fmt.Errorf("abort process: %w", err)
	}
	return nil
}

func (c *Operations) noErrorHandlerFound(ctx context.Context, err error, errorIfUnhandled bool, state *model.WorkflowState) error {
	if errors2.Is(err, errors.ErrUnhandledWorkflowError) {
		if errorIfUnhandled {
			return err
		}
		taskDef, err2 := c.GetTaskSpecByUID(ctx, state.ExecuteVersion)
		if err2 != nil {
			return fmt.Errorf("get task spec by uid: %w", err2)
		}
		handlingStrategy := model.HandlingStrategy_Pause
		if taskDef.Behaviour != nil && taskDef.Behaviour.DefaultRetry != nil && taskDef.Behaviour.DefaultRetry.DefaultExceeded != nil {
			switch taskDef.Behaviour.DefaultRetry.DefaultExceeded.Action {
			case model.RetryErrorAction_FailWorkflow:
				handlingStrategy = model.HandlingStrategy_TearDown
			}
		}
		state.State = model.CancellationState_errored
		c.signaFatalError(ctx, state, slog.Default(), handlingStrategy)
		return &errors.ErrWorkflowFatal{Err: err}
	}
	return fmt.Errorf("locate error handler: %w", err)
}

func (c *Operations) runProcessErrorHandler(ctx context.Context, state *model.WorkflowState, errHandler *errorHandler, process *model.Process, wf *model.Workflow, elem *model.Element) error {
	oldPi, err := c.GetProcessInstance(ctx, state.ProcessInstanceId)
	if err != nil {
		return fmt.Errorf("get process instance: %w", err)
	}

	if err := c.launchProcess(ctx, common.TrackingID(state.Id).Pop().Pop(), errHandler.processId, process, wf.Partition, wf.Name, errHandler.workflowId, oldPi.ExecutionId, state.Vars, "", "", oldPi.Headers, []*model.Element{elem}); err != nil {
		return fmt.Errorf("launch process: %w", err)
	}
	return nil
}

func (c *Operations) runElementErrorHandler(ctx context.Context, errHandler *errorHandler, state *model.WorkflowState, elem *model.Element, wf *model.Workflow, wfErr *model.Error, source model.WorkflowErrorSource, inVars []byte) error {
	slog.InfoContext(ctx, "workflow element error traversal to ", "elementId", errHandler.elementId)

	newState := common.CopyWorkflowState(state)
	newState.Id = common.TrackingID(state.Id).Pop().Pop()
	newState.WorkflowId = errHandler.workflowId
	newState.ProcessInstanceId = errHandler.processInstanceId
	newState.ElementId = errHandler.elementId
	newState.ProcessId = errHandler.processId
	newState.ElementType = elem.Type
	newState.WorkflowName = wf.Name
	newState.Partition = wf.Partition
	newState.ElementName = elem.Name
	newState.Error = wfErr
	newState.State = model.CancellationState_errored
	if source == model.WorkflowErrorSource_retryFramework {
		ns := subj.GetNS(ctx)
		oldState, err := c.historyOperations.GetItem(ctx, ns, state.ProcessInstanceId, common.TrackingID(state.Id).ParentID(), model.ProcessHistoryType_activityExecute)
		if err != nil {
			return fmt.Errorf("get parent activity history entry: %w", err)
		}
		newState.Vars = oldState.WorkflowState.Vars
	} else {
		if element.IsStartElement(elem.Type) {
			if err := vars.OutputVars(ctx, c.exprEngine, inVars, &newState.Vars, errHandler.outputTransform); err != nil {
				return fmt.Errorf("transform input variables: %w", err)
			}
		} else {
			if err := vars.InputVars(ctx, c.exprEngine, inVars, &newState.Vars, errHandler.outputTransform); err != nil {
				return fmt.Errorf("transform input variables: %w", err)
			}
		}
	}

	if err := c.PublishWorkflowState(ctx, subj.NS(messages.WorkflowTraversalExecute, subj.GetNS(ctx)), newState); err != nil {
		return fmt.Errorf("publish workflow state: %w", err)
	}
	return nil
}

func isSubProcessErrorHandler(errHandler *errorHandler) bool {
	return errHandler.processInstanceId == ""
}

// GetFatalErrors queries the fatal error KV with a key prefix of the format <workflowName>.<executionId>.<processInstanceId>.
// and sends the results down the provided fatalErrs channel.
func (s *Operations) GetFatalErrors(ctx context.Context, keyPrefix string) <-chan data.Result[*model.FatalError] {
	ret := make(chan data.Result[*model.FatalError])
	go func() {
		defer close(ret)
		ns := subj.GetNS(ctx)
		kvs, err := s.natsService.KvsFor(ctx, ns)
		if err != nil {
			ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("get kvs for fatal errors: %w", err)}
			return
		}

		kvFatalError := kvs.WfFatalError
		matchingKeys, err := common.KeyPrefixSearch(ctx, s.natsService.Js, kvFatalError, keyPrefix, common.KeyPrefixResultOpts{Sort: true, ExcludeDeleted: true})
		if err != nil {
			ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("get fatal errors: %w", err)}
			return
		}

		for _, matchingKey := range matchingKeys {
			fatalErr := &model.FatalError{}
			err := common.LoadObj(ctx, kvFatalError, matchingKey, fatalErr)
			if err != nil {
				ret <- data.Result[*model.FatalError]{Err: fmt.Errorf("load fatal errors: %w", err)}
				return
			}
			ret <- data.Result[*model.FatalError]{Value: fatalErr}
		}
	}()
	return ret
}

func getFatalError(ctx context.Context, ops *Operations, processInstanceId, elementId string) (*model.FatalError, error) {
	fatalErrKeyPrefix := fmt.Sprintf("*.*.*.*.%s", processInstanceId)
	fErrs := ops.GetFatalErrors(ctx, fatalErrKeyPrefix)

	var fatalErrsForElementId []*model.FatalError

	for fErr := range fErrs {
		if fErr.Err != nil {
			return nil, fmt.Errorf("retrieving fatal errors for processInstanceId %s, elementId %s: %w", processInstanceId, elementId, fErr.Err)

		}

		if fErr.Value == nil {
			break
		}
		if fErr.Value.WorkflowState.ElementId == elementId {
			fatalErrsForElementId = append(fatalErrsForElementId, fErr.Value)
		}
	}

	if len(fatalErrsForElementId) == 0 {
		return nil, nil
	}
	//there should only be one fatal err for a process instance id/element id pair
	return fatalErrsForElementId[0], nil
}

// RetryActivity publishes the state from a prior FatalError to attempt a retry. Vars are optional and if present, are merged for retry.
func (s *Operations) RetryActivity(ctx context.Context, processInstanceId string, failedElementId string, vars []byte, priorElementId string) error {
	fatalErr, err := getFatalError(ctx, s, processInstanceId, failedElementId)

	if err != nil {
		return fmt.Errorf("getting fatal error to retry: %w", err)
	}

	if fatalErr == nil {
		return fmt.Errorf("unable to find fatal errored workflow to retry")
	}

	var retryState *model.WorkflowState
	if priorElementId == "" {
		retryState = fatalErr.WorkflowState
		if len(vars) != 0 {
			retryState.Vars = vars
		}
	} else {
		ns := subj.GetNS(ctx)
		history, err := s.historyOperations.GetItemsForElement(ctx, ns, processInstanceId, priorElementId)
		if err != nil {
			return fmt.Errorf("get history item for processInstanceId: %s, element id: %s: %w", processInstanceId, failedElementId, err)
		}

		if len(history) == 0 {
			return fmt.Errorf("cannot find prior element to retry")
		}

		retryState = history[0].WorkflowState

		if vars != nil {
			vrs := model2.NewServerVars()
			err = vrs.Decode(ctx, vars)
			if err != nil {
				return fmt.Errorf("decode vars while retrying for processInstanceId: %s, element id: %s: %w", processInstanceId, failedElementId, err)
			}
			historyVrs := model2.NewServerVars()
			err = historyVrs.Decode(ctx, retryState.Vars)
			if err != nil {
				return fmt.Errorf("decode history vars while retrying for processInstanceId: %s, element id: %s: %w", processInstanceId, failedElementId, err)
			}
			for varName, varVal := range vrs.Vals {
				historyVrs.Vals[varName] = varVal
			}

			updatedVars, err := historyVrs.Encode(ctx)
			if err != nil {
				return fmt.Errorf("encode updated history vars while retrying for processInstanceId: %s, element id: %s: %w", processInstanceId, failedElementId, err)
			}
			retryState.Vars = updatedVars
		}
	}

	err = s.gatewayOperations.handleGatewayRetry(ctx, retryState, failedElementId, fatalErr.WorkflowState)
	if err != nil {
		return fmt.Errorf("handleGatewayRetry: %w", err)
	}

	if err := s.PublishWorkflowState(ctx, subj.NS(messages.WorkflowActivityRetry, subj.GetNS(ctx)), retryState); err != nil {
		return fmt.Errorf("failed publishing to job retry: %w", err)
	}

	// delete the FatalError from the fatal err KV!
	if err := s.DeleteFatalError(ctx, fatalErr.WorkflowState); err != nil {
		return fmt.Errorf("job retry failed to delete fatal err: %w", err)
	}

	return nil
}

// PersistFatalError saves a fatal error to the kv
func (s *Operations) PersistFatalError(ctx context.Context, fatalError *model.FatalError) (bool, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return false, fmt.Errorf("persistFatalError get KVs for ns %s: %w", ns, err)
	}
	//this needs to be prefixed with partition.
	partition := fatalError.WorkflowState.Partition
	if partition == "" {
		partition = constants.DEFAULT
	}
	partitionedWorkFlowName := common2.JoinWithDot([]string{partition, fatalError.WorkflowState.WorkflowName})
	k := fatalErrorKey(partitionedWorkFlowName, fatalError.WorkflowState.WorkflowId, fatalError.WorkflowState.ExecutionId, fatalError.WorkflowState.ProcessInstanceId, fatalError.WorkflowState.ElementId)
	if err := common.SaveObj(ctx, nsKVs.WfFatalError, k, fatalError); err != nil {
		return false, fmt.Errorf("save fatal error: %w", err)
	}

	return true, nil
}

func fatalErrorKey(workFlowName, workflowId, executionId, processInstanceId, elementId string) string {
	return fmt.Sprintf("%s.%s.%s.%s.%s", workFlowName, workflowId, executionId, processInstanceId, elementId)
}

// tearDownWorkflow removes any state associated with a fatal errored workflow
func (s *Operations) tearDownWorkflow(ctx context.Context, state *model.WorkflowState) (bool, error) {
	switch state.ElementType {
	case element.ServiceTask, element.MessageIntermediateCatchEvent:
		// These are both job based, so we need to abort the job
		if err := s.PublishWorkflowState(ctx, messages.WorkflowJobServiceTaskAbort, state); err != nil {
			log := logx.FromContext(ctx)
			log.Error("publish workflow state for service task abort", "error", err)
			return false, fmt.Errorf("publish abort task for handle fatal workflow error: %w", err)
		}
	default:
		//add more cases as more element types need to be supported for cleaning down fatal errs
		//just remove the process/executions below
	}

	//get the execution
	execution, err2 := s.GetExecution(ctx, state.ExecutionId)
	if err2 != nil {
		return false, fmt.Errorf("error retrieving execution when processing fatal err: %w", err2)
	}
	//loop over the process instance ids to tear them down
	for _, processInstanceId := range execution.ProcessInstanceId {
		if state.State != model.CancellationState_errored {
			state.State = model.CancellationState_terminated
		}
		if err := s.destroyProcessInstance(ctx, state, processInstanceId, execution.ExecutionId); err != nil {
			log := logx.FromContext(ctx)
			log.Error("failed destroying process instance", "err", err)
		}
	}
	return true, nil
}

// DeleteFatalError removes the fatal error for a given workflow state
func (s *Operations) DeleteFatalError(ctx context.Context, state *model.WorkflowState) error {
	ns := subj.GetNS(ctx)
	kvsFor, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get kvs for delete fatal error: %w", err)
	}

	partition := state.Partition
	if partition == "" {
		partition = constants.DEFAULT
	}
	partitionedWorkflowName := common2.JoinWithDot([]string{partition, state.WorkflowName})
	err = common.Delete(ctx, kvsFor.WfFatalError, fatalErrorKey(partitionedWorkflowName, state.WorkflowId, state.ExecutionId, state.ProcessInstanceId, state.ElementId))
	if err != nil {
		return fmt.Errorf("delete fatal error: %w", err)
	}

	return nil
}

type activityInfo struct {
	workflow          *model.Workflow
	process           *model.Process
	element           *model.Element
	state             *model.WorkflowState
	workflowID        string
	processInstanceID string
}

type errorHandler struct {
	workflowId        string
	processId         string
	elementId         string
	processInstanceId string
	outputTransform   map[string]string
}

func (c *Operations) locateHandler(ctx context.Context, state *model.WorkflowState, code string) (*errorHandler, *model.Error, error) {
	activityInfos, err := c.findPotentialErrorHandlingActivities(ctx, state)
	if err != nil {
		return nil, nil, fmt.Errorf("finding potential error handling activities: %w", err)
	}

	var wfErr *model.Error

	for _, activInfo := range activityInfos {

		// check if the error code is defined in the workflow
		// if not then nothing inside this workflow can handle the error
		var errorId string
		workflowErrors := activInfo.workflow.Errors
		if !slices.ContainsFunc(workflowErrors, func(error *model.Error) bool {
			errorId = error.Id
			wfErr = error
			return code == error.Code
		}) {
			continue
		}
		// check if the error is defined in the element
		var elementErrorTarget *model.CatchError
		for _, elementErr := range activInfo.element.Errors {
			if elementErr.ErrorId == errorId {
				elementErrorTarget = elementErr
				break
			}
		}
		if elementErrorTarget != nil {
			return &errorHandler{
				workflowId:        activInfo.workflowID,
				processId:         activInfo.process.Id,
				elementId:         elementErrorTarget.Target,
				processInstanceId: activInfo.processInstanceID,
				outputTransform:   elementErrorTarget.OutputTransform,
			}, wfErr, nil
		}

		// Handled by a subprocess
		for _, pr := range activInfo.workflow.Process {
			if pr.SubProcess {
				for _, el := range pr.Elements {
					if el.Type == element.ErrorStartEvent && el.Error.Code == code {
						fmt.Println(el.Id)
						return &errorHandler{
							workflowId:      activInfo.workflowID,
							processId:       pr.Id,
							elementId:       el.Id,
							outputTransform: el.OutputTransform,
						}, wfErr, nil
					}
				}
			}
		}
	}

	// Unhandled
	return nil, nil, fmt.Errorf("no error handler found for error code %s: %w", code, errors.ErrUnhandledWorkflowError)
}

func (c *Operations) findPotentialErrorHandlingActivities(ctx context.Context, state *model.WorkflowState) ([]activityInfo, error) {
	exec, err := c.GetExecution(ctx, state.ExecutionId)
	if err != nil {
		return nil, fmt.Errorf("get execution: %w", err)
	}
	var pid = state.ProcessInstanceId
	ids := slices.Clone(state.Id)
	var activityInfos []activityInfo

	for _, id := range ids {
		if id == exec.ExecutionId {
			continue // Ignore execution id
		}
		if slices.Contains(exec.ProcessInstanceId, id) {
			pid = id
		}
		historyJe, err := c.historyOperations.GetItem(ctx, subj.GetNS(ctx), pid, id, model.ProcessHistoryType_jobExecute)
		if errors2.Is(err, jetstream.ErrKeyNotFound) {
			continue
		} else if err != nil {
			return nil, fmt.Errorf("get history item: %w", err)
		}
		idState := historyJe.WorkflowState
		workflow, err := c.workflowOperations.GetWorkflow(ctx, idState.WorkflowId)
		if err != nil {
			return nil, fmt.Errorf("get workflow: %w", err)
		}
		process := workflow.Process[idState.ProcessId]
		elem := common.SeekElement(workflow, idState.ElementId)
		activityInfos = append(activityInfos, activityInfo{
			workflowID:        idState.WorkflowId,
			processInstanceID: idState.ProcessInstanceId,
			workflow:          workflow,
			process:           process,
			element:           elem,
			state:             idState,
		})
	}

	slices.Reverse(activityInfos)
	return activityInfos, nil
}

func (c *Operations) abortJob(ctx context.Context, state *model.WorkflowState) error {
	if err := c.PublishWorkflowState(ctx, messages.WorkflowJobServiceTaskAbort, state); err != nil {
		log := logx.FromContext(ctx)
		log.Error("publish workflow state", "error", err)
		// We have already traversed so returning an error here would be incorrect.
		// It would force reprocessing and possibly double traversing
		// TODO: develop an idempotent behaviour based upon hash nats message ids + deduplication
		return fmt.Errorf("publish abort task for handle workflow error: %w", err)
	}
	return nil
}

func (c *Operations) endEventCompleteProcess(ctx context.Context, state *model.WorkflowState) error {
	newState := common.CopyWorkflowState(state)
	newState.State = model.CancellationState_completed
	// MAYBE newState.Id = common.TrackingID(state.Id).Pop().Pop()
	wf, err := c.workflowOperations.GetWorkflow(ctx, state.WorkflowId)
	if err != nil {
		return fmt.Errorf("get workflow: %w", err)
	}
	old, err := c.historyOperations.GetItem(ctx, subj.GetNS(ctx), state.ProcessInstanceId, state.ProcessInstanceId, model.ProcessHistoryType_processExecute)
	if err != nil {
		return fmt.Errorf("get history item: %w", err)
	}
	newState.Vars = old.WorkflowState.Vars
	el := common.SeekElement(wf, state.ElementId)
	if el.Type == element.ErrorEndEvent {
		newState.State = model.CancellationState_errored
		newState.Error = el.Error
		handlerErr := c.HandleWorkflowError(ctx, el.Error.Code, state.Vars, state, true, model.WorkflowErrorSource_processJob)
		if handlerErr != nil {
			if !errors2.Is(handlerErr, errors.ErrUnhandledWorkflowError) {
				return fmt.Errorf("handle workflow error: %w", err)
			}
		}
	} else {
		if c.Feature.ExplicitProcessReturns || len(el.OutputTransform) > 0 {
			if err := vars.InputVars(ctx, c.exprEngine, state.Vars, &newState.Vars, el.OutputTransform); err != nil {
				return fmt.Errorf("input vars: %w", err)
			}
		} else {
			newState.Vars = state.Vars
		}
	}
	if err := c.PublishWorkflowState(ctx, messages.WorkflowProcessComplete, newState); err != nil {
		return fmt.Errorf("publish job launch complete: %w", err)
	}
	return nil
}

// AbortProcess aborts the process instance and all parent process instances.
func (c *Operations) AbortProcess(ctx context.Context, state *model.WorkflowState, cascadeUntilProcessID string) error {
	// Abort process and parent processes
	for _, id := range common.TrackingID(state.Id) {
		if id == cascadeUntilProcessID {
			break
		}
		pi, err := c.GetProcessInstance(ctx, id)
		if errors2.Is(err, errors.ErrProcessInstanceNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("get process instance: %w", err)
		}
		if err := c.PublishWorkflowState(ctx, subj.NS(messages.WorkflowProcessAbort, subj.GetNS(ctx)), state, natz.SetMessageHeader("AbortProcessInstanceID", pi.ProcessInstanceId)); err != nil {
			return fmt.Errorf("publish to job abort: %w", err)
		}
	}
	return nil
}

// GetExecutionZone returns the execution zone.
func (c *Operations) GetExecutionZone(ctx context.Context, state *model.WorkflowState) string {
	return constants.DEFAULT
}

// GetServiceTaskConsumer gets the durable name and subject for a task.
func (c *Operations) GetServiceTaskConsumer(ctx context.Context, zone string, spec *model.TaskSpec) (string, string, error) {
	name, subject, err := c.taskOperations.EnsureServiceConsumer(ctx, spec, zone)
	if err != nil {
		return "", "", fmt.Errorf("ensure service consumer: %w", err)
	}
	return name, subject, nil
}

// PruneWorkflow removes unused (not running) workflow versions.  If the workflow is launch disabled, then remove it altogether.
func (c *Operations) PruneWorkflow(ctx context.Context, workflowName string, partition string) ([]string, error) {
	ver, err := c.getWorkflowVersions(ctx, common2.JoinWithDot([]string{partition, workflowName}))
	if err != nil {
		return nil, fmt.Errorf("get workflow versions: %w", err)
	}
	execs := make([]string, 0)

	executionItem := c.ListExecutions(ctx, workflowName, partition)
	for i := range executionItem {
		if i.Err != nil {
			return nil, fmt.Errorf("list executions: %w", err)
		}
		execs = append(execs, i.Value.Id)
	}
	runningVersions := make(map[string]struct{})
	for _, exec := range execs {
		exec, err := c.GetExecution(ctx, exec)
		if errors2.Is(err, errors.ErrExecutionNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("get execution: %w", err)
		}
		for _, pid := range exec.ProcessInstanceId {
			pi, err := c.GetProcessInstance(ctx, pid)
			if errors2.Is(err, errors.ErrProcessInstanceNotFound) {
				continue
			}
			runningVersions[pi.WorkflowId] = struct{}{}
		}
	}
	toCheck := make([]string, 0, len(ver.Version))
	last := len(ver.Version) - 1
	for i, v := range ver.Version {
		if i != last {
			if _, ok := runningVersions[v.Id]; !ok {
				toCheck = append(toCheck, v.Id)
			}
		}
	}
	if ver.IsExecutionDisabled {
		toCheck = append(toCheck, ver.Version[last].Id)
	}
	toDelete := make([]string, 0, len(toCheck))
	ns := subj.GetNS(ctx)
	kvs, err := c.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get kvs for prune workflow: %w", err)
	}
	for _, workflowId := range toCheck {
		r, err := common.KeyPrefixSearch(ctx, c.natsService.Js, kvs.WfDepends, workflowId, common.KeyPrefixResultOpts{})
		if err != nil {
			return nil, fmt.Errorf("key prefix search: %w", err)
		}
		var uses int
		for _, chk := range r {
			caller := chk[strings.LastIndex(chk, ".")+1:]
			_, err = kvs.WfVersion.Get(ctx, caller)
			if errors2.Is(err, jetstream.ErrKeyNotFound) {
				err := kvs.WfDepends.Delete(ctx, chk)
				if err != nil {
					return nil, fmt.Errorf("delete orphan dependency: %w", err)
				}
				continue
			} else if err != nil {
				return nil, fmt.Errorf("get wf version: %w", err)
			}
			uses++
		}
		if uses == 0 {
			toDelete = append(toDelete, workflowId)
		}
	}
	if len(toDelete) == 0 {
		return toDelete, nil
	}
	if err := c.PublishMsg(ctx, subj.NS(messages.WorkflowSystemDeleteWorkflowVersions, ns), &model.SystemDeleteWorkflowVersions{
		Name:     common2.JoinWithDot([]string{partition, workflowName}),
		Versions: toDelete,
	}); err != nil {
		return nil, fmt.Errorf("publish delete workflow instances: %w", err)
	}
	return toDelete, nil
}

// ListNamespaces returns a list of SHAR namespaces.
func (c *Operations) ListNamespaces(ctx context.Context) ([]string, error) {
	ns, err := c.natsService.ListNS(ctx)
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	return ns, nil
}
