package workflow

import (
	"bytes"
	"context"
	errors2 "errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/cache"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/workflow"
	comm "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	maps2 "golang.org/x/exp/maps"
	"google.golang.org/protobuf/proto"
)

// WorkflowOperations is a place to hang operations related to the Workflow model off of
type WorkflowOperations struct {
	sCache         cache.Backend[string, any]
	natsService    *natz.NatsService
	taskOperations *TaskOperations
	exprEngine     expression.Engine
}

// NewWorkflowOperations constructs a new WorkflowOperations struct
func NewWorkflowOperations(natsService *natz.NatsService, taskOperations *TaskOperations, exprEngine expression.Engine) (*WorkflowOperations, error) {
	ristrettoCache, err := cache.NewRistrettoCacheBackend[string, any]()
	if err != nil {
		return nil, fmt.Errorf("create ristretto cache: %w", err)
	}

	return &WorkflowOperations{
		natsService:    natsService,
		sCache:         ristrettoCache,
		taskOperations: taskOperations,
		exprEngine:     exprEngine,
	}, nil
}

// GetWorkflow - retrieves a workflow model given its ID
func (wfo *WorkflowOperations) GetWorkflow(ctx context.Context, workflowID string) (*model.Workflow, error) {
	getWorkflowFn := func() (*model.Workflow, error) {
		ns := subj.GetNS(ctx)
		nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
		if err != nil {
			return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
		}

		wf := &model.Workflow{}
		if err := common.LoadObj(ctx, nsKVs.Wf, workflowID, wf); errors2.Is(err, jetstream.ErrKeyNotFound) {
			return nil, fmt.Errorf("get workflow failed to load object: %w", errors.ErrWorkflowNotFound)

		} else if err != nil {
			return nil, fmt.Errorf("load workflow from KV: %w", err)
		}
		return wf, nil
	}

	wf, err := cache.Cacheable[string, *model.Workflow](workflowID, getWorkflowFn, wfo.sCache)
	if err != nil {
		return nil, fmt.Errorf("error caching GetWorkflow: %w", err)
	}
	return wf, nil
}

// ListWorkflows returns a list of all the workflows in SHAR.
func (wfo *WorkflowOperations) ListWorkflows(ctx context.Context, partition string) <-chan data.Result[*model.ListWorkflowResponse] {
	ret := make(chan data.Result[*model.ListWorkflowResponse])
	go func() {
		defer close(ret)
		ns := subj.GetNS(ctx)
		nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
		if err != nil {
			err2 := fmt.Errorf("get KVs for ns %s: %w", ns, err)
			log := logx.FromContext(ctx)
			log.Error("ListWorkflows get KVs", "error", err)
			ret <- data.Result[*model.ListWorkflowResponse]{Err: fmt.Errorf("get kvs: %w", err2)}
			return
		}

		filteredKeys, err := nsKVs.WfVersion.ListKeysFiltered(ctx, partition+".>")
		if err != nil {
			ret <- data.Result[*model.ListWorkflowResponse]{Err: fmt.Errorf("get workflow version keys: %w", err)}
			return
		}

		v := &model.WorkflowVersions{}
		for k := range filteredKeys.Keys() {
			err := common.LoadObj(ctx, nsKVs.WfVersion, k, v)
			if errors2.Is(err, jetstream.ErrNoKeysFound) {
				continue
			}
			if err != nil {
				ret <- data.Result[*model.ListWorkflowResponse]{Err: fmt.Errorf("get workflow version: %w", err)}
			}
			ret <- data.Result[*model.ListWorkflowResponse]{Value: &model.ListWorkflowResponse{
				Name:    k,
				Version: v.Version[len(v.Version)-1].Number,
			}}
		}
	}()
	return ret
}

// LoadWorkflow loads a model.Process describing a workflow into the engine ready for execution.
func (wfo *WorkflowOperations) LoadWorkflow(ctx context.Context, partition string, workflow *model.Workflow) (string, error) {
	// Store the workflow model and return an ID
	wfID, err := wfo.storeWorkflow(ctx, partition, workflow)
	if err != nil {
		return "", fmt.Errorf("store workflow: %w", err)
	}
	return wfID, nil
}

// StreamWorkflowVersions - send the versions of the workflow down the supplied channel
func (wfo *WorkflowOperations) StreamWorkflowVersions(ctx context.Context, partition string, workflowName string) <-chan data.Result[*model.WorkflowVersion] {
	res := make(chan data.Result[*model.WorkflowVersion])
	go func() {
		defer close(res)
		ns := subj.GetNS(ctx)
		nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
		if err != nil {
			res <- data.Result[*model.WorkflowVersion]{Err: fmt.Errorf("get KVs for ns %s: %w", ns, err)}
			return
		}

		ver := &model.WorkflowVersions{}
		if err := common.LoadObj(ctx, nsKVs.WfVersion, joinWithDot([]string{partition, workflowName}), ver); errors2.Is(err, jetstream.ErrKeyNotFound) {
			res <- data.Result[*model.WorkflowVersion]{Err: fmt.Errorf("load object: %w", errors.ErrWorkflowVersionNotFound)}
			return
		} else if err != nil {
			res <- data.Result[*model.WorkflowVersion]{Err: fmt.Errorf("load workflow from KV: %w", err)}
			return
		}
		for _, i := range ver.Version {
			res <- data.Result[*model.WorkflowVersion]{Value: i}
		}
	}()
	return res
}

// StoreWorkflow stores a workflow definition and returns a unique ID
func (wfo *WorkflowOperations) storeWorkflow(ctx context.Context, partition string, wf *model.Workflow) (string, error) {
	if partition == "" {
		partition = constants.DEFAULT
	}
	wf.Partition = partition

	depends, err := wfo.snapshotDependencies(ctx, wf)
	if err != nil {
		return "", fmt.Errorf("snapshot depencencies: %w", err)
	}

	if err := wfo.validateUniqueProcessIdFor(ctx, partition, wf); err != nil {
		return "", fmt.Errorf("process names are not unique: %w", err)
	}

	if err := wfo.validateUniqueMessageNames(ctx, partition, wf); err != nil {
		return "", fmt.Errorf("message names are not globally unique: %w", err)
	}

	// Populate Metadata
	wfo.populateMetadata(wf)

	ns := subj.GetNS(ctx)
	nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	//TODO this creates a potential problem where we are mapping a processid to a workflowname+wfId
	//we always create the wfID here even though we may be saving a wf that already exists AND HAS NOT CHANGED.
	//ie we lose the  hash checking logic and conditional wdID creation/assignment logic that happens when we
	//update WfVersion kv below...
	//we might need to move the calling of createWorkflowProcessMappingFn to within the update of WfVersion

	wfID := ksuid.New().String()
	partitionedWorkflowName := joinWithDot([]string{partition, wf.Name})
	createWorkflowProcessMappingFn := func(ctx context.Context, wf *model.Workflow, process *model.Process) (uint64, error) {
		wp := &model.WorkflowProcess{Name: partitionedWorkflowName}
		err := common.SaveObj(ctx, nsKVs.WfProcess, joinWithDot([]string{partition, process.Id}), wp)
		if err != nil {
			return 0, fmt.Errorf("store the workflow process mapping: %w", err)
		}
		return 0, nil
	}

	err3 := wfo.ProcessTasks(ctx, wf, createWorkflowProcessMappingFn)
	if err3 != nil {
		return "", err3
	}

	//and avoid the same workflow across different partitions overwriting each other
	hash, err2 := workflow.GetHash(wf)
	if err2 != nil {
		return "", fmt.Errorf("store workflow failed to get the workflow hash: %w", err2)
	}

	//wfID := ksuid.New().String()
	var newWf bool
	log := logx.FromContext(ctx)
	if err := common.UpdateObj(ctx, nsKVs.WfVersion, partitionedWorkflowName, &model.WorkflowVersions{}, func(wfVers *model.WorkflowVersions) (*model.WorkflowVersions, error) {
		n := len(wfVers.Version)
		if wfVers.Version == nil || n == 0 {
			wfVers.Version = make([]*model.WorkflowVersion, 0, 1)
		} else {
			if bytes.Equal(hash, wfVers.Version[n-1].Sha256) {
				wfID = wfVers.Version[n-1].Id
				log.Info("workflow version already exists", keys.WorkflowID, wfVers.Version[n-1].Sha256)
				return wfVers, nil
			}
		}
		newWf = true
		err = common.SaveObj(ctx, nsKVs.Wf, wfID, wf)
		if err != nil {
			return nil, fmt.Errorf("save workflow: %s", partitionedWorkflowName)
		}
		wfVers.Version = append(wfVers.Version, &model.WorkflowVersion{Id: wfID, Sha256: hash, Number: int32(n) + 1}) //nolint:gosec
		log.DebugContext(ctx, "workflow version created", keys.WorkflowID, hash)
		return wfVers, nil
	}); err != nil {
		return "", fmt.Errorf("update workflow version for: %s", wf.Name)
	}

	if !newWf {
		return wfID, nil
	}

	if err := wfo.ensureMessageBuckets(ctx, partition, wf); err != nil {
		return "", fmt.Errorf("create workflow message buckets: %w", err)
	}

	if err := wfo.storeDependencies(ctx, wfID, depends); err != nil {
		return "", fmt.Errorf("store dependencies: %w", err)
	}

	for _, pr := range wf.Process {
		// Start all timed start events.
		vErr := forEachTimedStartElement(pr, func(el *model.Element) error {
			if el.Type == element.TimedStartEvent {
				timer := &model.WorkflowState{
					Id:           []string{},
					WorkflowId:   wfID,
					ExecutionId:  "",
					ElementId:    el.Id,
					ElementName:  el.Name,
					UnixTimeNano: time.Now().UnixNano(),
					Timer: &model.WorkflowTimer{
						LastFired: 0,
						Count:     0,
					},
					Vars:         []byte{},
					WorkflowName: wf.Name,
					ProcessId:    pr.Id,
				}
				if err := publishWorkflowState(ctx, wfo.natsService.Publisher, subj.NS(messages.WorkflowTimedExecute, ns), timer); err != nil {
					return fmt.Errorf("publish workflow timed execute: %w", err)
				}
				return nil
			}
			return nil
		})

		if vErr != nil {
			return "", fmt.Errorf("initialize all workflow timed start events for %s: %w", pr.Id, vErr)
		}
	}

	return wfID, nil
}

func joinWithDot(names []string) string {
	return strings.Join(names, ".")
}

func (wfo *WorkflowOperations) validateUniqueProcessIdFor(ctx context.Context, partition string, wf *model.Workflow) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	existingProcessWorkflowNames := make(map[string]string)
	for processId := range wf.Process {
		wfp := &model.WorkflowProcess{}
		err := common.LoadObj(ctx, nsKVs.WfProcess, joinWithDot([]string{partition, processId}), wfp)
		if errors2.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		partitionedWfName := wfp.Name
		if partitionedWfName != joinWithDot([]string{partition, wf.Name}) {
			existingProcessWorkflowNames[processId] = partitionedWfName
		}
	}

	if len(existingProcessWorkflowNames) > 0 {
		s := make([]string, len(existingProcessWorkflowNames))

		for pName, wName := range existingProcessWorkflowNames {
			s = append(s, fmt.Sprintf("[process: %s, workflow: %s]", pName, wName))
		}

		existingProcessWorkflows := strings.Join(s, ",")
		return fmt.Errorf("these process names already exist under different workflows %s", existingProcessWorkflows)
	}

	return nil
}

func (wfo *WorkflowOperations) validateUniqueMessageNames(ctx context.Context, partition string, wf *model.Workflow) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	existingMessageTypes := map[string]struct{}{}
	for _, msgType := range wf.Messages {
		messageReceivers := &model.MessageReceivers{}
		err := common.LoadObj(ctx, nsKVs.WfMsgTypes, joinWithDot([]string{partition, msgType.Name}), messageReceivers)

		if err == nil && joinWithDot([]string{partition, messageReceivers.AssociatedWorkflowName}) != joinWithDot([]string{partition, wf.Name}) {
			existingMessageTypes[joinWithDot([]string{partition, msgType.Name})] = struct{}{}
		}
	}
	existingMessages := strings.Join(maps2.Keys(existingMessageTypes), ",")

	if len(existingMessageTypes) > 0 {
		return fmt.Errorf("these messages already exist for other workflows: %s", existingMessages)
	}

	return nil
}

func (wfo *WorkflowOperations) populateMetadata(wf *model.Workflow) {
	for _, process := range wf.Process {
		process.Metadata = &model.Metadata{}
		for _, elem := range process.Elements {
			if elem.Type == element.TimedStartEvent {
				process.Metadata.TimedStart = true
			}
		}
	}
}

func (wfo *WorkflowOperations) ensureMessageBuckets(ctx context.Context, partition string, wf *model.Workflow) error {
	//TODO should this be in natsService???
	ns := subj.GetNS(ctx)
	nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	for _, m := range wf.Messages {

		receivers, ok := wf.MessageReceivers[m.Name]
		var rcvrBytes []byte
		if !ok {
			rcvrBytes = []byte{}
		} else {
			var err error
			rcvrBytes, err = proto.Marshal(receivers)
			if err != nil {
				return fmt.Errorf("failed serialising message receivers: %w", err)
			}
		}

		if err := common.Save(ctx, nsKVs.WfMsgTypes, joinWithDot([]string{partition, m.Name}), rcvrBytes); err != nil {
			return &errors.ErrWorkflowFatal{Err: err}
		}

		ks := ksuid.New()

		//TODO: this should only happen if there is a task associated with message send
		if err := common.Save(ctx, nsKVs.WfClientTask, comm.MessageIdentifier(partition, wf.Name, m.Name), []byte(ks.String())); err != nil {
			return fmt.Errorf("create a client task during workflow creation: %w", err)
		}

		jxCfg := jetstream.ConsumerConfig{
			Durable:       "ServiceTask_" + subj.GetNS(ctx) + "_" + comm.MessageIdentifier(partition, wf.Name, m.Name),
			Description:   "",
			FilterSubject: subj.NS(messages.WorkflowJobSendMessageExecute, subj.GetNS(ctx)) + ".*." + comm.MessageIdentifier(partition, wf.Name, m.Name),
			AckPolicy:     jetstream.AckExplicitPolicy,
			MaxAckPending: 65536,
		}
		if _, err := wfo.natsService.Js.CreateOrUpdateConsumer(ctx, constants.WORKFLOW_STREAM, jxCfg); err != nil {
			return fmt.Errorf("add service task consumer: %w", err)
		}
	}
	return nil
}

// ProcessTasks iterates over service tasks in the processes of a given workflow setting, validating them and setting their uid into their element definitions
func (wfo *WorkflowOperations) ProcessTasks(ctx context.Context, wf *model.Workflow, wfProcessMappingFn WorkflowProcessMappingFn) error {
	for _, process := range wf.Process {
		for _, elem := range process.Elements {
			if elem.Type == element.ServiceTask || elem.Type == element.UserTask {
				taskSpecUid, err := wfo.taskOperations.GetLatestTaskSpecUID(ctx, elem.Execute)
				if err != nil && errors2.Is(err, jetstream.ErrKeyNotFound) {
					return fmt.Errorf("task %s is not registered: %w", elem.Execute, err)
				}

				elem.Version = &taskSpecUid

				taskSpec, err := wfo.taskOperations.GetTaskSpecByUID(ctx, taskSpecUid)
				if err != nil {
					return fmt.Errorf("look up task spec for '%s': %w", elem.Execute, err)
				}

				if taskSpec.Metadata.ServiceTaskSetName != nil {
					elem.ServiceTaskSetName = taskSpec.Metadata.ServiceTaskSetName
				}

				// Validate the input parameters
				if taskSpec.Parameters != nil && taskSpec.Parameters.Input != nil {
					for _, val := range taskSpec.Parameters.Input {
						if !val.Mandatory {
							continue
						}
						if _, ok := elem.InputTransform[val.Name]; !ok {
							return fmt.Errorf("mandatory input parameter %s was expected for service task %s", val.Name, elem.Id)
						}
					}
				}

				// Validate the output parameters
				// Collate all the variables from the output transforms
				outVars := make(map[string]struct{})
				for varN, exp := range elem.OutputTransform {
					vars, err := expression.GetVariables(ctx, wfo.exprEngine, exp)
					if err != nil {
						return fmt.Errorf("an error occurred getting the variables from the output expression for %s in service task %s", varN, elem.Id)
					}
					// Take the variables and add them to the list
					for _, i := range vars {
						outVars[i.Name] = struct{}{}
					}
				}
				if taskSpec.Parameters != nil && taskSpec.Parameters.Output != nil {
					for _, val := range taskSpec.Parameters.Output {
						if !val.Mandatory {
							continue
						}
						if _, ok := outVars[val.Name]; !ok {
							return fmt.Errorf("mandatory output parameter %s was expected for service task %s", val.Name, elem.Id)
						}
					}
				}

				// Merge default retry policy.
				if r := elem.RetryBehaviour; r == nil { // No behaviour given in the BPMN
					if taskSpec.Behaviour.DefaultRetry != nil { // Behaviour defined by
						elem.RetryBehaviour = taskSpec.Behaviour.DefaultRetry
					}
				} else {
					retry := elem.RetryBehaviour.Number
					elem.RetryBehaviour = taskSpec.Behaviour.DefaultRetry
					if retry != 0 {
						elem.RetryBehaviour.Number = retry
					}
				}

				// Check to make sure errors can't set variable values that are not handled.
				if elem.RetryBehaviour.DefaultExceeded.Action == model.RetryErrorAction_SetVariableValue {
					if _, ok := outVars[elem.RetryBehaviour.DefaultExceeded.Variable]; !ok {
						return fmt.Errorf("retry exceeded output parameter %s was expected for service task %s, but is not handled", elem.RetryBehaviour.DefaultExceeded.VariableValue, elem.Id)
					}
				}

				// Check to make sure workflow errors exist and are handled in the service task.
				if elem.RetryBehaviour.DefaultExceeded.Action == model.RetryErrorAction_ThrowWorkflowError {
					errCode := elem.RetryBehaviour.DefaultExceeded.ErrorCode
					errIndex := slices.IndexFunc(wf.Errors, func(e *model.Error) bool { return e.Code == errCode })
					if errIndex == -1 {
						return fmt.Errorf("%s retry exceeded error code %s is not declared", elem.Id, errCode)
					}
					wfErr := wf.Errors[errIndex]
					handleIndex := slices.IndexFunc(elem.Errors, func(e *model.CatchError) bool { return e.ErrorId == wfErr.Id })
					if handleIndex == -1 {
						return fmt.Errorf("%s retry exceeded error code %s can be thrown but is not handled", elem.Id, errCode)
					}
				}
			}
		}

		_, err := wfProcessMappingFn(ctx, wf, process)
		if err != nil {
			return fmt.Errorf("store the process to workflow mapping: %w", err)
		}
	}
	return nil
}

// DisableWorkflow stops a workflow from being launched
func (wfo *WorkflowOperations) DisableWorkflow(ctx context.Context, workflowName string, partition string) error {
	isExecutionDisabled := true
	return wfo.makeExecutable(ctx, workflowName, partition, isExecutionDisabled)
}

// EnableWorkflow allows a workflow to be launched
func (wfo *WorkflowOperations) EnableWorkflow(ctx context.Context, workflowName string, partition string) error {
	isExecutionDisabled := false
	return wfo.makeExecutable(ctx, workflowName, partition, isExecutionDisabled)
}

func (wfo *WorkflowOperations) makeExecutable(ctx context.Context, workflowName string, partition string, isExecutionDisabled bool) error {
	ns := subj.GetNS(ctx)
	kvs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get kvs for makeExecutable %t: %w", isExecutionDisabled, err)
	}

	wfVersion := &model.WorkflowVersions{}
	err = common.UpdateObj(ctx, kvs.WfVersion, joinWithDot([]string{partition, workflowName}), wfVersion, func(wfVersion *model.WorkflowVersions) (*model.WorkflowVersions, error) {
		wfVersion.IsExecutionDisabled = isExecutionDisabled
		return wfVersion, nil
	})
	if err != nil {
		return fmt.Errorf("set makeExecutable %t: %w", isExecutionDisabled, err)
	}

	return nil
}

func (wfo *WorkflowOperations) snapshotDependencies(ctx context.Context, wf *model.Workflow) ([]string, error) {
	depends := make([]string, 0)
	for _, p := range wf.Process {
		for _, elem := range p.Elements {
			if elem.Type == element.CallActivity {
				v, err := wfo.getLatestWorkflowVersionIDByProcess(ctx, wf.Partition, elem.Execute)
				if err != nil {
					return nil, fmt.Errorf("get latest version id for %s: %w", elem.Execute, err)
				}
				elem.Version = &v
				depends = append(depends, v)
			}
		}
	}
	return depends, nil
}

func (wfo *WorkflowOperations) getLatestWorkflowVersionIDByProcess(ctx context.Context, partition string, processId string) (string, error) {
	ns := subj.GetNS(ctx)
	kvs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get kvs: %w", err)
	}
	pr := &model.WorkflowProcess{}
	if err := common.LoadObj(ctx, kvs.WfProcess, joinWithDot([]string{partition, processId}), pr); err != nil {
		return "", fmt.Errorf("get process workflow for %s: %w", processId, err)
	}
	wfVersion := &model.WorkflowVersions{}
	err = common.LoadObj(ctx, kvs.WfVersion, pr.Name, wfVersion)
	if err != nil {
		return "", fmt.Errorf("get workflow versions: %w", err)
	}
	return wfVersion.Version[len(wfVersion.Version)-1].Id, nil
}

func (wfo *WorkflowOperations) storeDependencies(ctx context.Context, wfID string, depends []string) error {
	ns := subj.GetNS(ctx)
	kvs, err := wfo.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get kvs: %w", err)
	}
	for _, d := range depends {
		if err := common.Save(ctx, kvs.WfDepends, d+"."+wfID, []byte{}); err != nil {
			return fmt.Errorf("store dependencies: %w", err)
		}
	}
	return nil
}
