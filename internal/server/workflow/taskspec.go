package workflow

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/task"
	"gitlab.com/shar-workflow/shar/internal"
	common2 "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
)

// TaskOperations is a struct off of which to hang varios svc task related opereations off of
type TaskOperations struct {
	natsService *natz.NatsService
}

// NewTaskOperations construct new Task Operations
func NewTaskOperations(natsService *natz.NatsService) *TaskOperations {
	return &TaskOperations{natsService: natsService}
}

// GetLatestTaskSpecUID fetches
func (to *TaskOperations) GetLatestTaskSpecUID(ctx context.Context, name string) (string, error) {
	tskVer, err := to.GetTaskSpecVersions(ctx, name)
	if err != nil {
		return "", fmt.Errorf("opening task spec versions: %w", err)
	}

	return tskVer.Id[len(tskVer.Id)-1], nil
}

// GetTaskSpecVersions fetches the versions of a given task spec name
func (to *TaskOperations) GetTaskSpecVersions(ctx context.Context, name string) (*model.TaskSpecVersions, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := to.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if _, err := nsKVs.WfTaskSpecVer.Get(ctx, name); errors.Is(err, jetstream.ErrKeyNotFound) {
		nsKVs, err = to.natsService.KvsFor(ctx, internal.GlobalNamespace)
		if err != nil {
			return nil, fmt.Errorf("get global KVs for ns %s: %w", ns, err)
		}
	}
	tskVer := &model.TaskSpecVersions{}
	if err := common.LoadObj(ctx, nsKVs.WfTaskSpecVer, name, tskVer); err != nil {
		return nil, fmt.Errorf("opening task spec versions: %w", err)
	}
	return tskVer, nil
}

// GetTaskSpecByUID fetches a task spec from the database.
func (to *TaskOperations) GetTaskSpecByUID(ctx context.Context, uid string) (*model.TaskSpec, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := to.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if _, err := nsKVs.WfTaskSpec.Get(ctx, uid); errors.Is(err, jetstream.ErrKeyNotFound) {
		nsKVs, err = to.natsService.KvsFor(ctx, internal.GlobalNamespace)
		if err != nil {
			return nil, fmt.Errorf("get global KVs for ns %s: %w", ns, err)
		}
	}

	spec := &model.TaskSpec{}
	if err := common.LoadObj(ctx, nsKVs.WfTaskSpec, uid, spec); err != nil {
		return nil, fmt.Errorf("loading task spec: %w", err)
	}
	return spec, nil
}

func consumerDetailsFrom(ctx context.Context, spec *model.TaskSpec, zone string) (string, string) {
	var durableName string
	var filterSubject string
	ns := subj.GetNS(ctx)
	operationalNS := ns
	durableNS := ns
	if spec.Behaviour != nil && spec.Behaviour.Global {
		durableNS = internal.GlobalNamespace
		operationalNS = "*"
	}

	if spec.Metadata.ServiceTaskSetName == nil {
		uid := spec.Metadata.Uid
		durableName = task.ServiceTaskConsumerName(durableNS, uid)
		filterSubject = subj.NS(messages.WorkflowJobServiceTaskExecute, operationalNS) + "." + zone + "." + uid
	} else {
		durableName = task.ServiceTaskSetConsumerName(durableNS, *spec.Metadata.ServiceTaskSetName)
		filterSubject = fmt.Sprintf(messages.WorkflowJobServiceTaskSetExecuteWild, operationalNS, *spec.Metadata.ServiceTaskSetName, zone, "*")
	}

	return durableName, filterSubject
}

// EnsureServiceConsumer creates or updates a service task consumer.
func (to *TaskOperations) EnsureServiceConsumer(ctx context.Context, spec *model.TaskSpec, zone string) (string, string, error) {
	var durableName, filterSubject string
	ns := subj.GetNS(ctx)
	if spec.Kind == "MessageSender" {
		durableName = ns + "_" + spec.Metadata.Type
		filterSubject = subj.NS(messages.WorkflowJobSendMessageExecute+"."+spec.Metadata.Uid, ns)
	} else {
		durableName, filterSubject = consumerDetailsFrom(ctx, spec, zone)
	}

	jxCfg := jetstream.ConsumerConfig{
		Durable:       durableName,
		Description:   "",
		FilterSubject: filterSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		MemoryStorage: to.natsService.StorageType == jetstream.MemoryStorage,
	}

	if _, err := to.natsService.Js.CreateOrUpdateConsumer(ctx, constants.WORKFLOW_STREAM, jxCfg); err != nil {
		return "", "", fmt.Errorf("add service task consumer: %w", err)
	}
	return durableName, filterSubject, nil
}

func serviceTaskConsumerNameFrom(ns string, uid string) string {
	return "ServiceTask_" + ns + "_" + uid
}

// PauseServiceTask pause the svc task identified by uid
func (s *TaskOperations) PauseServiceTask(ctx context.Context, uid string) error {
	st, err := s.natsService.Js.Stream(ctx, constants.WORKFLOW_STREAM)
	if err != nil {
		return fmt.Errorf("failed to get stream for pause svc task: %w", err)
	}

	//~300 years, effectively indefinite pause
	pauseExpiry := time.Now().Add(time.Nanosecond * math.MaxInt64)
	ns := subj.GetNS(ctx)
	_, err = st.PauseConsumer(ctx, serviceTaskConsumerNameFrom(ns, uid), pauseExpiry)
	if err != nil {
		return fmt.Errorf("failed to pause consumer: %w", err)
	}

	return nil
}

// ResumeServiceTask pause the svc task identified by uid
func (s *TaskOperations) ResumeServiceTask(ctx context.Context, uid string) error {
	st, err := s.natsService.Js.Stream(ctx, constants.WORKFLOW_STREAM)
	if err != nil {
		return fmt.Errorf("failed to get stream for resume svc task: %w", err)
	}

	ns := subj.GetNS(ctx)
	consumerName := serviceTaskConsumerNameFrom(ns, uid)
	_, err = st.ResumeConsumer(ctx, consumerName)

	if err != nil {
		return fmt.Errorf("failed resume consumer: %w", err)
	}

	return nil
}

// GetTaskSpecUID fetches
func (s *Operations) GetTaskSpecUID(ctx context.Context, name string) (string, error) {
	return s.taskOperations.GetLatestTaskSpecUID(ctx, name)
}

// GetTaskSpecByUID fetches a task spec from the database.
func (s *Operations) GetTaskSpecByUID(ctx context.Context, uid string) (*model.TaskSpec, error) {
	return s.taskOperations.GetTaskSpecByUID(ctx, uid)
}

// GetTaskSpecVersions fetches the versions of a given task spec name
func (s *Operations) GetTaskSpecVersions(ctx context.Context, name string) (*model.TaskSpecVersions, error) {
	return s.taskOperations.GetTaskSpecVersions(ctx, name)
}

// PutTaskSpec writes a task spec to the database.
func (s *Operations) PutTaskSpec(ctx context.Context, spec *model.TaskSpec) (string, error) {
	ns := subj.GetNS(ctx)

	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return "", fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	if spec.Behaviour != nil && spec.Behaviour.Global {
		nsKVs, err = s.natsService.KvsFor(ctx, internal.GlobalNamespace)
		if err != nil {
			return "", fmt.Errorf("get global KVs for ns %s: %w", ns, err)
		}
	}

	uid, err := task.CreateUID(spec)
	if err != nil {
		return "", fmt.Errorf("put task spec: hash task: %w", err)
	}
	spec.Metadata.Uid = uid

	if err := common.SaveObj(ctx, nsKVs.WfTaskSpec, spec.Metadata.Uid, spec); err != nil {
		return "", fmt.Errorf("saving task spec: %w", err)
	}
	vers := &model.TaskSpecVersions{}
	if err := common.UpdateObj(ctx, nsKVs.WfTaskSpecVer, spec.Metadata.Type, vers, func(v *model.TaskSpecVersions) (*model.TaskSpecVersions, error) {
		v.Id = append(v.Id, uid)
		sub := subj.NS(messages.WorkflowSystemTaskCreate, ns)
		if len(v.Id) == 0 {
			sub = subj.NS(messages.WorkflowSystemTaskUpdate, ns)
		}

		err = s.natsService.Publisher.Publish(ctx, sub, []natz.MsgHeader{
			natz.SetMessageHeader(header.SharNamespace, ns),
		}, natz.ProtoSerializer(spec))
		if err != nil {
			return nil, fmt.Errorf("send %s system message: %w", sub, err)
		}

		return v, nil
	}); err != nil {
		return "", fmt.Errorf("saving task spec version: %w", err)
	}
	return uid, nil
}

// GetTaskSpecUsageByName produces a report of running and executable places where the task spec is in use.
func (s *Operations) GetTaskSpecUsageByName(ctx context.Context, name string) (*model.TaskSpecUsageReport, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("getKVs for ns %s: %w", ns, err)
	}

	taskSpecVersions, err := s.taskOperations.GetTaskSpecVersions(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("get task spec versions: %w", err)
	}
	wfKeys, err := nsKVs.Wf.Keys(ctx)
	if err != nil {
		return nil, fmt.Errorf("task spec usage by name get workflow version keys: %w", err)
	}
	rptWf := make(map[string]struct{})
	rptPr := make(map[string]struct{})
	for _, vk := range wfKeys {
		wf := &model.Workflow{}
		err := common.LoadObj(ctx, nsKVs.WfVersion, vk, wf)
		if err != nil {
			return nil, fmt.Errorf("task spec usage by name get workflow")
		}
		for _, pr := range wf.Process {
			for _, el := range pr.Elements {
				if el.Type == element.ServiceTask && el.Version != nil && slices.Contains(taskSpecVersions.Id, *el.Version) {
					rptPr[pr.Id] = struct{}{}
					rptWf[wf.Name] = struct{}{}
				}
			}
		}
	}

	piKeys, err := nsKVs.WfProcessInstance.Keys(ctx)
	if err != nil {
		return nil, fmt.Errorf("task spec usage by name get process instance keys: %w", err)
	}

	rptWfExec := make(map[string]struct{})
	rptPrExec := make(map[string]struct{})

	for _, piKey := range piKeys {
		pi := &model.ProcessInstance{}
		err := common.LoadObj(ctx, nsKVs.WfProcessInstance, piKey, pi)
		if err != nil {
			return nil, fmt.Errorf("task spec usage by name get process instance: %w", err)
		}
		rptWfExec[pi.WorkflowId] = struct{}{}
		rptPrExec[pi.ProcessInstanceId] = struct{}{}
	}

	return &model.TaskSpecUsageReport{
		Workflow:                 maps.Keys(rptWf),
		Process:                  maps.Keys(rptPr),
		ExecutingWorkflow:        maps.Keys(rptWfExec),
		ExecutingProcessInstance: maps.Keys(rptPrExec),
	}, nil
}

// GetExecutableWorkflowIds returns a list of all workflow Ids that contain executable processes
func (s *Operations) GetExecutableWorkflowIds(ctx context.Context) ([]string, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("GetExecutableWorkflowIds - failed getting KVs for ns %s: %w", ns, err)
	}

	//TODO
	//TODO refactor to use .ListKeysFiltered() so that we can filter by partition prefix
	verKeys, err := nsKVs.WfVersion.Keys(ctx)
	if err != nil {
		return nil, fmt.Errorf("get workflow version keys: %w", err)
	}
	res := make([]string, 0, len(verKeys))
	for _, verKey := range verKeys {
		wfv := &model.WorkflowVersions{}
		err := common.LoadObj(ctx, nsKVs.WfVersion, verKey, wfv)
		if err != nil {
			return nil, fmt.Errorf("get workflow version: %w", err)
		}
		res = append(res, wfv.Version[len(wfv.Version)-1].Id)
	}
	return res, nil
}

// GetTaskSpecUsage returns the usage report for a list of task specs.
func (s *Operations) GetTaskSpecUsage(ctx context.Context, uid []string) (*model.TaskSpecUsageReport, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	wfKeys, err := s.GetExecutableWorkflowIds(ctx)
	if !errors.Is(err, jetstream.ErrNoKeysFound) && err != nil {
		return nil, fmt.Errorf("get executable workflows: %w", err)
	}
	rptWf := make(map[string]struct{})
	rptPr := make(map[string]struct{})
	for _, vk := range wfKeys {
		wf := &model.Workflow{}
		err := common.LoadObj(ctx, nsKVs.Wf, vk, wf)
		if err != nil {
			return nil, fmt.Errorf("task spec usage by name get workflow")
		}
		partitionedWfName := common2.JoinWithDot([]string{wf.Partition, wf.Name})
		for _, pr := range wf.Process {
			for _, el := range pr.Elements {
				if el.Type == element.ServiceTask && el.Version != nil && slices.Contains(uid, *el.Version) {
					partitionedProcessId := common2.JoinWithDot([]string{wf.Partition, pr.Id})
					rptPr[partitionedProcessId] = struct{}{}
					rptWf[partitionedWfName] = struct{}{}
				}
			}
		}
	}

	piKeys, err := nsKVs.WfProcessInstance.Keys(ctx)
	if !errors.Is(err, jetstream.ErrNoKeysFound) && err != nil {
		return nil, fmt.Errorf("task spec usage by name get process instance keys: %w", err)
	}

	rptWfExec := make(map[string]struct{})
	rptPrExec := make(map[string]struct{})

	for _, piKey := range piKeys {
		pi := &model.ProcessInstance{}
		err := common.LoadObj(ctx, nsKVs.WfProcessInstance, piKey, pi)
		if err != nil {
			return nil, fmt.Errorf("task spec usage by name get process instance: %w", err)
		}
		rptWfExec[pi.WorkflowId] = struct{}{}
		rptPrExec[pi.ProcessInstanceId] = struct{}{}
	}

	return &model.TaskSpecUsageReport{
		Workflow:                 maps.Keys(rptWf),
		Process:                  maps.Keys(rptPr),
		ExecutingWorkflow:        maps.Keys(rptWfExec),
		ExecutingProcessInstance: maps.Keys(rptPrExec),
	}, nil
}

// PauseServiceTask pause the svc task identified by uid
func (s *Operations) PauseServiceTask(ctx context.Context, uid string) error {
	return s.taskOperations.PauseServiceTask(ctx, uid)
}

// ResumeServiceTask pause the svc task identified by uid
func (s *Operations) ResumeServiceTask(ctx context.Context, uid string) error {
	return s.taskOperations.ResumeServiceTask(ctx, uid)
}
