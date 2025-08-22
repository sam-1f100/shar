package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/vars"
	"google.golang.org/protobuf/proto"
)

const consumerPrefix = "comp_plan_"

// Compensate is a method of the Engine struct that performs the compensation process for a given workflow state.
// It retrieves the necessary information and history from the workflow and processes it to determine the compensation steps.
// It then creates a compensation plan and publishes each step to a designated subject for further processing.
// Finally, it updates the state of the workflow to indicate that the compensation is in progress.
// It returns an error if any step of the compensation process encounters an issue.
func (s *Engine) Compensate(ctx context.Context, state *model.WorkflowState) error {
	ns := subj.GetNS(ctx)

	planSubject, err := s.createCompensationPlanConsumer(ctx, state, ns)
	if err != nil {
		return fmt.Errorf("create compensation consumer: %w", err)
	}

	forCompensation, err := s.getHistoryItemsToCompensate(ctx, state, ns)
	if err != nil {
		return fmt.Errorf("get history items to compensate: %w", err)
	}

	err = s.publishCompensationPlan(ctx, forCompensation, planSubject, ns)
	if err != nil {
		return fmt.Errorf("publish compensation plan: %w", err)
	}

	state.State = model.CancellationState_compensating
	if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowProcessCompensate, state); err != nil {
		return fmt.Errorf("publish compensation state: %w", err)
	}
	return nil
}

func (s *Engine) publishCompensationPlan(ctx context.Context, forCompensation []*model.ProcessHistoryEntry, planSubject string, ns string) error {
	length := len(forCompensation)
	for i, v := range forCompensation {
		msg := nats.NewMsg(planSubject)
		msg.Header.Set(header.SharNamespace, ns)
		msg.Header.Set("Step", strconv.Itoa(i))
		msg.Header.Set("Steps", strconv.Itoa(length))
		var err error
		msg.Data, err = proto.Marshal(v)
		if err != nil {
			return fmt.Errorf("marshal process history entry: %w", err)
		}
		if _, err := s.natsService.TxJS.PublishMsg(ctx, msg); err != nil {
			return fmt.Errorf("publish compensation plan entry: %w", err)
		}
	}
	return nil
}

func (s *Engine) getHistoryItemsToCompensate(ctx context.Context, state *model.WorkflowState, ns string) ([]*model.ProcessHistoryEntry, error) {
	hist := make(chan *model.ProcessHistoryEntry)
	errs := make(chan error, 1)

	go func() {
		s.historyOperations.GetCompensable(ctx, ns, state.ProcessInstanceId, hist, errs)
		close(errs)
	}()

	forCompensation := make([]*model.ProcessHistoryEntry, 0)

	exit := false
	for {
		select {
		case entry := <-hist:
			forCompensation = append(forCompensation, entry)
		case err := <-errs:
			if err == nil {
				exit = true
				break
			}
			return nil, fmt.Errorf("get process history: %w", err)
		}
		if exit {
			break
		}
	}

	slices.SortFunc(forCompensation, func(a, b *model.ProcessHistoryEntry) int {
		return int(b.WorkflowState.UnixTimeNano - a.WorkflowState.UnixTimeNano)
	})
	return forCompensation, nil
}

func (s *Engine) createCompensationPlanConsumer(ctx context.Context, state *model.WorkflowState, ns string) (string, error) {
	stateID := common.TrackingID(state.Id)
	planPrefix := subj.NS("WORKFLOW.%s.Compensate.", ns)
	planSubject := planPrefix + stateID.ID()
	if _, err := s.natsService.Js.CreateConsumer(ctx, natsobject.WORKFLOW_STREAM, jetstream.ConsumerConfig{
		Name:              "",
		Durable:           consumerPrefix + stateID.ID(),
		Description:       "compensation plan for " + stateID.ID(),
		DeliverPolicy:     0,
		OptStartSeq:       0,
		OptStartTime:      nil,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           time.Second * 60,
		FilterSubject:     planSubject,
		MaxAckPending:     1,
		MaxRequestBatch:   1,
		InactiveThreshold: 0, // May need changing to ensure eventual cleanup
		MemoryStorage:     s.natsService.StorageType == jetstream.MemoryStorage,
	}); err != nil {
		return "", fmt.Errorf("create consumer: %w", err)
	}
	return planSubject, nil
}

func (s *Engine) processProcessCompensate(ctx context.Context) error {
	err := common.Process(ctx, s.natsService.Js, natsobject.WORKFLOW_STREAM, "processCompensate", s.closing, subj.NS(messages.WorkflowProcessCompensate, "*"), "ProcessCompensateConsumer", s.concurrency, s.receiveMiddleware, func(ctx context.Context, log *slog.Logger, msg jetstream.Msg) (bool, error) {
		state := &model.WorkflowState{}
		err := proto.Unmarshal(msg.Data(), state)
		if err != nil {
			return false, fmt.Errorf("unmarshal workflow state: %w", err)
		}
		id := common.TrackingID(state.Id)
		stepNumber, totalNumSteps, planStep, err := s.getNextPlanStep(ctx, id)
		if err != nil {
			return false, fmt.Errorf("get next plan step: %w", err)
		}

		els, err := s.indexProcessElementsById(ctx, state.WorkflowId, state.ProcessId)
		if err != nil {
			return false, fmt.Errorf("index process elements by id: %w", err)
		}

		originalElement := els[planStep.WorkflowState.ElementId]
		el := els[*originalElement.CompensateWith]
		compensationJob := &model.WorkflowState{
			WorkflowId:        planStep.WorkflowState.WorkflowId,
			ElementId:         el.Id,
			ElementType:       el.Type,
			ElementName:       el.Name,
			Id:                id,
			Execute:           &el.Execute,
			State:             model.CancellationState_compensating,
			Condition:         nil,
			UnixTimeNano:      time.Now().UnixNano(),
			Vars:              state.Vars,
			WorkflowName:      state.WorkflowName,
			ProcessId:         state.ProcessId,
			ProcessInstanceId: state.ProcessInstanceId,
			Compensation: &model.Compensation{
				Step:          int64(stepNumber),
				TotalSteps:    int64(totalNumSteps),
				ForTrackingId: common.TrackingID(planStep.WorkflowState.Id).ID(),
			},
		}
		if planStep.WorkflowState.ExecutionId != "" {
			compensationJob.ExecutionId = planStep.WorkflowState.ExecutionId
		}
		if el.Version != nil {
			compensationJob.ExecuteVersion = *el.Version
		}

		ns := subj.GetNS(ctx)
		if err := s.historyOperations.Record(ctx, ns, compensationJob, model.ProcessHistoryType_compensationCheckpoint); err != nil {
			return false, fmt.Errorf("record compensation checkpoint: %w", err)
		}

		switch compensationJob.ElementType {
		case element.ServiceTask:
			var jobSubject string
			if el.ServiceTaskSetName != nil {
				jobSubject = fmt.Sprintf(messages.WorkflowJobServiceTaskSetExecuteWild, ns, *el.ServiceTaskSetName, *el.Version)
			} else {
				jobSubject = subj.NS(messages.WorkflowJobServiceTaskExecute, ns) + "." + compensationJob.ExecuteVersion
			}

			if err := s.operations.startJob(ctx, jobSubject, compensationJob, el, state.Vars); err != nil {
				return false, fmt.Errorf("start job: %w", err)
			}
		}
		return true, nil
	}, nil)
	if err != nil {
		return fmt.Errorf("start compensate processor: %w", err)
	}
	return nil
}

func (s *Engine) getNextPlanStep(ctx context.Context, id common.TrackingID) (int, int, *model.ProcessHistoryEntry, error) {
	consumer, err := s.natsService.Js.Consumer(ctx, natsobject.WORKFLOW_STREAM, consumerPrefix+id.ID())
	if err != nil {
		return 0, 0, nil, fmt.Errorf("get compensation consumer: %w", err)
	}
	cmsgs, err := consumer.Fetch(1)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("get compensation plan entry: %w", err)
	}
	cmsg := <-cmsgs.Messages()

	step, err := strconv.Atoi(cmsg.Headers().Get("Step"))
	if err != nil {
		return 0, 0, nil, fmt.Errorf("get compensation step: %w", err)
	}
	steps, err := strconv.Atoi(cmsg.Headers().Get("Steps"))
	if err != nil {
		return 0, 0, nil, fmt.Errorf("get total compensation steps: %w", err)
	}
	if err := cmsg.Ack(); err != nil {
		return 0, 0, nil, fmt.Errorf("ack compensation plan entry: %w", err)
	}

	planStep := &model.ProcessHistoryEntry{}
	data := cmsg.Data()
	if err := proto.Unmarshal(data, planStep); err != nil {
		return 0, 0, nil, fmt.Errorf("get compensation history entry: %w", err)
	}
	return step, steps, planStep, nil
}

func (s *Engine) compensationJobComplete(ctx context.Context, job *model.WorkflowState) error {
	id := common.TrackingID(job.Id).Pop()
	ns := subj.GetNS(ctx)

	els, err := s.indexProcessElementsById(ctx, job.WorkflowId, job.ProcessId)
	if err != nil {
		return fmt.Errorf("index process elements by id: %w", err)
	}

	checkpoint, err := s.historyOperations.GetItem(ctx, ns, job.ProcessInstanceId, id.ID(), model.ProcessHistoryType_compensationCheckpoint)
	if err != nil {
		return fmt.Errorf("get compensation checkpoint: %w", err)
	}

	if err := vars.OutputVars(ctx, s.exprEngine, job.Vars, &checkpoint.WorkflowState.Vars, els[job.ElementId].OutputTransform); err != nil {
		return fmt.Errorf("transform output vars: %w", err)
	}

	state := common.CopyWorkflowState(job)
	state.Vars = checkpoint.WorkflowState.Vars
	if state.Compensation.Step == state.Compensation.TotalSteps-1 {
		activity, err := s.historyOperations.GetItem(ctx, ns, state.ProcessInstanceId, id.ID(), model.ProcessHistoryType_activityExecute)
		if err != nil {
			return fmt.Errorf("get compensation history activity entry: %w", err)
		}
		state.State = model.CancellationState_executing
		state.ElementId = activity.WorkflowState.ElementId
		state.ElementType = els[activity.WorkflowState.ElementId].Type
		state.ElementName = activity.WorkflowState.ElementName
		common.DropStateParams(state)
		state.Id = id

		if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowActivityComplete, state); err != nil {
			return fmt.Errorf("publish compensation activity complete: %w", err)
		}
		if err := s.historyOperations.Record(ctx, ns, state, model.ProcessHistoryType_activityComplete); err != nil {
			return fmt.Errorf("record history activity complete for compensation: %w", err)
		}

		if state.ElementType == element.CompensateEndEvent {
			finalState := common.CopyWorkflowState(state)
			el := els[state.ElementId]
			finalState.Id = []string{state.ProcessInstanceId}
			finalState.State = model.CancellationState_completed
			localVars := make([]byte, 0)
			if err := vars.OutputVars(ctx, s.exprEngine, finalState.Vars, &localVars, el.OutputTransform); err != nil {
				return fmt.Errorf("transform output vars: %w", err)
			}
			finalState.Vars = localVars
			if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowProcessComplete, finalState); err != nil {
				return fmt.Errorf("publish workflow status: %w", err)
			}
		}
	} else {
		state.Id = id
		if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowProcessCompensate, state); err != nil {
			return fmt.Errorf("publish workflow state: %w", err)
		}
	}
	return nil
}

func (e *Engine) indexProcessElementsById(ctx context.Context, workflowId string, processId string) (map[string]*model.Element, error) {
	wf, err := e.workflowOperations.GetWorkflow(ctx, workflowId)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	els := make(map[string]*model.Element, 0)
	common.IndexProcessElements(wf.Process[processId].Elements, els)

	return els, nil
}
