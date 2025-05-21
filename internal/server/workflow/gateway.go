package workflow

import (
	"context"
	errors2 "errors"
	"fmt"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/subj"
	model2 "gitlab.com/shar-workflow/shar/internal/model"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"reflect"
	"strings"
)

func (s *Engine) processGatewayActivation(ctx context.Context) error {
	err := common.Process(ctx, s.natsService.Js, "WORKFLOW", "gatewayActivate", s.closing, subj.NS(messages.WorkflowJobGatewayTaskActivate, "*"), "GatewayActivateConsumer", s.concurrency, s.receiveMiddleware, func(ctx context.Context, log *slog.Logger, msg jetstream.Msg) (bool, error) {
		ns := subj.GetNS(ctx)
		nsKVs, err := s.natsService.KvsFor(ctx, ns)
		if err != nil {
			return false, fmt.Errorf("get KVs for ns %s: %w", ns, err)
		}

		var job model.WorkflowState
		if err := proto.Unmarshal(msg.Data(), &job); err != nil {
			return false, fmt.Errorf("unmarshal completed gateway activation state: %w", err)
		}
		if _, _, err := s.operations.hasValidProcess(ctx, job.ProcessInstanceId, job.ExecutionId); errors2.Is(err, errors.ErrExecutionNotFound) || errors2.Is(err, errors.ErrProcessInstanceNotFound) {
			log := logx.FromContext(ctx)
			log.Log(ctx, slog.LevelDebug, "processCompletedJobs aborted due to a missing process")
			return true, nil
		} else if err != nil {
			return false, err
		}
		gwIID, _, _ := s.GetGatewayInstanceID(&job)
		gw := &model.Gateway{}

		//if job.ElementId == "Gateway_1ps8xyt" {
		//	id := common.TrackingID(job.Id)
		//	slog.Info("###gatewayConvergent", "id", id.ID(), "job.ExecutionId", job.ExecutionId, "job.ProcessInstanceId", job.ProcessInstanceId)
		//}

		if err := common.LoadObj(ctx, nsKVs.WfGateway, gwIID, gw); errors2.Is(err, jetstream.ErrKeyNotFound) {
			return false, fmt.Errorf("%s could not load gateway information: %w", errors.Fn(), err)

			//TODO why is there a special case for the first arrived gateway branch?
			// different topics are published to but processed by the same consumer client code.
			// Why is it important we know which branch arrived first???

			//TODO! if we convert this to a nats wg, we could extract the gateway instance this
			// element is closing and publish to the appropriate WORKFLOW.State.Execute.Gateway.<gwIID>
			// subject.
			// We'd probably also want to save the message received here to HISTORY
			// the history entry could be of the format processInstanceId.trackingId.historyType
			// the tracking id of each incoming message should be unique per incoming branch of a gateway
			// we'd potentially need to add a new way to query the history kv to handle when we
			// know processId and type, but not tracking id
		} else if len(gw.Vars) == 1 { // first arrived branch
			if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowJobGatewayTaskExecute, &job); err != nil {
				return false, fmt.Errorf("%s failed to execute gateway to KV: %w", errors.Fn(), err)
			}
		} else if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowJobGatewayTaskReEnter, &job); err != nil {
			return false, fmt.Errorf("%s failed to execute gateway to KV: %w", errors.Fn(), err)
		}
		return true, nil
	}, s.operations.SignalFatalErrorTeardown)
	if err != nil {
		return fmt.Errorf("initialize gateway activation listener: %w", err)
	}
	return nil
}

func (s *Engine) processGatewayExecute(ctx context.Context) error {
	if err := common.Process(ctx, s.natsService.Js, "WORKFLOW", "gatewayExecute", s.closing, subj.NS(messages.WorkflowJobGatewayTaskExecute, "*"), "GatewayExecuteConsumer", s.concurrency, s.receiveMiddleware, s.gatewayExecProcessor, s.operations.SignalFatalErrorTeardown); err != nil {
		return fmt.Errorf("start process launch processor: %w", err)
	}
	if err := common.Process(ctx, s.natsService.Js, "WORKFLOW", "gatewayReEnter", s.closing, subj.NS(messages.WorkflowJobGatewayTaskReEnter, "*"), "GatewayReEnterConsumer", s.concurrency, s.receiveMiddleware, s.gatewayExecProcessor, s.operations.SignalFatalErrorTeardown); err != nil {
		return fmt.Errorf("start process launch processor: %w", err)
	}
	return nil
}

func (s *Engine) gatewayExecProcessor(ctx context.Context, _ *slog.Logger, msg jetstream.Msg) (bool, error) {
	var wfState model.WorkflowState
	if err := proto.Unmarshal(msg.Data(), &wfState); err != nil {
		return false, fmt.Errorf("unmarshal during process launch: %w", err)
	}
	if _, _, err := s.operations.hasValidProcess(ctx, wfState.ProcessInstanceId, wfState.ExecutionId); errors2.Is(err, errors.ErrExecutionNotFound) || errors2.Is(err, errors.ErrProcessInstanceNotFound) {
		log := logx.FromContext(ctx)
		log.Log(ctx, slog.LevelDebug, "processLaunch aborted due to a missing process")
		return true, err
	} else if err != nil {
		return false, err
	}
	// Gateway logic
	wf, err := s.operations.GetWorkflow(ctx, wfState.WorkflowId)
	if err != nil {
		return true, &errors.ErrWorkflowFatal{Err: fmt.Errorf("process gateway execute failed: %w", err)}
	}
	els := make(map[string]*model.Element)
	common.IndexProcessElements(wf.Process[wfState.ProcessId].Elements, els)
	el := els[wfState.ElementId]

	gatewayIID, pathId, err := s.GetGatewayInstanceID(&wfState)
	if err != nil {
		return false, fmt.Errorf("%s failed to find gateway instance ID: %w", errors.Fn(), err)
	}
	wfState.Execute = &gatewayIID

	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return false, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	gw := &model.Gateway{}
	err = common.UpdateObj(ctx, nsKVs.WfGateway, gatewayIID, gw, func(g *model.Gateway) (*model.Gateway, error) {
		if g.MetExpectations == nil {
			g.MetExpectations = make(map[string]string)
		}
		// TODO: This could be problematic in the case of an error after this line and needs splitting to ensure this value does not modified unchecked
		g.MetExpectations[pathId] = ""
		g.Vars = append(g.Vars, wfState.Vars)
		g.Visits++
		return g, nil
	})
	if err != nil {
		return false, fmt.Errorf("save gateway instance metadata: %w", err)
	}

	switch el.Gateway.Type {
	case model.GatewayType_exclusive:
		mergedVars, err := s.mergeGatewayVars(ctx, gw)
		if err != nil {
			return false, fmt.Errorf("merge gateway variables: %w", &errors.ErrWorkflowFatal{Err: err})
		}
		wfState.Vars = mergedVars
		if err := s.completeGateway(ctx, &wfState); err != nil {
			return false, err
		}
	case model.GatewayType_inclusive, model.GatewayType_parallel:

		if len(gw.MetExpectations) >= len(wfState.GatewayInstancePaths[gatewayIID].ExpectedPaths) {
			mergedVars, err := s.mergeGatewayVars(ctx, gw)
			if err != nil {
				return false, fmt.Errorf("merge gateway variables: %w", &errors.ErrWorkflowFatal{Err: err})
			}
			wfState.Vars = mergedVars
			if err := s.completeGateway(ctx, &wfState); err != nil {
				return false, err
			}
		} else {
			if err := s.operations.PublishWorkflowState(ctx, messages.WorkflowJobGatewayTaskAwait, &wfState); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

// GetGatewayInstance - returns a gateway instance from the KV store.
func (s *Engine) GetGatewayInstance(ctx context.Context, gatewayInstanceID string) (*model.Gateway, error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	gw := &model.Gateway{}
	err = common.LoadObj(ctx, nsKVs.WfGateway, gatewayInstanceID, gw)
	if err != nil {
		return nil, fmt.Errorf("get gateway instance failed to get gateway instance from KV: %w", err)
	}
	return gw, nil
}

// GetGatewayInstanceID - returns a gateawy instance ID and a satisfying route to that gateway.
func (s *Engine) GetGatewayInstanceID(state *model.WorkflowState) (string, string, error) {
	var gatewayIID string
	var pathId string
	if traversedGatewayPath, ok := state.TraversedGatewayPaths[state.ElementId]; ok {
		gatewayIID = traversedGatewayPath.GatewayInstanceId
		pathId = traversedGatewayPath.PathId
		return gatewayIID, pathId, nil
	}
	return "", "", fmt.Errorf("discover gateway instance ID: %w", errors.ErrGatewayInstanceNotFound)
}

func (s *Engine) mergeGatewayVars(ctx context.Context, gw *model.Gateway) ([]byte, error) {
	if len(gw.Vars) == 1 {
		return gw.Vars[0], nil
	}
	base := model2.NewServerVars()
	if err := base.Decode(ctx, gw.Vars[0]); err != nil {
		return nil, fmt.Errorf("merge gateway vars failed to decode base variables: %w", err)
	}
	ret := model2.NewServerVars()
	err := ret.Decode(ctx, gw.Vars[0])
	if err != nil {
		return nil, fmt.Errorf("merge gateway vars failed to decode initial variables: %w", err)
	}
	for i := 1; i < len(gw.Vars); i++ {
		v2 := model2.NewServerVars()
		if err := v2.Decode(ctx, gw.Vars[i]); err != nil {
			return nil, fmt.Errorf("merge gateway vars failed to decode variable set %d: %w", i, err)
		}
		for k, v := range v2.Vals {
			bv, ok := base.Vals[k]
			if !ok || !equals(bv, v) {
				ret.Vals[k] = v
			}
		}
	}
	retb, err := ret.Encode(ctx)
	if err != nil {
		return nil, fmt.Errorf("merge gateway vars failed to encode variable set: %w", err)
	}
	return retb, nil
}

func equals(bv any, v any) bool {
	switch bv.(type) {
	case []interface{}:
		return reflect.DeepEqual(bv, v)
	default:
		return bv == v
	}
}

// TODO: make resilient through message
func (s *Engine) completeGateway(ctx context.Context, job *model.WorkflowState) error {
	gwIID := *job.Execute
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	// Record that we have closed this gateway.
	if err := common.UpdateObj(ctx, nsKVs.WfProcessInstance, job.ProcessInstanceId, &model.ProcessInstance{}, func(v *model.ProcessInstance) (*model.ProcessInstance, error) {
		if v.GatewayComplete == nil {
			v.GatewayComplete = make(map[string]bool)
		}
		v.GatewayComplete[gwIID] = true
		return v, nil
	}); err != nil {
		return fmt.Errorf("%s failed to update gateway: %w", errors.Fn(), err)
	}

	if err := s.completeActivity(ctx, job); err != nil {
		return fmt.Errorf("complete gateway processor failed to complete activity: %w", err)
	}

	if err := common.Delete(ctx, nsKVs.WfGateway, gwIID); err != nil {
		return fmt.Errorf("complete gateway failed with: %w", err)
	}
	return nil
}

//TODO check the elementId of the retryState and re-init any gateways if necessary
// (we can check for any gateway ids on the workflow state)
// we also probably need to check to see if the gateway state already exists (if we are retrying from an element within an active gateway)
// OR if we need to

// need to think of various scenarios and if/when to recreate gateway state
// e.g.

// if failedElement outside gateway and retryElement outside any gateway
//    -no state reconstruction is required
// if failedElement outside gateway and retryElement withinGateway
//    -recreate gwInstanceState of any gateways retryElement is within
// if failedElement within gateway && retryElement withinGateway
//    -recreate any gateway instances the retryElement is within (optional as the gwIid will exist!)
// if failedElement within gateway && retryElement outsideGateway
//    -no state reconstruction is needed

// failed element considerations:
// if failed element within gateway and retryElement is outside failedGateway
//    -tidy state of gateway containing failure (as the executed gateway branches may have different var vals/never be traversed)
//       how to determine which gateway instance id to clean???
//       we know all convergent gw elementIds but we won't know which one is the immediate parent...probably need to keep track of this in the parser
// 1) if failed within a gateway, and we want to replay from outside the gateway, should we delete the gateway state we are within seeing as any
// branches that may have executed may now no longer be valid if we are retrying from a prior element and modifying vars? These modified vars might then
// cause different forthcoming gateway paths to be executed. The element that failed might not even be executed in the retry!!!
// ^ we should probably do this as the gateway instance id is a uuid and created on entry to the divergent gateway.
// if we do not clean it up, the entry will stay there forever and build up over time...

// failed gateway type considerations: are there any restrictions when retrying from an element within a gateway containing a failed element???
// are differences needed for
//       inclusive
//           if we try retrying from a non executed branch, there won't be history and attempt will fail
//       exclusive
//           if we try retrying from a non executed branch, there won't be history and attempt will fail
//       parallel
//           with parallel
// for all - we probably should only allow retry from a point on the branch that failed if we are retrying from a point within the failed gateway
// is this something we can figure out in the parser???
// we might need to expand the element model to have something like gatewayMetaData for each element
// gatewayMetaData {
//  withinGateways map<string,bool> //key is convergent gateway id, value is whether this element is on a branch of the immediately enclosing gateway
//  priorBranchElements // is a list of prior element ids on this branch of the immediately enclosing gateway.
//}
//

type gatewayOperations struct {
	workflowOperations *WorkflowOperations
	natsService        *natz.NatsService
}

func newGatewayOperations(workflowOperations *WorkflowOperations, natsService *natz.NatsService) *gatewayOperations {
	return &gatewayOperations{workflowOperations: workflowOperations, natsService: natsService}
}

func (g gatewayOperations) handleGatewayRetry(ctx context.Context, retryState *model.WorkflowState, failedElementId string, failedState *model.WorkflowState) error {
	workflow, err := g.workflowOperations.GetWorkflow(ctx, retryState.WorkflowId)
	if err != nil {
		return fmt.Errorf("ensureGatewayRetryable get workflow workflowId %s: %w", retryState.WorkflowId, err)
	}

	elementsById := common.ElementTable(workflow)
	retryElement := elementsById[retryState.ElementId]
	failedElement := elementsById[failedElementId]

	if err = g.ensureGatewayRetryable(ctx, retryState, retryElement); err != nil {
		return fmt.Errorf("ensureGatewayRetryable: %w", err)
	}

	if err = g.cleanupDeadGatewayInstances(ctx, retryElement, failedElement, failedState); err != nil {
		return fmt.Errorf("cleanup dead gateways: %w", err)
	}

	return nil
}

func (g gatewayOperations) ensureGatewayRetryable(ctx context.Context, retryState *model.WorkflowState, retryElement *model.Element) error {
	var nonTraversedGateways []string
	var gatewayInstanceErrs []error
	for convergentGatewayId := range retryElement.WithinGateways {
		traversedGatewayPath, ok := retryState.TraversedGatewayPaths[convergentGatewayId]
		if !ok {
			nonTraversedGateways = append(nonTraversedGateways, convergentGatewayId)
		}

		err := g.ensureGatewayInstance(ctx, traversedGatewayPath.GatewayInstanceId)
		if err != nil {
			gatewayInstanceErrs = append(gatewayInstanceErrs, err)
		}
	}

	if len(nonTraversedGateways) > 0 {
		return fmt.Errorf("paths for these gateways were not traversed: '%s'", strings.Join(nonTraversedGateways, "', '"))
	}

	if len(gatewayInstanceErrs) > 0 {
		gwErrStrings := make([]string, len(gatewayInstanceErrs))
		for _, err := range gatewayInstanceErrs {
			gwErrStrings = append(gwErrStrings, err.Error())
		}
		return fmt.Errorf("ensuring gateway instances: '%s'", gwErrStrings)
	}

	return nil
}

func (g gatewayOperations) ensureGatewayInstance(ctx context.Context, gatewayInstanceId string) error {
	ns := subj.GetNS(ctx)
	kvs, err := g.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("ensureGatewayInstance get KVs for ns %s: %w", ns, err)
	}

	history, err := common.History(ctx, kvs.WfGateway, gatewayInstanceId)
	if err != nil {
		return fmt.Errorf("ensureGatewayInstance get history for gateway instance %s: %w", gatewayInstanceId, err)
	}

	if gatewayInstanceAlreadyExists(history) {
		return nil
	} else {
		//reinstate gateway
		gwInstance := latestGatewayInstance(history)
		err = common.Save(ctx, kvs.WfGateway, gatewayInstanceId, gwInstance)
		if err != nil {
			return fmt.Errorf("ensureGatewayInstance save gateway instance %s: %w", gatewayInstanceId, err)
		}
	}
	return nil
}

func (g gatewayOperations) cleanupDeadGatewayInstances(ctx context.Context, retryElement *model.Element, failedElement *model.Element, failedState *model.WorkflowState) error {
	//if our retry element is outside any gateways a failed element is part of, clean up any dead gateway instance data
	var deadConvergentGatewayIds []string
	for convergentGatewayId, _ := range failedElement.WithinGateways {
		if _, ok := retryElement.WithinGateways[convergentGatewayId]; !ok {
			// Clean up dead gateway instance data
			deadConvergentGatewayIds = append(deadConvergentGatewayIds, convergentGatewayId)
		}
	}

	if len(deadConvergentGatewayIds) == 0 {
		return nil
	} else {
		ns := subj.GetNS(ctx)
		kvs, err := g.natsService.KvsFor(ctx, ns)
		if err != nil {
			return fmt.Errorf("cleanupDeadGatewayInstances get KVs for ns %s: %w", ns, err)
		}

		for _, deadConvergentGatewayId := range deadConvergentGatewayIds {
			traversedGatewayPath := failedState.TraversedGatewayPaths[deadConvergentGatewayId]
			err = common.Delete(ctx, kvs.WfGateway, traversedGatewayPath.GatewayInstanceId)
			if err != nil {
				return fmt.Errorf("cleanupDeadGatewayInstances delete from gateway KV for gw instanceId %s: %w", deadConvergentGatewayId, err)
			}
		}
	}

	return nil
}

func latestGatewayInstance(history []jetstream.KeyValueEntry) []byte {
	for i := len(history) - 1; i >= 0; i-- {
		if len(history[i].Value()) > 0 {
			return history[i].Value()
		}
	}
	return nil
}

func gatewayInstanceAlreadyExists(history []jetstream.KeyValueEntry) bool {
	current := len(history) - 1
	return len(history[current].Value()) > 0
}
