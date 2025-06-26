package workflow

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"google.golang.org/protobuf/proto"
)

// HistoryOperations the struct on which to hang history methods off of
type HistoryOperations struct {
	natsService *natz.NatsService
}

// NewHistoryOperations constructs a new HistoryOperations struct
func NewHistoryOperations(natsService *natz.NatsService) *HistoryOperations {
	return &HistoryOperations{
		natsService: natsService,
	}
}

// RecordHistory records into the history KV.
func (s *HistoryOperations) RecordHistory(ctx context.Context, state *model.WorkflowState, historyType model.ProcessHistoryType) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	id := common.TrackingID(state.Id)
	trackingId := id.ID()
	e := &model.ProcessHistoryEntry{
		ItemType:      historyType,
		WorkflowState: state,
	}
	newId := fmt.Sprintf("%s.%s.%d", state.ProcessInstanceId, trackingId, historyType)
	if err := common.SaveObj(ctx, nsKVs.WfHistory, newId, e); err != nil {
		return &errors.ErrWorkflowFatal{Err: fmt.Errorf("recording history: %w", err)}
	}

	return nil
}

// RecordHistoryProcessStart records the process start into the history object.
func (s *HistoryOperations) RecordHistoryProcessStart(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_processExecute); err != nil {
		return fmt.Errorf("recordHistoryProcessStart: %w", err)
	}
	return nil
}

// RecordHistoryActivityExecute records the activity execute into the history object.
func (s *HistoryOperations) RecordHistoryActivityExecute(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_activityExecute); err != nil {
		return fmt.Errorf("recordHistoryActivityExecute: %w", err)
	}
	return nil
}

// RecordHistoryActivityComplete records the activity completion into the history object.
func (s *HistoryOperations) RecordHistoryActivityComplete(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_activityComplete); err != nil {
		return fmt.Errorf("recordHistoryActivityComplete: %w", err)
	}
	return nil
}

// RecordHistoryJobExecute records the job execute into the history object.
func (s *HistoryOperations) RecordHistoryJobExecute(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_jobExecute); err != nil {
		return fmt.Errorf("recordHistoryJobExecute: %w", err)
	}
	return nil
}

// RecordHistoryJobComplete records the job completion into the history object.
func (s *HistoryOperations) RecordHistoryJobComplete(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_jobComplete); err != nil {
		return fmt.Errorf("recordHistoryJobComplete: %w", err)
	}
	return nil
}

// RecordHistoryJobAbort records the job abort into the history object.
func (s *HistoryOperations) RecordHistoryJobAbort(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_jobAbort); err != nil {
		return fmt.Errorf("recordHistoryJobAbort: %w", err)
	}
	return nil
}

// RecordHistoryProcessComplete records the process completion into the history object.
func (s *HistoryOperations) RecordHistoryProcessComplete(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_processComplete); err != nil {
		return fmt.Errorf("recordHistoryProcessComplete: %w", err)
	}
	return nil
}

// RecordHistoryProcessSpawn records the process spawning a new process into the history object.
func (s *HistoryOperations) RecordHistoryProcessSpawn(ctx context.Context, state *model.WorkflowState, newProcessInstanceID string) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_processSpawnSync); err != nil {
		return fmt.Errorf("recordHistoryProcessSpawn: %w", err)
	}
	return nil
}

// RecordHistoryProcessAbort records the process aborting into the history object.
func (s *HistoryOperations) RecordHistoryProcessAbort(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_processAbort); err != nil {
		return fmt.Errorf("recordHistoryProcessAbort: %w", err)
	}
	return nil
}

// RecordHistoryCompensationCheckpoint records the process aborting into the history object.
func (s *HistoryOperations) RecordHistoryCompensationCheckpoint(ctx context.Context, state *model.WorkflowState) error {
	if err := s.RecordHistory(ctx, state, model.ProcessHistoryType_compensationCheckpoint); err != nil {
		return fmt.Errorf("recordHistoryCompensationCheckpoint: %w", err)
	}
	return nil
}

// GetProcessHistory fetches the history object for a process.
func (s *HistoryOperations) GetProcessHistory(ctx context.Context, processInstanceId string, wch chan<- *model.ProcessHistoryEntry, errs chan<- error) {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		errs <- fmt.Errorf("get KVs for ns %s: %w", ns, err)
		return
	}
	wfHistory := nsKVs.WfHistory
	keys, err := common.KeyPrefixSearch(ctx, s.natsService.Js, wfHistory, processInstanceId, common.KeyPrefixResultOpts{Sort: true})
	if err != nil {
		errs <- fmt.Errorf("get process history: %w", err)
		return
	}

	for _, key := range keys {
		entry := &model.ProcessHistoryEntry{}
		err := common.LoadObj(ctx, nsKVs.WfHistory, key, entry)
		if err != nil {
			errs <- fmt.Errorf("get process history item: %w", err)
			return
		}
		wch <- entry
	}
}

// GetProcessHistoryItem retrieves a process history entry based on the given process instance ID, tracking ID, and history type.
// If the entry is successfully retrieved, it is unmarshaled into a model.ProcessHistoryEntry object and returned.
// If an error occurs during the retrieval or unmarshaling process, an error is returned.
func (s *HistoryOperations) GetProcessHistoryItem(ctx context.Context, processInstanceID string, trackingID string, historyType model.ProcessHistoryType) (*model.ProcessHistoryEntry, error) {
	ns := subj.GetNS(ctx)
	kvs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get key value stores for namespace: %w", err)
	}
	entry, err := kvs.WfHistory.Get(ctx, processInstanceID+"."+trackingID+"."+strconv.Itoa(int(historyType)))
	if err != nil {
		return nil, fmt.Errorf("get history entry: %w", err)
	}
	ret := &model.ProcessHistoryEntry{}
	err = proto.Unmarshal(entry.Value(), ret)
	if err != nil {
		return nil, fmt.Errorf("unmarshal history entry: %w", err)
	}
	return ret, nil
}

var (
	activityExecute  = processHistoryTypeString(model.ProcessHistoryType_activityExecute)
	activityComplete = processHistoryTypeString(model.ProcessHistoryType_activityComplete)
	activityAbort    = processHistoryTypeString(model.ProcessHistoryType_activityAbort)
	jobExecute       = processHistoryTypeString(model.ProcessHistoryType_jobExecute)
	jobComplete      = processHistoryTypeString(model.ProcessHistoryType_jobComplete)
	jobAbort         = processHistoryTypeString(model.ProcessHistoryType_jobAbort)
)

func processHistoryTypeString(typeName model.ProcessHistoryType) string {
	return fmt.Sprintf("%d", typeName)
}

// GetActiveEntries returns a list of workflow statuses for the specified process instance ID.
func (s *HistoryOperations) GetActiveEntries(ctx context.Context, processInstanceID string, result chan<- *model.ProcessHistoryEntry, errs chan<- error) {

	ns := subj.GetNS(ctx)
	kvs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		errs <- fmt.Errorf("get kvs for namespace: %w", err)
		return
	}
	keys, err := common.KeyPrefixSearchMap(ctx, s.natsService.Js, kvs.WfHistory, processInstanceID, common.KeyPrefixResultOpts{})
	if err != nil {
		errs <- fmt.Errorf("key prefix search in history for processinstance ID: %w", err)
		return
	}
	for k := range keys {
		dot := strings.LastIndexByte(k, '.')
		state := k[dot+1:]
		entryId := k[:dot]
		select {
		case <-ctx.Done():
			return
		default:
		}
		switch state {
		case activityExecute:
			if _, ok := keys[entryId+"."+activityComplete]; ok {
				continue
			}
			if _, ok := keys[entryId+"."+activityAbort]; ok {
				continue
			}
		case jobExecute:
			if _, ok := keys[entryId+"."+jobComplete]; ok {
				continue
			}
			if _, ok := keys[entryId+"."+jobAbort]; ok {
				continue
			}
		default:
			continue
		}
		item := &model.ProcessHistoryEntry{}
		if err := common.LoadObj(ctx, kvs.WfHistory, k, item); err != nil {
			errs <- fmt.Errorf("get process history item: %w", err)
			return
		} else {
			result <- item
		}
	}
}

// GetProcessHistoryItemForElement retrieves history entry for the given process instance id and element id
func (s *HistoryOperations) GetProcessHistoryItemForElement(ctx context.Context, processInstanceId string, elementId string) (*model.ProcessHistoryEntry, error) {
	ns := subj.GetNS(ctx)
	kvs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get kvs for namespace: %w", err)
	}

	processInstanceHistoryKeys, err := common.KeyPrefixSearch(ctx, s.natsService.Js, kvs.WfHistory, processInstanceId, common.KeyPrefixResultOpts{})
	if err != nil {
		return nil, fmt.Errorf("get history for processInstanceId: %w", err)
	}

	for _, key := range processInstanceHistoryKeys {
		keySegments := strings.Split(key, ".")
		historyType, err := strconv.ParseInt(keySegments[len(keySegments)-1], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("parsing historyType: %w", err)
		}
		if int64(model.ProcessHistoryType_activityExecute) == historyType {
			historyItem := &model.ProcessHistoryEntry{}
			if err := common.LoadObj(ctx, kvs.WfHistory, key, historyItem); err != nil {
				return nil, fmt.Errorf("getting history item: %w", err)
			}
			if historyItem.WorkflowState.ElementId == elementId {
				return historyItem, nil
			}
		}
	}

	return nil, nil
}

// deleteProcessHistory deletes the process history for a given process ID in A SHAR namespace, process history gets spooled to a.
func (s *Engine) deleteProcessHistory(ctx context.Context, processId string) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)

	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	ks, err := common.KeyPrefixSearch(ctx, s.natsService.Js, nsKVs.WfHistory, processId, common.KeyPrefixResultOpts{})
	if err != nil {
		return fmt.Errorf("keyPrefixSearch: %w", err)
	}
	for _, k := range ks {
		if item, err := nsKVs.WfHistory.Get(ctx, k); err != nil {
			return fmt.Errorf("get workflow history item: %w", err)
		} else {
			msg := nats.NewMsg(messages.WorkflowSystemHistoryArchive)
			msg.Header.Add("KEY", k)
			msg.Data = item.Value()
			if err := s.natsService.Conn.PublishMsg(msg); err != nil {
				return fmt.Errorf("publish workflow history archive item: %w", err)
			}
		}
		if err := nsKVs.WfHistory.Delete(ctx, k); errors2.Is(err, jetstream.ErrKeyNotFound) {
			slog.Warn("key already deleted", "key", k)
		} else if err != nil {
			return fmt.Errorf("delete key %s: %w", k, err)
		}
	}
	return nil
}
