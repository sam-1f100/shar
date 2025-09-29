package store

import (
	"context"
	errors2 "errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// NewNatsHistory creates a new history store based upon NATS JetStream KV
func NewNatsHistory(ns *natz.NatsService) *natsHistoryStore {
	s := &natsHistoryStore{
		natsSvc: ns,
		nsKv:    make(map[string]jetstream.KeyValue),
	}
	return s
}

type natsHistoryStore struct {
	natsSvc  *natz.NatsService
	nsKv     map[string]jetstream.KeyValue
	nsKvLock sync.RWMutex
}

func (s *natsHistoryStore) IsComplete(ctx context.Context, ns string, processInstanceId string, id string) (bool, error) {
	panic("implement IsComplete")
}
func (s *natsHistoryStore) Delete(ctx context.Context, ns string, processInstanceId string) error {
	nsKV, err := s.kvFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	ks, err := common.KeyPrefixSearch(ctx, s.natsSvc.Js, nsKV, processInstanceId, common.KeyPrefixResultOpts{})
	if err != nil {
		return fmt.Errorf("keyPrefixSearch: %w", err)
	}
	for _, k := range ks {
		if item, err := nsKV.Get(ctx, k); err != nil {
			return fmt.Errorf("get workflow history item: %w", err)
		} else {
			msg := nats.NewMsg(subj.NS(messages.WorkflowSystemHistoryArchive, ns))
			msg.Header.Add("KEY", k)
			msg.Header.Add(header.SharNamespace, ns)
			if spCtx := trace.SpanContextFromContext(ctx); spCtx.IsValid() {
				msg.Header.Add("traceparent", telemetry.NewTraceParent(spCtx.TraceID(), spCtx.SpanID()))
			}
			msg.Data = item.Value()
			if err := s.natsSvc.Conn.PublishMsg(msg); err != nil {
				return fmt.Errorf("publish workflow history archive item: %w", err)
			}
		}
		if err := nsKV.Delete(ctx, k); errors2.Is(err, jetstream.ErrKeyNotFound) {
			slog.Warn("key already deleted", "key", k)
		} else if err != nil {
			return fmt.Errorf("delete key %s: %w", k, err)
		}
	}
	return nil
}
func (s *natsHistoryStore) Record(ctx context.Context, ns string, state *model.WorkflowState, action model.ProcessHistoryType) error {
	nsKV, err := s.kvFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get history kv for ns %s: %w", ns, err)
	}
	id := common.TrackingID(state.Id)
	trackingId := id.ID()
	if action == model.ProcessHistoryType_processExecute ||
		action == model.ProcessHistoryType_processComplete ||
		action == model.ProcessHistoryType_processAbort {
		trackingId = state.ProcessInstanceId
	}
	e := &model.ProcessHistoryEntry{
		ItemType:      action,
		WorkflowState: state,
	}
	newId := fmt.Sprintf("%s.%s.%d", state.ProcessInstanceId, trackingId, action)
	if err := common.SaveObj(ctx, nsKV, newId, e); err != nil {
		return &errors.ErrWorkflowFatal{Err: fmt.Errorf("recording history: %w", err)}
	}

	return nil
}

func (s *natsHistoryStore) GetItemsForElement(ctx context.Context, ns string, processInstanceId string, elementId string) ([]*model.ProcessHistoryEntry, error) {
	kvs, err := s.kvFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get kvs for namespace: %w", err)
	}

	processInstanceHistoryKeys, err := common.KeyPrefixSearch(ctx, s.natsSvc.Js, kvs, processInstanceId, common.KeyPrefixResultOpts{})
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
			if err := common.LoadObj(ctx, kvs, key, historyItem); err != nil {
				return nil, fmt.Errorf("getting history item: %w", err)
			}
			if historyItem.WorkflowState.ElementId == elementId {
				return []*model.ProcessHistoryEntry{historyItem}, nil
			}
		}
	}

	return nil, nil
}
func (s *natsHistoryStore) GetItem(ctx context.Context, ns string, processInstanceID string, trackingID string, historyType model.ProcessHistoryType) (*model.ProcessHistoryEntry, error) {
	kv, err := s.kvFor(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("get key value stores for namespace: %w", err)
	}
	entry, err := kv.Get(ctx, processInstanceID+"."+trackingID+"."+strconv.Itoa(int(historyType)))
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
func (s *natsHistoryStore) Get(ctx context.Context, ns string, processInstanceId string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		kv, err := s.kvFor(ctx, ns)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get kv store for ns %s: %w", ns, err)}
			return
		}
		keys, err := common.KeyPrefixSearch(ctx, s.natsSvc.Js, kv, processInstanceId, common.KeyPrefixResultOpts{})
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("key prefix search for processInstanceId: %w", err)}
			return
		}
		for _, key := range keys {
			item, err := kv.Get(ctx, key)
			if err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get item for processInstanceId %s: %w", key, err)}
				return
			}
			entry := &model.ProcessHistoryEntry{}
			if err := proto.Unmarshal(item.Value(), entry); err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("unmarshal item for processInstanceId %s: %w", key, err)}
				return
			}
			ret <- data.Result[*model.ProcessHistoryEntry]{Value: entry}
		}
	}()
	return ret
}
func (s *natsHistoryStore) GetCompensable(ctx context.Context, ns string, processInstanceId string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		res := s.Get(ctx, ns, processInstanceId)
		for r := range res {
			if r.Err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get history items: %w", r.Err)}
				break
			}
			// Don't include any history output as a result of compensation
			// Only include history items that are compensable
			if r.Value.Compensating {
				continue
			}
			if !r.Value.WorkflowState.IsCompensable {
				continue
			}
			switch r.Value.ItemType {
			case model.ProcessHistoryType_jobExecute:
				ret <- data.Result[*model.ProcessHistoryEntry]{Value: r.Value}
			}
		}
	}()
	return ret
}
func (s *natsHistoryStore) GetActiveStates(ctx context.Context, ns string, processInstanceId string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		kvs, err := s.kvFor(ctx, ns)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get kvs for namespace: %w", err)}
			return
		}
		keys, err := common.KeyPrefixSearchMap(ctx, s.natsSvc.Js, kvs, processInstanceId, common.KeyPrefixResultOpts{})
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("key prefix search in history for processinstance ID: %w", err)}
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
			if err := common.LoadObj(ctx, kvs, k, item); err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get process history item: %w", err)}
				return
			} else {
				ret <- data.Result[*model.ProcessHistoryEntry]{Value: item}
			}
		}
	}()
	return ret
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

//nolint:ireturn
func (s *natsHistoryStore) kvFor(ctx context.Context, ns string) (jetstream.KeyValue, error) {
	s.nsKvLock.Lock()
	kv, ok := s.nsKv[ns]
	s.nsKvLock.Unlock()
	if ok {
		return kv, nil
	}
	kv, err := s.natsSvc.Js.KeyValue(ctx, namespace.PrefixWith(ns, "history"))
	if errors2.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = s.natsSvc.Js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: namespace.PrefixWith(ns, "history"),
		})
		if err != nil {
			return nil, fmt.Errorf("create history KV for ns %s: %w", ns, err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("get history KV for ns %s: %w", ns, err)
	}
	s.nsKvLock.Lock()
	s.nsKv[ns] = kv
	s.nsKvLock.Unlock()
	return kv, nil
}
