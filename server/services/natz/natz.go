package natz

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"sync"
	"time"

	"github.com/goccy/go-yaml"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/middleware"
	"gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/common/setup"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	"gitlab.com/shar-workflow/shar/internal"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// NatsConfig holds the current nats configuration for SHAR.
//
//go:embed nats-config.yaml
var NatsConfig string

// NatsConnConfiguration represents the configuration for a NATS connection.
//
// - Conn: The NATS connection.
// - TxConn: The transactional NATS connection.
// - StorageType: The storage type for JetStream.
type NatsConnConfiguration struct {
	Conn            *nats.Conn
	TxConn          *nats.Conn
	StorageType     jetstream.StorageType
	JetStreamDomain string
}

// NatsService contains items enabling nats related communications e.g. publish, nats object manipulation
// via jetstream and namespaced KV access.
type NatsService struct {
	Js             jetstream.JetStream
	TxJS           jetstream.JetStream
	Conn           common.NatsConn
	txConn         common.NatsConn
	StorageType    jetstream.StorageType
	sharKvs        map[string]*NamespaceKvs
	Rwmx           sync.RWMutex
	publishTimeout time.Duration
	sendMiddleware []middleware.Send
}

// NamespaceKvs defines all the key value stores shar needs to operate
type NamespaceKvs struct {
	WfExecution       jetstream.KeyValue
	WfProcessInstance jetstream.KeyValue
	WfUserTasks       jetstream.KeyValue
	WfTaskSpec        jetstream.KeyValue
	WfTaskSpecVer     jetstream.KeyValue
	Wf                jetstream.KeyValue
	WfVersion         jetstream.KeyValue
	WfTelemetry       jetstream.KeyValue
	Job               jetstream.KeyValue
	OwnerName         jetstream.KeyValue
	OwnerID           jetstream.KeyValue
	WfClientTask      jetstream.KeyValue
	WfGateway         jetstream.KeyValue
	//REM: WfHistory         jetstream.KeyValue
	WfLock          jetstream.KeyValue
	WfMsgTypes      jetstream.KeyValue
	WfProcess       jetstream.KeyValue
	WfMessages      jetstream.KeyValue
	WfClients       jetstream.KeyValue
	WfFatalError    jetstream.KeyValue
	WfUserTaskState jetstream.KeyValue
}

// NewNatsService constructs a new NatsService
func NewNatsService(nc *NatsConnConfiguration) (*NatsService, error) {
	ns := namespace.Default

	var js jetstream.JetStream
	if nc.JetStreamDomain != "" {
		js2, err := jetstream.NewWithDomain(nc.Conn, nc.JetStreamDomain)
		if err != nil {
			return nil, fmt.Errorf("connect to jetstream: %w", err)
		}
		js = js2
	} else {
		js2, err := jetstream.New(nc.Conn)
		if err != nil {
			return nil, fmt.Errorf("connect to jetstream: %w", err)
		}
		js = js2
	}

	var txJS jetstream.JetStream
	if nc.JetStreamDomain != "" {
		txJS2, err := jetstream.NewWithDomain(nc.TxConn, nc.JetStreamDomain)
		if err != nil {
			return nil, fmt.Errorf("connect to tx jetstream: %w", err)
		}
		txJS = txJS2
	} else {
		txJS2, err := jetstream.New(nc.TxConn)
		if err != nil {
			return nil, fmt.Errorf("connect to tx jetstream: %w", err)
		}
		txJS = txJS2
	}

	ctx := context.Background()
	if err := setup.Nats(ctx, nc.Conn, js, nc.StorageType, NatsConfig, true, ns); err != nil {
		return nil, fmt.Errorf("set up nats queue insfrastructure: %w", err)
	}

	nKvs, err2 := initNamespacedKvs(ctx, ns, js, nc.StorageType, NatsConfig)
	if err2 != nil {
		return nil, fmt.Errorf("failed to init kvs for ns %s, %w", ns, err2)
	}

	return &NatsService{
		Js:             js,
		TxJS:           txJS,
		Conn:           nc.Conn,
		txConn:         nc.TxConn,
		StorageType:    nc.StorageType,
		sharKvs:        map[string]*NamespaceKvs{ns: nKvs},
		publishTimeout: time.Second * 30,
		sendMiddleware: []middleware.Send{telemetry.CtxSpanToNatsMsgMiddleware()},
	}, nil

}

// PublishWorkflowState publishes a SHAR state object to a given subject
func (ns *NatsService) PublishWorkflowState(ctx context.Context, stateName string, state *model.WorkflowState, opts ...PublishOpt) error {
	//TODO there's no point in having PublishOptions,
	//they ultimately just set headers on the nats message, why don't we just do this
	//instead of making things more complicated with PublishOptions
	//x c.headers isn't even used.
	//c.ID only appears to be set here

	c := &PublishOptions{}
	for _, i := range opts {
		i.Apply(c)
	}
	state.UnixTimeNano = time.Now().UnixNano()

	msg := nats.NewMsg(subj.NS(stateName, subj.GetNS(ctx)))
	msg.Header.Set(internal.EmbargoNatsHeader, strconv.Itoa(c.Embargo))
	msg.Header.Set(header.SharNamespace, subj.GetNS(ctx))
	msg.Header.Set("Type", "*model.WorkflowState")

	b, err := proto.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal proto during publish workflow state: %w", err)
	}
	msg.Data = b
	if err := header.FromCtxToMsgHeader(ctx, &msg.Header); err != nil {
		return fmt.Errorf("add header to published workflow state: %w", err)
	}

	wrappedMessage := common.NewNatsMsgWrapper(msg)
	for _, i := range ns.sendMiddleware {
		if err := i(ctx, wrappedMessage); err != nil {
			return fmt.Errorf("apply middleware %ns: %w", reflect.TypeOf(i), err)
		}
	}

	if !trace.SpanContextFromContext(ctx).IsValid() {
		msg.Header.Set("traceparent", state.TraceParent)
	}

	pubCtx, cancel := context.WithTimeout(ctx, ns.publishTimeout)
	defer cancel()
	if c.ID == "" {
		c.ID = ksuid.New().String()
	}

	if _, err := ns.TxJS.PublishMsg(pubCtx, msg, jetstream.WithMsgID(c.ID)); err != nil {
		log := logx.FromContext(ctx)
		log.Error("publish message", "error", err, slog.String("nats.msg.id", c.ID), slog.Any("state", state), slog.String("subject", msg.Subject))
		return fmt.Errorf("publish workflow state message: %w", err)
	}

	return nil
}

// PublishMsg publishes a workflow message.
func (ns *NatsService) PublishMsg(ctx context.Context, subject string, sharMsg proto.Message) error {
	//TODO should this be in natsService???
	msg := nats.NewMsg(subject)
	b, err := proto.Marshal(sharMsg)
	if err != nil {
		return fmt.Errorf("marshal message for publishing: %w", err)
	}
	msg.Data = b
	if err := header.FromCtxToMsgHeader(ctx, &msg.Header); err != nil {
		return fmt.Errorf("add header to published message: %w", err)
	}
	msg.Header.Set(header.SharNamespace, subj.GetNS(ctx))
	pubCtx, cancel := context.WithTimeout(ctx, ns.publishTimeout)
	defer cancel()
	id := ksuid.New().String()
	if _, err := ns.TxJS.PublishMsg(ctx, msg, jetstream.WithMsgID(id)); err != nil {
		log := logx.FromContext(pubCtx)
		log.Error("publish message", "error", err, slog.String("nats.msg.id", id), slog.Any("msg", sharMsg), slog.String("subject", msg.Subject))
		return fmt.Errorf("publish message: %w", err)
	}
	return nil
}

// KvsFor retrieves the shar KVs for a given namespace. If they do not exist for a namespace,
// it will initialise them and store them in a map for future lookup.
func (s *NatsService) KvsFor(ctx context.Context, ns string) (*NamespaceKvs, error) {
	s.Rwmx.RLock()
	if nsKvs, exists := s.sharKvs[ns]; !exists {
		s.Rwmx.RUnlock()
		s.Rwmx.Lock()
		kvs, err := initNamespacedKvs(ctx, ns, s.Js, s.StorageType, NatsConfig)
		if err != nil {
			s.Rwmx.Unlock()
			return nil, fmt.Errorf("failed to initialise KVs for namespace %s: %w", ns, err)
		}

		s.sharKvs[ns] = kvs
		s.Rwmx.Unlock()
		return kvs, nil
	} else {
		s.Rwmx.RUnlock()
		return nsKvs, nil
	}
}

func initNamespacedKvs(ctx context.Context, ns string, js jetstream.JetStream, storageType jetstream.StorageType, config string) (*NamespaceKvs, error) {
	cfg := &setup.NatsConfig{}
	if err := yaml.Unmarshal([]byte(config), cfg); err != nil {
		return nil, fmt.Errorf("initNamespacedKvs - parse nats-config.yaml: %w", err)
	}
	err := setup.EnsureBuckets(ctx, cfg, js, storageType, ns)
	if err != nil {
		return nil, fmt.Errorf("initNamespacedKvs - EnsureBuckets: %w", err)
	}

	nKvs := NamespaceKvs{}
	kvs := make(map[string]*jetstream.KeyValue)

	kvs[namespace.PrefixWith(ns, messages.KvExecution)] = &nKvs.WfExecution
	kvs[namespace.PrefixWith(ns, messages.KvTelemetry)] = &nKvs.WfTelemetry
	kvs[namespace.PrefixWith(ns, messages.KvDefinition)] = &nKvs.Wf
	kvs[namespace.PrefixWith(ns, messages.KvJob)] = &nKvs.Job
	kvs[namespace.PrefixWith(ns, messages.KvVersion)] = &nKvs.WfVersion
	kvs[namespace.PrefixWith(ns, messages.KvUserTask)] = &nKvs.WfUserTasks
	kvs[namespace.PrefixWith(ns, messages.KvOwnerID)] = &nKvs.OwnerID
	kvs[namespace.PrefixWith(ns, messages.KvOwnerName)] = &nKvs.OwnerName
	kvs[namespace.PrefixWith(ns, messages.KvClientTaskID)] = &nKvs.WfClientTask
	kvs[namespace.PrefixWith(ns, messages.KvProcessInstance)] = &nKvs.WfProcessInstance
	kvs[namespace.PrefixWith(ns, messages.KvGateway)] = &nKvs.WfGateway
	//REM: kvs[namespace.PrefixWith(ns, messages.KvHistory)] = &nKvs.WfHistory
	kvs[namespace.PrefixWith(ns, messages.KvLock)] = &nKvs.WfLock
	kvs[namespace.PrefixWith(ns, messages.KvMessageTypes)] = &nKvs.WfMsgTypes
	kvs[namespace.PrefixWith(ns, messages.KvTaskSpec)] = &nKvs.WfTaskSpec
	kvs[namespace.PrefixWith(ns, messages.KvTaskSpecVersions)] = &nKvs.WfTaskSpecVer
	kvs[namespace.PrefixWith(ns, messages.KvProcess)] = &nKvs.WfProcess
	kvs[namespace.PrefixWith(ns, messages.KvMessages)] = &nKvs.WfMessages
	kvs[namespace.PrefixWith(ns, messages.KvClients)] = &nKvs.WfClients
	kvs[namespace.PrefixWith(ns, messages.KvFatalError)] = &nKvs.WfFatalError
	kvs[namespace.PrefixWith(ns, messages.KvUserTaskState)] = &nKvs.WfUserTaskState
	for k, v := range kvs {
		kv, err := js.KeyValue(ctx, k)
		if err != nil {
			return nil, fmt.Errorf("open %s KV: %w", k, err)
		}
		*v = kv
	}
	return &nKvs, nil
}
