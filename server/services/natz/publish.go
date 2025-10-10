package natz

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	"gitlab.com/shar-workflow/shar/model"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// Serializer returns a byte array or error if unsuccessful
type Serializer interface {
	Serialize() ([]byte, error)
}

// ProtoSerializer returns a serializer for a proto message
func ProtoSerializer(msg proto.Message) *protoSerializer {
	return &protoSerializer{proto: msg}
}

type protoSerializer struct {
	proto proto.Message
}

// Serialize is serializer implementation for proto messages
func (p *protoSerializer) Serialize() ([]byte, error) {
	marshal, err := proto.Marshal(p.proto)
	if err != nil {
		return nil, fmt.Errorf("marshal proto: %w", err)
	}
	return marshal, nil
}

// ByteArraySerializer is pass through serializer
func ByteArraySerializer(byteArray []byte) *byteArraySerializer {
	return &byteArraySerializer{byteArray}
}

type byteArraySerializer struct {
	bytes []byte
}

// Serialize is serializer implementation for byte arrays
func (s *byteArraySerializer) Serialize() ([]byte, error) {
	return s.bytes, nil
}

// MsgHeader defines a header on a nats message
type MsgHeader interface {
	Apply(ctx context.Context, msg *nats.Msg) error
}

type addMessageHeader struct {
	key   string
	value string
}

// Apply MsgHeader implementation
func (h addMessageHeader) Apply(_ context.Context, msg *nats.Msg) error {
	msg.Header.Add(h.key, h.value)
	return nil
}

// AddMessageHeader adds a value to the given nats message header
func AddMessageHeader(key string, value string) addMessageHeader {
	return addMessageHeader{key, value}
}

type setMessageHeader struct {
	key   string
	value string
}

func (h setMessageHeader) Apply(_ context.Context, msg *nats.Msg) error {
	msg.Header.Set(h.key, h.value)
	return nil
}

// SetMessageHeader sets a value on a given nats message header
func SetMessageHeader(key string, value string) setMessageHeader {
	return setMessageHeader{key, value}
}

type traceParentFromCtx struct {
	ctx context.Context
}

func (t traceParentFromCtx) Apply(_ context.Context, msg *nats.Msg) error {
	//TODO isn't this doing the same thing as telemetry.CtxSpanToNatsMsgMiddleware()
	//in send middleware?
	//send middleware seems to be stuff that sets values into a msg header
	//can we express it as a particular implementation of a MsgHeader???
	//it would simplify things and remove duplication
	if spCtx := trace.SpanContextFromContext(t.ctx); spCtx.IsValid() {
		msg.Header.Add("traceparent", telemetry.NewTraceParent(spCtx.TraceID(), spCtx.SpanID()))
	}
	return nil
}

// TraceParentFromCtx extracts trace id from ctx and sets it as a nats header
func TraceParentFromCtx(ctx context.Context) traceParentFromCtx {
	return traceParentFromCtx{ctx}
}

// Publisher provides a standard way to publish messages to nats
type Publisher struct {
	jetStream  jetstream.JetStream
	pubTimeout time.Duration
}

// NewPublisher creates a new Publisher
func NewPublisher(nc *NatsConnConfiguration) (*Publisher, error) {
	jetStream, err := newJetstream(nc.JetStreamDomain, nc.TxConn)
	if err != nil {
		return nil, fmt.Errorf("create publisher jetstream: %w", err)
	}

	return &Publisher{
		jetStream:  jetStream,
		pubTimeout: time.Second * 30,
	}, nil
}

// Publish publishes a nats message to the given subject with the headers and serializable payload
func (p *Publisher) Publish(ctx context.Context, subject string, headers []MsgHeader, payloadSerializer Serializer) error {
	msg := nats.NewMsg(subject)

	for _, h := range headers {
		err := h.Apply(ctx, msg)
		if err != nil {
			return fmt.Errorf("add header: %w", err)
		}
	}

	payload, err := payloadSerializer.Serialize()
	if err != nil {
		return fmt.Errorf("serializing payload failed: %w", err)
	}

	msg.Data = payload

	pubCtx, cancel := context.WithTimeout(ctx, p.pubTimeout)
	defer cancel()

	id := ksuid.New().String()
	if _, err := p.jetStream.PublishMsg(ctx, msg, jetstream.WithMsgID(id)); err != nil {
		log := logx.FromContext(pubCtx)
		log.Error("publish message", "error", err, slog.String("nats.msg.id", id), slog.Any("msg", msg), slog.String("subject", msg.Subject))
		return fmt.Errorf("publish message: %w", err)
	}
	return nil
}

func newJetstream(jetstreamDomain string, natsConn *nats.Conn) (jetstream.JetStream, error) { //nolint:ireturn
	var js jetstream.JetStream
	if jetstreamDomain != "" {
		js2, err := jetstream.NewWithDomain(natsConn, jetstreamDomain)
		if err != nil {
			return nil, fmt.Errorf("create jetStream with domain: %w", err)
		}
		js = js2
	} else {
		js2, err := jetstream.New(natsConn)
		if err != nil {
			return nil, fmt.Errorf("create jetStream: %w", err)
		}
		js = js2
	}
	return js, nil
}

// PublishWorkflowState publishes a SHAR state object to a given subject
func (ns *NatsService) PublishWorkflowState(ctx context.Context, stateName string, state *model.WorkflowState, headers ...MsgHeader) error {
	msg := nats.NewMsg(subj.NS(stateName, subj.GetNS(ctx)))

	//TODO I think this is only ever set with timer/embargo stuff
	for _, header := range headers {
		header.Apply(ctx, msg)
		//msg.Header.Set(header.Key, header.Value)
	}

	setMsgHeaderFn := SetMessageHeader("Type", "*model.WorkflowState")
	setMsgHeaderFn.Apply(ctx, msg)
	//msg.Header.Set("Type", "*model.WorkflowState")

	//TODO consider parameterising this alongside the other header as a first step
	// this will preserve functionality while we rationalise all other client calls.
	// We can then see if it makes sense to try to express the context stuff in terms of
	// MsgHeader
	//This also appears to be very similar to some code in history-pgsql and history-natskv
	// which gets the trace parent from ctx and sets the traceparent header
	wrappedMessage := common.NewNatsMsgWrapper(msg)
	for _, i := range ns.sendMiddleware {
		if err := i(ctx, wrappedMessage); err != nil {
			return fmt.Errorf("apply middleware %v: %w", reflect.TypeOf(i), err)
		}
	}
	if !trace.SpanContextFromContext(ctx).IsValid() {
		msg.Header.Set("traceparent", state.TraceParent)
	}

	state.UnixTimeNano = time.Now().UnixNano()
	b, err := proto.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal proto during publish workflow state: %w", err)
	}
	msg.Data = b

	if err = ns.publish(ctx, msg); err != nil {
		return fmt.Errorf("publish message: %w", err)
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

	if err = ns.publish(ctx, msg); err != nil {
		return fmt.Errorf("publish message: %w", err)
	}
	return nil
}

func (ns *NatsService) publish(ctx context.Context, msg *nats.Msg) error {
	if err := header.FromCtxToMsgHeader(ctx, &msg.Header); err != nil {
		return fmt.Errorf("add ctx headers to published message: %w", err)
	}
	msg.Header.Set(header.SharNamespace, subj.GetNS(ctx))

	pubCtx, cancel := context.WithTimeout(ctx, ns.publishTimeout)
	defer cancel()

	id := ksuid.New().String()
	if _, err := ns.TxJS.PublishMsg(ctx, msg, jetstream.WithMsgID(id)); err != nil {
		log := logx.FromContext(pubCtx)
		log.Error("publish message", "error", err, slog.String("nats.msg.id", id), slog.Any("msg", msg), slog.String("subject", msg.Subject))
		return fmt.Errorf("publish message: %w", err)
	}
	return nil
}
