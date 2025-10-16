package natz

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/telemetry"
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
	Apply(msg *nats.Msg) error
}

type addMessageHeader struct {
	key   string
	value string
}

// Apply MsgHeader implementation
func (h addMessageHeader) Apply(msg *nats.Msg) error {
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

func (h setMessageHeader) Apply(msg *nats.Msg) error {
	msg.Header.Set(h.key, h.value)
	return nil
}

// SetMessageHeader sets a value on a given nats message header
func SetMessageHeader(key string, value string) setMessageHeader {
	return setMessageHeader{key, value}
}

type traceParentFromCtx struct {
	ctx                context.Context
	defaultTraceParent string
}

func (t traceParentFromCtx) Apply(msg *nats.Msg) error {
	telemetry.CtxWithSpanToNatsMsg(t.ctx, msg)
	if !trace.SpanContextFromContext(t.ctx).IsValid() && t.defaultTraceParent != "" {
		msg.Header.Set("traceparent", t.defaultTraceParent)
	}
	return nil
}

// TraceParentFromCtxToNatsHeader extracts trace id from ctx and sets it as a nats header
func TraceParentFromCtxToNatsHeader(ctx context.Context, defaultTraceParentHeader string) traceParentFromCtx {
	return traceParentFromCtx{ctx: ctx, defaultTraceParent: defaultTraceParentHeader}
}

type ctxVarsFromCtx struct {
	ctx context.Context
}

func (t ctxVarsFromCtx) Apply(msg *nats.Msg) error {
	if err := header.FromCtxToMsgHeader(t.ctx, &msg.Header); err != nil {
		return fmt.Errorf("add ctx headers to published message: %w", err)
	}
	return nil
}

// CtxVarsToNatsHeader copes ctx vars to nats header
func CtxVarsToNatsHeader(ctx context.Context) ctxVarsFromCtx {
	return ctxVarsFromCtx{ctx: ctx}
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
		err := h.Apply(msg)
		if err != nil {
			return fmt.Errorf("apply header: %w", err)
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
