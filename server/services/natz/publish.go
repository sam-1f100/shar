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
	"gitlab.com/shar-workflow/shar/model"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// Serializer returns a byte array or error if unsuccessful
type Serializer interface {
	Serialize() ([]byte, error)
}

// ProtoSerializer returns a serializer for a proto message
func ProtoSerializer(msg proto.Message) Serializer {
	return &protoSerializer{proto: msg}
}

type protoSerializer struct {
	proto proto.Message
}

// Serialize is serializer implementation for proto messages
func (p *protoSerializer) Serialize() ([]byte, error) {
	return proto.Marshal(p.proto)
}

// ByteArraySerializer is pass through serializer
func ByteArraySerializer(byteArray []byte) Serializer {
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

func AddMessageHeader(key string, value string) MsgHeader {
	return addMessageHeader{key, value}
}

type setMessageHeader struct {
	key   string
	value string
}

func (h setMessageHeader) Apply(ctx context.Context, msg *nats.Msg) error {
	msg.Header.Set(h.key, h.value)
	return nil
}

func SetMessageHeader(key string, value string) MsgHeader {
	return setMessageHeader{key, value}
}

// Publisher provides a standard way to publish messages to nats
type Publisher struct {
	natsSvc *NatsService
}

// NewPublish createsa a new Publisher
func NewPublisher(natsSvc *NatsService) *Publisher {
	return &Publisher{natsSvc: natsSvc}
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

	pubCtx, cancel := context.WithTimeout(ctx, p.natsSvc.publishTimeout)
	defer cancel()

	id := ksuid.New().String()
	if _, err := p.natsSvc.TxJS.PublishMsg(ctx, msg, jetstream.WithMsgID(id)); err != nil {
		log := logx.FromContext(pubCtx)
		log.Error("publish message", "error", err, slog.String("nats.msg.id", id), slog.Any("msg", msg), slog.String("subject", msg.Subject))
		return fmt.Errorf("publish message: %w", err)
	}
	return nil
}

// PublishWorkflowState publishes a SHAR state object to a given subject
func (ns *NatsService) PublishWorkflowState(ctx context.Context, stateName string, state *model.WorkflowState, headers ...Header) error {
	msg := nats.NewMsg(subj.NS(stateName, subj.GetNS(ctx)))

	for _, header := range headers {
		msg.Header.Set(header.Key, header.Value)
	}

	msg.Header.Set("Type", "*model.WorkflowState")

	//TODO consider parameterising this alongside the other header as a first step
	// this will preserve functionality while we rationalise all other client calls.
	// We can then see if it makes sense to try to express the context stuff in terms of
	// header setting...
	wrappedMessage := common.NewNatsMsgWrapper(msg)
	for _, i := range ns.sendMiddleware {
		if err := i(ctx, wrappedMessage); err != nil {
			return fmt.Errorf("apply middleware %ns: %w", reflect.TypeOf(i), err)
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
