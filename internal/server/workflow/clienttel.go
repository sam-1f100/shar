package workflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	"gitlab.com/shar-workflow/shar/model"
	errors2 "gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
)

func (s *Engine) processTelemetryTimer(ctx context.Context) error {
	ns := subj.GetNS(ctx)
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}
	consumer, err := s.natsService.Js.CreateConsumer(ctx, natsobject.WORKFLOW_STREAM, jetstream.ConsumerConfig{
		Name:          "server_telemetry_trigger",
		Durable:       "server_telemetry_trigger",
		FilterSubject: messages.WorkflowTelemetryTimer,
	})
	if err != nil {
		return fmt.Errorf("processTelemetryTimer: create consumer for ns %s: %w", ns, err)
	}

	go func() {
		for {
			select {
			case <-s.closing:
				return
			default:

				msgs, err := consumer.Fetch(1)
				if err != nil || len(msgs.Messages()) == 0 {
					log := logx.FromContext(ctx)
					if log.Enabled(ctx, errors2.TraceLevel) {
						log.Log(ctx, errors2.TraceLevel, "pulling client telemetry message")
					}
					time.Sleep(20 * time.Second)
					continue
				}
				msg := <-msgs.Messages()
				clientKeys, err := nsKVs.WfClients.Keys(nats.Context(ctx))
				var (
					body *model.TelemetryClients
				)
				if errors.Is(err, jetstream.ErrNoKeysFound) {
					goto continueLoop
				}

				if errors.Is(err, jetstream.ErrNoKeysFound) {
					clientKeys = []string{}
				} else if err != nil {
					slog.Error("get client KV keys", "error", err)
					goto continueLoop
				}

				body = &model.TelemetryClients{Count: int32(len(clientKeys))} //nolint:gosec

				err = s.natsService.Publisher.Publish(ctx, messages.WorkflowTelemetryClientCount, nil, natz.ProtoSerializer(body))
				if err != nil {
					slog.Error("publish client telemetry", "error", err)
				}

			continueLoop:
				if err := msg.NakWithDelay(time.Second * 1); err != nil {
					slog.Warn("message nak: " + err.Error())
				}
			}
		}
	}()
	return nil
}

func (s *Engine) startTelemetry(ctx context.Context, ns string) error {
	nsKVs, err := s.natsService.KvsFor(ctx, ns)
	if err != nil {
		return fmt.Errorf("get KVs for ns %s: %w", ns, err)
	}

	publishFn := func(ctx context.Context) error {
		err := s.natsService.Publisher.Publish(ctx, messages.WorkflowTelemetryTimer, []natz.MsgHeader{natz.SetMessageHeader(header.SharNamespace, ns)}, natz.ByteArraySerializer([]byte{}))
		if err != nil {
			return fmt.Errorf("publish telemetry timer client: %w", err)
		}
		return nil
	}

	if err := common.PublishOnce(ctx, s.natsService.Js, nsKVs.WfLock, natsobject.WORKFLOW_STREAM, "TelemetryTimerConsumer", publishFn); err != nil {
		return fmt.Errorf("ensure telemetry timer message: %w", err)
	}

	if err := s.processTelemetryTimer(ctx); err != nil {
		return fmt.Errorf("run telemetry timer: %w", err)
	}
	return nil
}
