package server

import (
	"context"
	"fmt"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/vmihailenco/msgpack/v5"
	"gitlab.com/shar-workflow/shar/common/cache"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"os"
	"time"
)

type Server struct {
	Transforms       *TransformConfig
	cache            cache.Backend[string, map[string]string]
	processHeadersKV jetstream.KeyValue
	headerCap        jetstream.Consumer
	headerConsumeCtx jetstream.ConsumeContext
	Models           map[string][]byte
}

func (s Server) Start() {
	go func() {

	}()
}

func (s Server) SetProcessInstanceHeaders(ctx context.Context, key string, pi *model.ProcessInstance) error {
	hdr := make(map[string]string)
	if err := msgpack.Unmarshal(pi.Headers, &hdr); err != nil {
		slog.Error("decode process headers", slog.String("error", err.Error()), slog.String(keys.ProcessInstanceID, pi.ProcessInstanceId))
		return err
	}
	if _, err := s.processHeadersKV.Put(ctx, key, pi.Headers); err != nil {
		slog.Error("store process headers", slog.String("error", err.Error()), slog.String(keys.ProcessInstanceID, pi.ProcessInstanceId))
	}
	s.cache.Set(key, hdr)
	return nil
}

func (s Server) GetProcessInstanceHeaders(ctx context.Context, key string) map[string]string {
	hdr, hit := s.cache.Get(key)
	var pi *model.ProcessInstance
	if !hit {
		v, err := s.processHeadersKV.Get(ctx, key)
		if err != nil {
			return nil
		}
		pi = &model.ProcessInstance{}
		if err := proto.Unmarshal(v.Value(), pi); err != nil {
			slog.Error("unmarshall process instance", slog.String("error", err.Error()), slog.String(keys.ProcessInstanceID, pi.ProcessInstanceId))
			return nil
		}
		hdr = make(map[string]string)
		if err := msgpack.Unmarshal(pi.Headers, &hdr); err != nil {
			slog.Error("unmarshall headers", slog.String("error", err.Error()), slog.String(keys.ProcessInstanceID, pi.ProcessInstanceId))
			return nil
		}
		s.cache.Set(key, hdr)
	}
	return hdr
}

func New(ctx context.Context, nc *natz.NatsConnConfiguration, transforms *TransformConfig) (*Server, error) {

	ristrettoCache, err := cache.NewRistrettoCacheBackend[string, map[string]string]()
	if err != nil {
		panic(fmt.Errorf("create ristretto cache: %w", err))
	}
	models := make(map[string][]byte)
	for k, v := range transforms.Models {
		b, err := os.ReadFile(v)
		if err != nil {
			return nil, fmt.Errorf("read model %s: %w", v, err)
		}
		models[k] = b
	}
	s := &Server{
		Models:     models,
		Transforms: transforms,
		cache:      ristrettoCache,
	}
	if err := transforms.initialize(s); err != nil {
		return nil, fmt.Errorf("transform initialize: %w", err)
	}
	js, err := jetstream.New(nc.Conn)
	if err != nil {
		return nil, err
	}

	s.processHeadersKV, err = js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      "RouterProcessInstance",
		Description: "",
		TTL:         time.Hour * 72,
		Storage:     nc.StorageType,
		Compression: true,
	})

	hc, err := js.CreateOrUpdateConsumer(ctx, "WORKFLOW", jetstream.ConsumerConfig{
		Durable:        "ProcessInstanceCapture",
		Description:    "Captures process instance headers for use during routing",
		FilterSubjects: []string{"WORKFLOW.*.System.ProcessInstance.Create"},
		MemoryStorage:  nc.StorageType == jetstream.MemoryStorage,
	})
	if err != nil {
		panic(err)
	}

	s.headerCap = hc

	s.headerConsumeCtx, err = hc.Consume(func(msg jetstream.Msg) {
		pi := &model.ProcessInstance{}
		if err := proto.Unmarshal(msg.Data(), pi); err != nil {
			slog.ErrorContext(ctx, "unmarshal process instance", slog.String("error", err.Error()))
		}
		//ns := strings.SplitN(msg.Subject(), ".", 2)[1]
		s.SetProcessInstanceHeaders(ctx, pi.ExecutionId, pi)
	})
	if err != nil {
		panic(err)
	}

	for _, i := range s.Transforms.Transforms {
		consumer, err := js.CreateOrUpdateConsumer(ctx, "WORKFLOW", jetstream.ConsumerConfig{
			Durable:        "route_" + i.Name,
			MaxAckPending:  1,
			MemoryStorage:  nc.StorageType == jetstream.MemoryStorage,
			FilterSubjects: i.Input,
		})
		if err != nil {
			return nil, err
		}
		go func() {
			cctx, err := consumer.Consume(func(msg jetstream.Msg) {
				newMsg := i.Execute(ctx, msg)
				if newMsg == nil {
					return
				}
				newMsg.Reply = ""
				slog.Debug("route", slog.String("subject", newMsg.Subject))
				if err := nc.TxConn.PublishMsg(newMsg); err != nil {
					slog.Error("publish msg", slog.String("error", err.Error()), slog.String("subject", newMsg.Subject))
				}
			})
			defer cctx.Drain()
			if err != nil {
				panic(err)
			}
			time.Sleep(time.Hour * 99999)
		}()
	}
	return s, nil
}
