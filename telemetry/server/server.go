package server

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/middleware"
	"gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/common/setup"
	model2 "gitlab.com/shar-workflow/shar/internal/model"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/telemetry/config"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// The following variables are set by -ldflags at build time.
var (
	VersionTag string
	CommitHash string
	BuildDate  string
)

// NatsConfig holds the current configuration of the SHAR Telemetry Server
//
//go:embed nats-config.yaml
var NatsConfig string

var startActions = []string{
	messages.StateExecutionExecute, messages.StateProcessExecute, messages.StateTraversalExecute, messages.StateActivityExecute,
	messages.StateJobExecuteServiceTask, messages.StateJobExecuteUserTask, messages.StateJobExecuteManualTask, messages.StateJobExecuteSendMessage,
}

var endActions = []string{
	messages.StateTraversalComplete, messages.StateActivityComplete, messages.StateActivityAbort, messages.StateJobCompleteServiceTask,
	messages.StateExecutionComplete, messages.StateProcessTerminated, messages.StateJobAbortServiceTask, messages.StateJobCompleteUserTask,
	messages.StateJobCompleteManualTask, messages.StateJobCompleteSendMessage,
}

var endStartActionMapping = map[string]string{
	messages.StateTraversalComplete:      messages.StateTraversalExecute,
	messages.StateActivityComplete:       messages.StateActivityExecute,
	messages.StateActivityAbort:          messages.StateActivityExecute,
	messages.StateJobCompleteServiceTask: messages.StateJobExecuteServiceTask,
	messages.StateExecutionComplete:      messages.StateExecutionExecute,
	messages.StateProcessTerminated:      messages.StateProcessExecute,
	messages.StateJobAbortServiceTask:    messages.StateJobExecuteServiceTask,
	messages.StateJobCompleteUserTask:    messages.StateJobExecuteUserTask,
	messages.StateJobCompleteManualTask:  messages.StateJobExecuteManualTask,
	messages.StateJobCompleteSendMessage: messages.StateJobExecuteSendMessage,
}

// Server is the shar server type responsible for hosting the telemetry server.
type Server struct {
	js                   jetstream.JetStream
	spanKV               jetstream.KeyValue
	wfStateCounter       metric.Int64Counter
	wfStateUpDownCounter metric.Int64UpDownCounter
	Exporter             sdktrace.SpanExporter
}

// New creates a new telemetry server.
func New(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, storageType jetstream.StorageType, cfg *config.Settings) *Server {
	ctx = context.WithValue(ctx, ctxkey.Service, "shar-telemetry")
	if err := global_telemetry.Setup(ctx, "shar-telemetry"); err != nil {
		panic(err)
	}
	slog := logx.FromContext(ctx)
	slog.Info("starting telemetry server", "version", VersionTag, "commit", CommitHash, "build date", BuildDate, "environment", cfg.Environment, "host", cfg.HostID)
	// Print the details to stdout of the current SHAR telemetry server if splash is enabled:
	if cfg.SplashEnabled == "true" {
		fmt.Printf(`
███████╗██╗  ██╗ █████╗ ██████╗                                               
██╔════╝██║  ██║██╔══██╗██╔══██╗                                              
███████╗███████║███████║██████╔╝                                              
╚════██║██╔══██║██╔══██║██╔══██╗                                              
███████║██║  ██║██║  ██║██║  ██║                                              
╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝╚═╝  ╚═╝                                              
████████╗███████╗██╗     ███████╗███╗   ███╗███████╗████████╗██████╗ ██╗   ██╗
╚══██╔══╝██╔════╝██║     ██╔════╝████╗ ████║██╔════╝╚══██╔══╝██╔══██╗╚██╗ ██╔╝
   ██║   █████╗  ██║     █████╗  ██╔████╔██║█████╗     ██║   ██████╔╝ ╚████╔╝ 
   ██║   ██╔══╝  ██║     ██╔══╝  ██║╚██╔╝██║██╔══╝     ██║   ██╔══██╗  ╚██╔╝  
   ██║   ███████╗███████╗███████╗██║ ╚═╝ ██║███████╗   ██║   ██║  ██║   ██║   
   ╚═╝   ╚══════╝╚══════╝╚══════╝╚═╝     ╚═╝╚══════╝   ╚═╝   ╚═╝  ╚═╝   ╚═╝   
		` + "\n")

		t := table.NewWriter()
		t.SetStyle(table.StyleLight)
		t.SetOutputMirror(os.Stdout)
		t.AppendHeader(table.Row{"FIELD", "VALUE"})
		t.Style().Options.SeparateRows = true
		t.AppendRows([]table.Row{
			{"Environment                ", cfg.Environment},
			{"Build Time             ", BuildDate},
			{"Commit SHA             ", CommitHash},
			{"Host             ", cfg.HostID},
			{"Nats URL               ", cfg.NatsURL},
			{"Nats Jetstream Domain    ", cfg.JetStreamDomain},
			{"Log Level    ", cfg.LogLevel},
		}, table.RowConfig{AutoMerge: false})
		t.AppendSeparator()
		t.Render()
	}

	if err := setup.Nats(ctx, nc, js, storageType, NatsConfig, true, namespace.Default); err != nil {
		panic(err)
	}
	time.Sleep(1 * time.Second)
	slog.InfoContext(ctx, "set up telemetry metrics")
	wfStateCounter, err := global_telemetry.Get(ctx).MeterProvider.
		Meter(
			"instrumentation/server",
			metric.WithInstrumentationVersion("0.0.1"),
		).
		Int64Counter(
			"workflow_state",
			metric.WithDescription("how many workflow state messages have been received, tagged by subject"),
		)
	if err != nil {
		slog.Error("err getting meter provider meter counter", "err", err.Error())
	}

	wfStateUpDownCounter, err := global_telemetry.Get(ctx).MeterProvider.
		Meter(
			"instrumentation/server",
			metric.WithInstrumentationVersion("0.0.1"),
		).
		Int64UpDownCounter(
			"workflow_state_up_down",
			metric.WithDescription("how many workflow state messages are active, tagged by action"),
		)
	if err != nil {
		slog.Error("err getting meter provider meter up down counter", "err", err.Error())
	}

	return &Server{
		js:                   js,
		wfStateCounter:       wfStateCounter,
		wfStateUpDownCounter: wfStateUpDownCounter,
		Exporter:             global_telemetry.Get(ctx).SpanExporter,
	}
}

// Listen starts the telemetry server.
func (s *Server) Listen() error {
	ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-server")

	closer := make(chan struct{})

	kv, err := s.js.KeyValue(ctx, namespace.PrefixWith(namespace.Default, messages.KvTracking))
	if err != nil {
		return fmt.Errorf("listen failed to attach to tracking key value database: %w", err)
	}
	s.spanKV = kv
	err = common.Process(ctx, s.js, "WORKFLOW_TELEMETRY", "telemetry", closer, "WORKFLOW.*.State.>", "Tracing", 1, []middleware.Receive{}, s.workflowTrace, nil)
	if err != nil {
		return fmt.Errorf("listen failed to start telemetry handler: %w", err)
	}
	return nil
}

// Shutdown gracefully shuts down the server by waiting for ongoing tasks to complete within a given timeout context.
func (s *Server) Shutdown(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	con, err := s.js.Consumer(callCtx, "WORKFLOW_TELEMETRY", "Tracing")
	if err != nil {
		return fmt.Errorf("failed to get trace consumer: %w", err)
	}
	for {
		callCtx2, cancel2 := context.WithTimeout(ctx, 10*time.Second)
		defer cancel2()
		inf, err := con.Info(callCtx2)
		if err != nil {
			return fmt.Errorf("failed to get trace consumer info: %w", err)
		}
		if inf.NumPending > 0 || inf.NumAckPending > 0 {
			slog.Info("waiting for trace consumer to drain", "num_pending", inf.NumPending, "num_ack_pending", inf.NumAckPending)
			time.Sleep(1 * time.Second)
			continue
		}
		return nil
	}
}

var empty8 = [8]byte{}

func (s *Server) workflowTrace(ctx context.Context, log *slog.Logger, msg jetstream.Msg) (bool, error) {
	traceParent := msg.Headers().Get("traceparent")
	state, done, err2 := s.decodeState(ctx, msg.Data())
	if done {
		return done, err2
	}
	switch {
	case strings.HasSuffix(msg.Subject(), messages.StateExecutionExecute):
		s.incrementActionCounter(ctx, messages.StateExecutionExecute)
		s.changeActionUpDownCounter(ctx, 1, messages.StateExecutionExecute)
		// TODO: we should add a trace ID field and change this in future
		// in case we are passed a trace ID that is used instead of this
		ks, err := ksuid.Parse(state.ExecutionId)
		if err != nil {
			slog.Error("error parsing trace ID: %w", "error", err)
		}
		slog.Debug(
			"execution execute",
			slog.String("hexTraceID", hex.EncodeToString(ks.Payload())),
			slog.String("executionId", state.ExecutionId),
			slog.String("workflowId", state.WorkflowId),
		)

		if err := s.saveSpan(ctx, "Execution Start", state, state, traceParent); err != nil {
			return true, nil
		}
	case strings.HasSuffix(msg.Subject(), messages.StateProcessExecute):
		s.incrementActionCounter(ctx, messages.StateProcessExecute)
		s.changeActionUpDownCounter(ctx, 1, messages.StateProcessExecute)

		if err := s.saveSpan(ctx, "Process Start", state, state, traceParent); err != nil {
			return true, nil
		}
	case strings.HasSuffix(msg.Subject(), messages.StateTraversalExecute):
	case strings.HasSuffix(msg.Subject(), messages.StateActivityExecute):
		if err := s.spanStart(ctx, state, msg.Subject(), traceParent); err != nil {
			return true, nil
		}
	case strings.Contains(msg.Subject(), messages.StateJobExecuteServiceTask),
		strings.HasSuffix(msg.Subject(), messages.StateJobExecuteUserTask),
		strings.HasSuffix(msg.Subject(), messages.StateJobExecuteManualTask),
		strings.Contains(msg.Subject(), messages.StateJobExecuteSendMessage):
		if err := s.spanStart(ctx, state, msg.Subject(), traceParent); err != nil {
			return true, nil
		}
	case strings.HasSuffix(msg.Subject(), messages.StateTraversalComplete):
	case strings.HasSuffix(msg.Subject(), messages.StateActivityComplete),
		strings.HasSuffix(msg.Subject(), messages.StateActivityAbort):
		if err := s.spanEnd(ctx, "Activity: "+state.ElementId, state, msg.Subject(), traceParent); err != nil {
			var escape *AbandonOpError
			if errors.As(err, &escape) {
				log.Error("saving Activity.Complete operation abandoned", "error", err,
					slog.String(keys.ExecutionID, state.ExecutionId),
					slog.String(keys.TrackingID, common.TrackingID(state.Id).ID()),
					slog.String(keys.ParentTrackingID, common.TrackingID(state.Id).ParentID()),
					slog.String(keys.ElementType, state.ElementType),
				)
				return true, err
			}
			return true, nil
		}
	case strings.Contains(msg.Subject(), messages.StateJobCompleteServiceTask),
		strings.Contains(msg.Subject(), messages.StateJobAbortServiceTask),
		strings.Contains(msg.Subject(), messages.StateJobCompleteUserTask),
		strings.Contains(msg.Subject(), messages.StateJobCompleteManualTask),
		strings.Contains(msg.Subject(), messages.StateJobCompleteSendMessage):

		if err := s.spanEnd(ctx, "Job: "+state.ElementType, state, msg.Subject(), traceParent); err != nil {
			var escape *AbandonOpError
			if errors.As(err, &escape) {
				log.Error("span end", "error", err,
					slog.String(keys.ExecutionID, state.ExecutionId),
					slog.String(keys.TrackingID, common.TrackingID(state.Id).ID()),
					slog.String(keys.ParentTrackingID, common.TrackingID(state.Id).ParentID()),
					slog.String(keys.ElementType, state.ElementType),
					slog.String("msg.Subject", msg.Subject()),
				)
				return true, err
			}
			return true, nil
		}
	case strings.Contains(msg.Subject(), messages.StateExecutionComplete),
		strings.Contains(msg.Subject(), messages.StateProcessTerminated):

		endAction := actionFrom(msg.Subject(), endActions)
		s.changeActionUpDownCounter(ctx, -1, startActionFor(endAction))
	case strings.Contains(msg.Subject(), messages.StateJobCompleteSendMessage):
	case strings.Contains(msg.Subject(), messages.StateLog):

	// case strings.HasSuffix(msg.Subject(), ".State.Execution.Complete"):
	// case strings.HasSuffix(msg.Subject(), ".State.Execution.Terminated"):
	default:

	}
	return true, nil
}

func (s *Server) incrementActionCounter(ctx context.Context, action string) {
	s.wfStateCounter.Add(
		ctx,
		1,
		// labels/tags
		metric.WithAttributes(attribute.String("wf_action", action)),
	)
}

func (s *Server) changeActionUpDownCounter(ctx context.Context, incr int64, action string) {
	s.wfStateUpDownCounter.Add(
		ctx,
		incr,
		// labels/tags
		metric.WithAttributes(attribute.String("wf_action", action)),
	)
}

func (s *Server) decodeState(ctx context.Context, data []byte) (*model.WorkflowState, bool, error) {
	log := logx.FromContext(ctx)
	state := &model.WorkflowState{}
	err := proto.Unmarshal(data, state)
	if err != nil {
		log.Error("unmarshal span", "error", err)
		return &model.WorkflowState{}, true, abandon(err)
	}

	tid := common.KSuidTo64bit(common.TrackingID(state.Id).ID())

	if bytes.Equal(tid[:], empty8[:]) {
		return &model.WorkflowState{}, true, nil
	}
	return state, false, nil
}

func actionFrom(subject string, startOrEndActions []string) string {
	for _, action := range startOrEndActions {
		if strings.Contains(subject, action) {
			return action
		}
	}
	return "UNKNOWN_ACTION"
}

func (s *Server) spanStart(ctx context.Context, state *model.WorkflowState, subject string, traceparent string) error {
	action := actionFrom(subject, startActions)
	s.incrementActionCounter(ctx, action)
	s.changeActionUpDownCounter(ctx, 1, action)

	err := common.SaveObj(ctx, s.spanKV, common.TrackingID(state.Id).ID(), state)
	if err != nil {
		return fmt.Errorf("span-start failed fo save object: %w", err)
	}
	return nil
}

func startActionFor(endAction string) string {
	startAction, ok := endStartActionMapping[endAction]
	if ok {
		return startAction
	}
	return "UNKNOWN_START_ACTION"
}

func (s *Server) spanEnd(ctx context.Context, name string, state *model.WorkflowState, subject string, traceparent string) error {
	endAction := actionFrom(subject, endActions)
	s.changeActionUpDownCounter(ctx, -1, startActionFor(endAction))

	log := logx.FromContext(ctx)
	oldState := model.WorkflowState{}
	if err := common.LoadObj(ctx, s.spanKV, common.TrackingID(state.Id).ID(), &oldState); err != nil {
		log.Error("load span state:", "error", err, slog.String(keys.TrackingID, common.TrackingID(state.Id).ID()))
		return abandon(err)
	}
	state.ExecutionId = oldState.ExecutionId
	state.Id = oldState.Id
	state.WorkflowId = oldState.WorkflowId
	state.ElementId = oldState.ElementId
	state.ElementName = oldState.ElementName
	state.Execute = oldState.Execute
	state.Condition = oldState.Condition
	state.ElementType = oldState.ElementType
	state.State = oldState.State
	if err := s.saveSpan(ctx, name, &oldState, state, traceparent); err != nil {
		log.Error("record span:", "error", err, slog.String(keys.TrackingID, common.TrackingID(state.Id).ID()))
		return fmt.Errorf("save span failed: %w", err)
	}
	return nil
}

func (s *Server) saveSpan(ctx context.Context, name string, oldState *model.WorkflowState, newState *model.WorkflowState, traceparent string) error {
	var msgTid, msgSpid string
	if traceparent != "" {
		msgTid, msgSpid = telemetry.GetTraceparentTraceAndSpan(traceparent)
	}
	log := logx.FromContext(ctx)
	var traceID [16]byte
	if msgTid != "" {
		var err error
		traceID, err = trace.TraceIDFromHex(msgTid)
		if err != nil {
			return abandon(err)
		}
	} else {
		traceID = common.KSuidTo128bit(oldState.ExecutionId)
	}
	spanID := common.KSuidTo64bit(common.TrackingID(oldState.Id).ID())
	var parentID [8]byte
	if msgSpid != "" && name == "Execution Start" {
		var err error
		parentID, err = trace.SpanIDFromHex(msgSpid)
		if err != nil {
			return abandon(err)
		}
	} else {
		parentID = common.KSuidTo64bit(common.TrackingID(oldState.Id).ParentID())
	}
	parentSpan := trace.SpanContext{}
	if len(common.TrackingID(oldState.Id).ParentID()) > 0 {
		parentSpan = trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: traceID,
			SpanID:  parentID,
		})
	}
	pid := common.TrackingID(oldState.Id).ParentID()
	id := common.TrackingID(oldState.Id).ID()
	st := oldState.State.String()
	at := map[string]*string{
		keys.ElementID:   &oldState.ElementId,
		keys.ElementName: &oldState.ElementName,
		keys.ElementType: &oldState.ElementType,
		keys.WorkflowID:  &oldState.WorkflowId,
		keys.ExecutionID: &oldState.ExecutionId,
		keys.Condition:   oldState.Condition,
		keys.Execute:     oldState.Execute,
		keys.State:       &st,
		"trackingId":     &id,
		"parentTrId":     &pid,
	}

	kv := model2.NewServerVars()
	if err := kv.Decode(ctx, newState.Vars); err != nil {
		return abandon(err)
	}

	for k, v := range kv.Vals {
		val := fmt.Sprintf("%+v", v)
		at["var."+k] = &val
	}

	attrs := buildAttrs(at)
	if s.Exporter != nil {
		err := s.Exporter.ExportSpans(
			ctx,
			[]sdktrace.ReadOnlySpan{
				&sharSpan{
					ReadOnlySpan: nil,
					SpanName:     name,
					SpanCtx: trace.NewSpanContext(trace.SpanContextConfig{
						TraceID:    traceID,
						SpanID:     spanID,
						TraceFlags: 0,
						TraceState: trace.TraceState{},
						Remote:     false,
					}),
					SpanParent: parentSpan,
					Kind:       1,
					Start:      time.Unix(0, oldState.UnixTimeNano),
					End:        time.Unix(0, newState.UnixTimeNano),
					Attrs:      attrs,
					SpanLinks:  []sdktrace.Link{},
					SpanEvents: []sdktrace.Event{},
					SpanStatus: sdktrace.Status{
						Code: codes.Ok,
					},
					InstrumentationLib: instrumentation.Scope{
						Name:    "shar-telemetry",
						Version: "1.0",
					},
					SpanResource: global_telemetry.Get(ctx).Resource,
					ChildCount:   0,
				},
			},
		)
		if err != nil {
			return fmt.Errorf("export spans failed: %w", err)
		}
	}
	err := s.spanKV.Delete(ctx, common.TrackingID(oldState.Id).ID())
	if err != nil {
		id := common.TrackingID(oldState.Id).ID()
		log.Warn("delete the cached span", "error", err, slog.String(keys.TrackingID, id))
	}
	return nil
}

func buildAttrs(m map[string]*string) []attribute.KeyValue {
	ret := make([]attribute.KeyValue, 0, len(m))
	for k, v := range m {
		if v != nil && *v != "" {
			ret = append(ret, attribute.String(k, *v))
		}
	}
	return ret
}
