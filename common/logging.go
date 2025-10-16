package common

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"runtime"

	"github.com/nats-io/nats.go"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/messages"
	"google.golang.org/protobuf/proto"
)

// Log is the generic metod to output to SHAR telemetry.
func Log(ctx context.Context, js nats.JetStream, trackingID string, source model.LogSource, severity messages.WorkflowLogLevel, code int32, message string, attrs map[string]string) error {
	namespace := ctx.Value(ctxkey.SharNamespace)
	if namespace == nil {
		return fmt.Errorf("log write:%w", errors.New("attempt to log without context"))
	}
	tl := &model.TelemetryLogEntry{
		TrackingID: trackingID,
		Source:     source,
		Message:    message,
		Code:       code,
		Attributes: attrs,
	}
	b, err := proto.Marshal(tl)
	if err != nil {
		return fmt.Errorf("marshal for shar logging: %w", err)
	}
	sub := subj.NS(messages.WorkflowLog, subj.GetNS(ctx)) + string(severity)
	if _, err := js.Publish(sub, b, nats.MsgId(ksuid.New().String()), nats.Context(ctx)); err != nil {
		return fmt.Errorf("log publish failed: %w", err)
	}
	return nil
}

// GetCallerInfo returns caller function info.  1 for current function, 2 for caller.
func GetCallerInfo(skip int) (info string) {

	pc, file, lineNo, ok := runtime.Caller(skip)
	if !ok {

		info = "runtime.Caller() failed"
		return
	}
	funcName := runtime.FuncForPC(pc).Name()
	fileName := path.Base(file) // The Base function returns the last element of the path
	return fmt.Sprintf("FuncName:%s, file:%s, line:%d ", funcName, fileName, lineNo)
}

// ContextLoggerWithWfState will populate a context with relevant fields from a WorkflowState model
func ContextLoggerWithWfState(ctx context.Context, state *model.WorkflowState) (context.Context, *slog.Logger) {
	logger := logx.FromContext(ctx).
		With(wfStatePrefix(keys.ExecutionID), state.ExecutionId).
		With(wfStatePrefix(keys.TrackingID), TrackingID(state.Id).ID()).
		With(wfStatePrefix(keys.ParentTrackingID), TrackingID(state.Id).ParentID())
	return logx.NewContext(ctx, logger), logger
}

func wfStatePrefix(keyName string) string {
	return fmt.Sprintf("%s%s", logx.WfStateLoggingKeyPrefix, keyName)
}
