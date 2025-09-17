package global_telemetry

import (
	"context"
	"log/slog"
)

// MultiHandler implements slog.Handler and wraps a collection of slog.Handlers that are delegated to
type MultiHandler struct {
	handlers []slog.Handler
	enabled  map[slog.Level]bool
}

// Enabled always returns true as the actual decision as to whether a log record is emitted is delegated to the wrapped handlers in the Handle method
func (mh *MultiHandler) Enabled(_ context.Context, lvl slog.Level) bool {
	return mh.enabled[lvl]
}

// Handle will iterate over the slice of wrapped handlers and determine whether that handler is Enabled for the given record log level
func (mh *MultiHandler) Handle(ctx context.Context, r slog.Record) error {
	for _, h := range mh.handlers {
		if h.Enabled(ctx, r.Level) {
			_ = h.Handle(ctx, r)
			// slog.log() ignores any errors Handle throws so there seems little sense
			// in handling them. In fact, we probably want all handlers Handle()
			// method to be called even if there are failures for some of them...
		}
	}

	return nil
}

// WithAttrs adds the supplied attrs slice to the delegated handler attrs and returns new instances of them
func (mh *MultiHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	handlersWithAttrs := make([]slog.Handler, 0, len(mh.handlers))
	for _, h := range mh.handlers {
		handlersWithAttrs = append(handlersWithAttrs, h.WithAttrs(attrs))
	}

	return &MultiHandler{
		enabled:  mh.enabled,
		handlers: handlersWithAttrs,
	}
}

// WithGroup adds the supplied group name to the delegated handler name and returns new instances of them
func (mh *MultiHandler) WithGroup(name string) slog.Handler {
	hWithGroup := make([]slog.Handler, 0, len(mh.handlers))
	for _, h := range mh.handlers {
		hWithGroup = append(hWithGroup, h.WithGroup(name))
	}

	return &MultiHandler{
		enabled:  mh.enabled,
		handlers: hWithGroup,
	}
}

var levels = []slog.Level{-8, slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError, 12}

// NewMultiHandler creates a new instance of a multi handler
func NewMultiHandler(handlers []slog.Handler) *MultiHandler {
	h := &MultiHandler{
		handlers: handlers,
		enabled:  make(map[slog.Level]bool, len(levels)),
	}
	ctx := context.Background()
	for _, l := range levels {
		enabled := true
		for _, i := range handlers {
			if !i.Enabled(ctx, l) {
				enabled = false
				break
			}
		}
		h.enabled[l] = enabled
	}
	return h
}
