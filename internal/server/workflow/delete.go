package workflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"golang.org/x/exp/slices"
	"google.golang.org/protobuf/proto"
)

func (s *Engine) processDeleteWorkflowVersions(ctx context.Context) error {
	err := common.Process(ctx, s.natsService.Js, natsobject.WORKFLOW_STREAM, "processDeleteWfVersions", s.closing, subj.NS(messages.WorkflowSystemDeleteWorkflowVersions, "*"), "DeleteWfVersionsConsumer", s.concurrency, s.receiveMiddleware, func(ctx context.Context, log *slog.Logger, msg jetstream.Msg) (bool, error) {
		var command model.SystemDeleteWorkflowVersions
		if err := proto.Unmarshal(msg.Data(), &command); err != nil {
			return false, fmt.Errorf("unmarshal during delete workflow versions processor: %w", err)
		}
		ns := subj.GetNS(ctx)
		kvs, err := s.natsService.KvsFor(ctx, ns)
		if err != nil {
			return false, fmt.Errorf("get kvs for delete workflow versions processor: %w", err)
		}
		if _, err := kvs.WfVersion.Get(ctx, command.Name); err == nil {
			var ver = &model.WorkflowVersions{}
			if err := common.UpdateObj(ctx, kvs.WfVersion, command.Name, ver, func(v *model.WorkflowVersions) (*model.WorkflowVersions, error) {
				newVers := make([]*model.WorkflowVersion, 0, len(ver.Version))
				for _, i := range ver.Version {
					if slices.Contains(command.Versions, i.Id) {
						newVers = append(newVers, i)
					}
				}
				ver.Version = newVers
				return ver, nil
			}); err != nil {
				if !errors.Is(err, jetstream.ErrKeyNotFound) {
					return false, fmt.Errorf("update workflow versions: %w", err)
				}
			}
		} else if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, fmt.Errorf("get workflow versions: %w", err)
		}
		for _, i := range command.Versions {
			err := kvs.Wf.Delete(ctx, i)
			switch {
			case err == nil:
				break
			case !errors.Is(err, jetstream.ErrKeyNotFound):
				return false, fmt.Errorf("delete workflow: %w", err)
			}
		}
		return true, nil
	}, s.operations.SignalFatalErrorTeardown)
	if err != nil {
		return fmt.Errorf("start process terminate processor: %w", err)
	}
	return nil

}
