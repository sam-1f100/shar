package workflow

import (
	"context"
	errors2 "errors"
	"fmt"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/cache"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/services/natz"
)

// WorkflowOperations is a place to hang operations related to the Workflow model off of
type WorkflowOperations struct {
	sCache      cache.Backend[string, any]
	natsService *natz.NatsService
}

// NewWorkflowOperations constructs a new WorkflowOperations struct
func NewWorkflowOperations(natsService *natz.NatsService) (*WorkflowOperations, error) {
	ristrettoCache, err := cache.NewRistrettoCacheBackend[string, any]()
	if err != nil {
		return nil, fmt.Errorf("create ristretto cache: %w", err)
	}

	return &WorkflowOperations{
		natsService: natsService,
		sCache:      ristrettoCache,
	}, nil
}

// GetWorkflow - retrieves a workflow model given its ID
func (wfo *WorkflowOperations) GetWorkflow(ctx context.Context, workflowID string) (*model.Workflow, error) {
	getWorkflowFn := func() (*model.Workflow, error) {
		ns := subj.GetNS(ctx)
		nsKVs, err := wfo.natsService.KvsFor(ctx, ns)
		if err != nil {
			return nil, fmt.Errorf("get KVs for ns %s: %w", ns, err)
		}

		wf := &model.Workflow{}
		if err := common.LoadObj(ctx, nsKVs.Wf, workflowID, wf); errors2.Is(err, jetstream.ErrKeyNotFound) {
			return nil, fmt.Errorf("get workflow failed to load object: %w", errors.ErrWorkflowNotFound)

		} else if err != nil {
			return nil, fmt.Errorf("load workflow from KV: %w", err)
		}
		return wf, nil
	}

	workflow, err := cache.Cacheable[string, *model.Workflow](workflowID, getWorkflowFn, wfo.sCache)
	if err != nil {
		return nil, fmt.Errorf("error caching GetWorkflow: %w", err)
	}
	return workflow, nil
}
