package store

import (
	"context"

	"gitlab.com/shar-workflow/shar/model"
)

// WorkflowHistoryOperations defines the operations on the history store
type WorkflowHistoryOperations interface {
	IsComplete(ctx context.Context, ns string, processInstanceId string, id string) (bool, error)
	Delete(ctx context.Context, ns string, processInstanceId string) error
	Record(ctx context.Context, ns string, state *model.WorkflowState, action model.ProcessHistoryType) error
	GetProcessInstanceActiveStates(ctx context.Context, ns string, processInstanceID string) error
	GetItemsForElement(ctx context.Context, ns string, processInstanceId string, elementId string) ([]*model.ProcessHistoryEntry, error)
	GetItem(ctx context.Context, ns string, processInstanceID string, trackingID string, historyType model.ProcessHistoryType) (*model.ProcessHistoryEntry, error)
	Get(ctx context.Context, ns string, processInstanceId string, wch chan<- *model.ProcessHistoryEntry, errs chan<- error)
	GetCompensable(ctx context.Context, ns string, processInstanceId string, wch chan<- *model.ProcessHistoryEntry, errs chan<- error)
	GetActiveStates(ctx context.Context, ns string, processInstanceId string, wch chan<- *model.ProcessHistoryEntry, errs chan<- error)
}
