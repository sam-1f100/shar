package test

import (
	"fmt"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func GetVal(model proto.Message, fieldName string) protoreflect.Value {
	fd := model.ProtoReflect().Descriptor().Fields().ByName(protoreflect.Name(fieldName))
	if fd == nil {
		panic(fmt.Sprintf("no field called '%s'", fieldName))
	}
	return model.ProtoReflect().Get(fd)
}

func NewEmptyWorkflowState() *model.WorkflowState {
	return &model.WorkflowState{}
}
func NewWorkflowState(unixTimeNano int64, elementName string, workflowId string) *model.WorkflowState {
	return &model.WorkflowState{UnixTimeNano: unixTimeNano, ElementName: elementName, WorkflowId: workflowId}
}

func NewWorkflowStateWithTimerLastFired(workflowId string, cancellationState int32, lastFiredValue int64) *model.WorkflowState {
	return &model.WorkflowState{
		WorkflowId: workflowId,
		State:      model.CancellationState(cancellationState),
		Timer: &model.WorkflowTimer{
			LastFired: lastFiredValue,
		},
	}
}
