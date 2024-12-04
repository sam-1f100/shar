package test

import (
	"fmt"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func GetVal(model proto.Message, fieldName string) protoreflect.Value {
	fd := model.ProtoReflect().Descriptor().Fields().ByName(protoreflect.Name(fieldName))
	if fd == nil {
		panic(fmt.Sprintf("no field called '%s'", fieldName))
	}
	return model.ProtoReflect().Get(fd)
}

func NewWorkflowState(fieldVals map[string]any) proto.Message {
	workflowStateMessageType, err := protoregistry.GlobalTypes.FindMessageByName("WorkflowState")
	if err != nil {
		panic(err)
	}
	message := workflowStateMessageType.New()
	populateMessage(message, fieldVals)
	return message.Interface()
}

func NewWorkflowStateWithTimerLastFired(workflowId string, cancellationState int32, lastFiredValue int64) proto.Message {
	workflowTimerMessageType, err := protoregistry.GlobalTypes.FindMessageByName("WorkflowTimer")
	if err != nil {
		panic(err)
	}
	workflowTimer := workflowTimerMessageType.New()
	populateMessage(workflowTimer, map[string]any{"lastFired": lastFiredValue})

	wfState := NewWorkflowState(map[string]any{
		"workflowId": workflowId,
		"state":      protoreflect.EnumNumber(cancellationState),
	})
	populateMessage(wfState.ProtoReflect(), map[string]any{"timer": workflowTimer})

	return wfState
}

func populateMessage(message protoreflect.Message, fieldVals map[string]any) {
	for fieldName, fieldVal := range fieldVals {
		fieldDescriptor := message.Descriptor().Fields().ByName(protoreflect.Name(fieldName))
		if fieldDescriptor == nil {
			panic(fmt.Sprintf("no field with name '%s' found in the message '%s'", fieldName, message.Descriptor().Name()))
		}
		message.Set(fieldDescriptor, protoreflect.ValueOf(fieldVal))
	}
}
