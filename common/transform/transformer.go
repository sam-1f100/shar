package transform

import (
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"strings"
)

func transform2(f proto.Message, to string) proto.Message {
	f.ProtoReflect().New().Interface()

	toMessageType, _ := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(to))
	toMessage := toMessageType.New().Interface()

	toMessage.ProtoReflect().Descriptor().Name()

	return nil
}

func transform[From, To proto.Message](f From, modelMappings map[string]map[string]string) (To, error) {
	var fr From
	var to To

	to = to.ProtoReflect().New().Interface().(To)

	mappingName := fmt.Sprintf("%s-%s", fr.ProtoReflect().Descriptor().Name(), to.ProtoReflect().Descriptor().Name())
	fieldMappings, ok := modelMappings[mappingName]
	if !ok {
		var n To
		return n, fmt.Errorf("transform: %w", errors.New(fmt.Sprintf("no mapping found for '%s'", mappingName)))
	}

	for fromFieldMapping, toFieldMapping := range fieldMappings {
		fromFieldPath := strings.Split(fromFieldMapping, ".")
		toFieldPath := strings.Split(toFieldMapping, ".")

		fieldVal, err := getField(f, fromFieldPath)
		if err != nil {
			var n To
			return n, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err)
		}
		err = setField(to, toFieldPath, fieldVal)
		if err != nil {
			var n To
			return n, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err)
		}
	}

	return to, nil
}

type ActionResult struct {
	val protoreflect.Value
	err error
}

type Action interface {
	apply(message protoreflect.Message, fieldDescriptor protoreflect.FieldDescriptor) ActionResult
	isSet() bool
}

type Get struct{}

func (g Get) apply(message protoreflect.Message, fieldDescriptor protoreflect.FieldDescriptor) ActionResult {
	fieldValue := message.Get(fieldDescriptor)
	return ActionResult{val: fieldValue, err: nil}
}
func (g Get) isSet() bool { return false }

type Set struct{ val protoreflect.Value }

func (s Set) apply(message protoreflect.Message, fieldDescriptor protoreflect.FieldDescriptor) (ar ActionResult) {
	defer func() {
		if r := recover(); r != nil {
			ar = ActionResult{err: errors.New(r.(string))}
		}
	}()
	message.Set(fieldDescriptor, s.val)

	return ActionResult{}
}

func (s Set) isSet() bool { return true }

func traverse(protoMessage proto.Message, fieldPath []string, getOrSet Action) ActionResult {
	fieldName := fieldPath[0]
	message := protoMessage.ProtoReflect()

	messageDescriptor := message.Descriptor()
	fieldDescriptor := messageDescriptor.Fields().ByName(protoreflect.Name(fieldName))

	if fieldDescriptor == nil {
		return ActionResult{
			err: fmt.Errorf("get fielddescriptor:%w",
				errors.New(fmt.Sprintf("%s does not contain the field '%s'", messageDescriptor.Name(), fieldName))),
		}
	}

	if len(fieldPath) == 1 { //we've reached the field we want
		return getOrSet.apply(message, fieldDescriptor)
	} else { // we are at a child container field and need to descend into it
		fieldValue := message.Get(fieldDescriptor)

		//TODO do we want to handle collection types (List or Map) within a path
		//I think this will currently blow up if we are traversing a List/Map
		fieldMessageVal := fieldValue.Message()
		var messageVal protoreflect.ProtoMessage
		if getOrSet.isSet() && !fieldMessageVal.IsValid() { //trying to set a nil child message
			newEmptyMsg := fieldMessageVal.New()
			Set{val: protoreflect.ValueOfMessage(newEmptyMsg)}.apply(message, fieldDescriptor)
			messageVal = newEmptyMsg.Interface()
		} else {
			messageVal = fieldMessageVal.Interface()
		}

		return traverse(messageVal, fieldPath[1:], getOrSet)
	}
}

func getField(protoMessage proto.Message, fieldPath []string) (protoreflect.Value, error) {
	result := traverse(protoMessage, fieldPath, Get{})
	if result.err != nil {
		return result.val, fmt.Errorf("get field: %w", result.err)
	}

	return result.val, nil
}

func setField(protoMessage proto.Message, fieldPath []string, value protoreflect.Value) error {
	result := traverse(protoMessage, fieldPath, Set{val: value})
	if result.err != nil {
		return fmt.Errorf("get field: %w", result.err)
	}
	return nil
}
