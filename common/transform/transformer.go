package transform

import (
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"log/slog"
	"strings"
)

type Transformer struct {
	modelMappings map[string]map[string]string
}

func NewTransformer(modelMappings map[string]map[string]string, fileDescriptorProtos ...[]byte) (Transformer, error) {
	registerDescriptors(fileDescriptorProtos)
	//TODO validation, publish as a go module

	return Transformer{modelMappings: modelMappings}, nil
}

func (t Transformer) Transform(f proto.Message, toMessageName string) (proto.Message, error) {
	toMessageType, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(toMessageName))
	if err != nil {
		return nil, fmt.Errorf("transform for to message name '%s': %w", toMessageName, err)
	}
	toMessage := toMessageType.New().Interface()

	mappingName := fmt.Sprintf("%s-%s", f.ProtoReflect().New().Descriptor().Name(), toMessage.ProtoReflect().Descriptor().Name())
	fieldMappings, ok := t.modelMappings[mappingName]
	if !ok {
		return nil, fmt.Errorf("transform: %w", errors.New(fmt.Sprintf("no mapping found for '%s'", mappingName)))
	}

	for fromFieldMapping, toFieldMapping := range fieldMappings {
		fromFieldPath := strings.Split(fromFieldMapping, ".")
		toFieldPath := strings.Split(toFieldMapping, ".")

		fieldVal, err := t.getField(f, fromFieldPath)
		if err != nil {
			return nil, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err)
		}
		err = t.setField(toMessage, toFieldPath, fieldVal)
		if err != nil {
			return nil, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err)
		}
	}
	return toMessage, nil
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
			var e error
			switch r.(type) {
			case error:
				e = r.(error)
			case string:
				e = errors.New(r.(string))
			default:
				slog.Debug("attempting to set field", "recovered", r)
				e = errors.New("unknown cause of panic")
			}
			ar = ActionResult{err: e}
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

func (t Transformer) getField(protoMessage proto.Message, fieldPath []string) (protoreflect.Value, error) {
	result := traverse(protoMessage, fieldPath, Get{})
	if result.err != nil {
		return result.val, fmt.Errorf("get field: %w", result.err)
	}

	return result.val, nil
}

func (t Transformer) setField(protoMessage proto.Message, fieldPath []string, value protoreflect.Value) error {
	result := traverse(protoMessage, fieldPath, Set{val: value})
	if result.err != nil {
		return fmt.Errorf("get field: %w", result.err)
	}
	return nil
}

func registerDescriptors(fileDescriptorProtos [][]byte) {
	for _, fileDescriptorProto := range fileDescriptorProtos {

		fdSet := &descriptorpb.FileDescriptorSet{}
		err := proto.Unmarshal(fileDescriptorProto, fdSet)
		if err != nil {
			panic(err)
		}

		for _, fileDescriptorProto := range fdSet.GetFile() {
			//fileDescriptorProto.Name//used as the path in the protogregistry.GlobalFiles
			_, err := protoregistry.GlobalFiles.FindFileByPath(*fileDescriptorProto.Name)
			//_, err := protoregistry.GlobalFiles.FindFileByPath("shar-workflow/models.proto")
			if errors.Is(err, protoregistry.NotFound) {
				fdr, err := protodesc.NewFile(fileDescriptorProto, protoregistry.GlobalFiles)
				if err != nil {
					panic(err)
				}

				err = protoregistry.GlobalFiles.RegisterFile(fdr)
				if err != nil {
					panic(err)
				}

				for _, messageDescriptorProto := range fileDescriptorProto.MessageType {
					messageDescriptor := fdr.Messages().ByName(protoreflect.Name(*messageDescriptorProto.Name))
					messageDescriptorType := dynamicpb.NewMessageType(messageDescriptor)

					err := protoregistry.GlobalTypes.RegisterMessage(messageDescriptorType)
					if err != nil {
						panic(err)
					}
				}
			} else if err != nil {
				panic(err)
			}
		}

	}
}
