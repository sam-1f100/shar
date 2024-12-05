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
	err := registerDescriptors(fileDescriptorProtos)
	if err != nil {
		return Transformer{}, fmt.Errorf("registering proto file descriptors: %w", err)
	}

	err = validate(modelMappings)
	if err != nil {
		return Transformer{}, fmt.Errorf("validate model mappings:%w", err)
	}
	//TODO publish as a go module

	return Transformer{modelMappings: modelMappings}, nil
}

func (t Transformer) Transform(f proto.Message, toMessageName string) (proto.Message, error) {
	toMessage, err := newMessage(toMessageName)
	if err != nil {
		return nil, fmt.Errorf("transform for to message name '%s': %w", toMessageName, err)
	}

	mappingName := fmt.Sprintf("%s-%s", f.ProtoReflect().New().Descriptor().Name(), toMessage.ProtoReflect().Descriptor().Name())
	fieldMappings, ok := t.modelMappings[mappingName]
	if !ok {
		slog.Info("$$$", "t.modelMappings", t.modelMappings)
		return nil, fmt.Errorf("transform: %w", errors.New(fmt.Sprintf("no mapping found for '%s'", mappingName)))
	}

	return tranzform(f, toMessage, mappingName, fieldMappings)
}

func tranzform(fromMessage proto.Message, toMessage proto.Message, mappingName string, fieldMappings map[string]string) (proto.Message, error) {
	var errs []error
	for fromFieldMapping, toFieldMapping := range fieldMappings {
		fromFieldPath := strings.Split(fromFieldMapping, ".")
		toFieldPath := strings.Split(toFieldMapping, ".")

		fieldVal, err := getField(fromMessage, fromFieldPath)
		if err != nil {
			errs = append(errs, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err))
		}
		err = setField(toMessage, toFieldPath, fieldVal)
		if err != nil {
			errs = append(errs, fmt.Errorf("transform '%s'-'%s': %w", fromFieldPath, toFieldPath, err))
		}
	}
	if len(errs) > 0 {
		var errMsgs []string
		for _, errMsg := range errs {
			errMsgs = append(errMsgs, errMsg.Error())
		}
		return nil, fmt.Errorf("transforming '%s': %w", mappingName, errors.New(strings.Join(errMsgs, "\n")))
	}
	return toMessage, nil
}

func newMessage(messageName string) (proto.Message, error) {
	messageType, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(messageName))
	if err != nil {
		return nil, fmt.Errorf("finding message with name '%s' from proto registry: %w", messageName, err)
	}
	message := messageType.New().Interface()
	return message, nil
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

func registerDescriptors(fileDescriptorProtos [][]byte) error {
	for _, fileDescriptorProto := range fileDescriptorProtos {

		fdSet := &descriptorpb.FileDescriptorSet{}
		err := proto.Unmarshal(fileDescriptorProto, fdSet)
		if err != nil {
			return fmt.Errorf("unmarshalling proto file descriptors: %w", err)
		}

		for _, fileDescriptorProto := range fdSet.GetFile() {
			//fileDescriptorProto.Name//used as the path in the protogregistry.GlobalFiles eg shar-workflow/models.proto
			_, err := protoregistry.GlobalFiles.FindFileByPath(*fileDescriptorProto.Name)
			if errors.Is(err, protoregistry.NotFound) {
				fdr, err := protodesc.NewFile(fileDescriptorProto, protoregistry.GlobalFiles)
				if err != nil {
					return fmt.Errorf("new file descriptor in global proto registry: %w", err)
				}

				err = protoregistry.GlobalFiles.RegisterFile(fdr)
				if err != nil {
					return fmt.Errorf("registering file in proto registry: %w", err)
				}

				for _, messageDescriptorProto := range fileDescriptorProto.MessageType {
					messageDescriptor := fdr.Messages().ByName(protoreflect.Name(*messageDescriptorProto.Name))
					messageDescriptorType := dynamicpb.NewMessageType(messageDescriptor)

					err := protoregistry.GlobalTypes.RegisterMessage(messageDescriptorType)
					if err != nil {
						return fmt.Errorf("register message type in proto registry: %w", err)
					}
				}
			} else if err != nil {
				return fmt.Errorf("finding proto descriptor file in proto registry: %w", err)
			}
		}

	}
	return nil
}

func validate(messageMappings map[string]map[string]string) error {
	var errs []error

	for fromMessageToMessage, fieldMappings := range messageMappings {
		fromTo := strings.Split(fromMessageToMessage, "-")
		from := fromTo[0]
		to := fromTo[1]

		fromMessage, err := newMessage(from)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		toMessage, err := newMessage(to)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		_, err = tranzform(fromMessage, toMessage, fromMessageToMessage, fieldMappings)

		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		var errMsgs []string
		for _, e := range errs {
			errMsgs = append(errMsgs, e.Error())
		}
		return fmt.Errorf("validation: %w", errors.New(strings.Join(errMsgs, "\n")))
	}

	return nil
}
