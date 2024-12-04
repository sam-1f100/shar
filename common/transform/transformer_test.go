package transform

import (
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/common/transform/test"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"testing"
)

// TODO validation tests between model mapping and protofiles
// TODO can we look at the mapping definitions
//	iterate over them
//	consult the global proto registry for the types
//	create nested and fully populated models for the from and to models
//	try and transform based on the sample data
//	this will validate both field existence and type mapping compliance!!!
//
// TODO need to support registration of arbitrary proto model files so that the
// mapping itself can be tested.
// TODO explore/test proto file registration options

//func TestWip(t *testing.T) {
//	//fieldMappingRegistry := map[string]map[string]string{
//	//	"WorkflowState-FooModel": {
//	//		"WorkflowState.executionId":    "FooModel.Child.GrandChild.stringGrandChildB",
//	//		"WorkflowState.executeVersion": "FooModel.Child.GrandChild.stringGrandChild",
//	//		"WorkflowState.workflowName":   "FooModel.Child.int32Field",
//	//		"WorkflowState.processId":      "FooModel.stringFieldFoo",
//	//	},
//	//}
//
//	/*
//		can we pre validate that the mapping is valid? We should have the proto models
//		registered prior to runtime so I think the data should be available
//		validation egs
//			- there is only one top lvl target in both the source and target
//			- the fields in the mapping are correct and exist?
//			- runtime validation would amount to whether or not the mapping exists
//
//		1) figure out the required target objs from the to mapping?
//			-- find longest path and determine the child hierarchy
//			-- can we just dynamically get and set and create the target as we come across them??
//		2) create a mapping structure that allows easy dynamic creation using the proto field descriptors
//		3) create the target from the source
//	*/
//
//	registerDescriptors(t)
//
//	messageType, err := protoregistry.GlobalTypes.FindMessageByName("WorkflowState")
//	require.NoError(t, err)
//
//	slog.Info("$$$", "messageTypeOf", reflect.TypeOf(messageType))
//	slog.Info("$$$", "messageType.New()", reflect.TypeOf(messageType.New()))
//
//	/////////////
//	slog.Info("$$$", "messageType.New().Interface()", reflect.TypeOf(messageType.New().Interface()))
//	///////////^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^//
//
//	slog.Info("$$$", "messageType.Zero()", reflect.TypeOf(messageType.Zero()))
//	slog.Info("$$$", "messageType.Descriptor().Options().ProtoReflect().New()", reflect.TypeOf(messageType.Descriptor().Options().ProtoReflect().New()))
//	slog.Info("$$$", "&model.WorkflowState{}", reflect.TypeOf(&model.WorkflowState{}))
//
//	workflowIdFd := messageType.Descriptor().Fields().ByName("workflowId")   //string
//	cancellationStateFd := messageType.Descriptor().Fields().ByName("state") // enum CacncellationState
//	timerFd := messageType.Descriptor().Fields().ByName("timer")             // messgage WorkflowTimer
//
//	fds := []protoreflect.FieldDescriptor{workflowIdFd, cancellationStateFd, timerFd}
//
//	state := &model.WorkflowState{
//		WorkflowId: "workflowIdStr",
//		State:      model.CancellationState_completed,
//		Timer: &model.WorkflowTimer{
//			LastFired: 0,
//		},
//	}
//
//	slog.Info("$$$", "stateName", state.ProtoReflect().Type().Descriptor().Name(), "stateFullName", state.ProtoReflect().Type().Descriptor().FullName())
//	for _, fd := range fds {
//		fieldValue := state.ProtoReflect().Get(fd)
//
//		slog.Info("$$$", "fd.Kind()", fd.Kind(), "fieldValue", fieldValue)
//		if fd.Kind() == protoreflect.MessageKind {
//			//traverse path, pass
//		}
//	}
//	//messageDescriptor := fdr.Messages().ByName("FatalError")
//	//messageDescriptor.
//	//for i := 0; i < fdr.Messages().Len(); i++ {
//	//	m := fdr.Messages().Get(i)
//	//	slog.Info("###" + string(m.Name()))
//	//}
//}

func TestTransform(t *testing.T) {
	fieldMappings := map[string]map[string]string{
		"WorkflowState-Compensation": {
			"unixTimeNano": "totalSteps",
			"elementName":  "forTrackingId",
		},
	}

	cases := map[string]struct {
		createFromFn   func() proto.Message
		runTransformFn func(f proto.Message) (proto.Message, error)
		assertFn       func(fr proto.Message, to proto.Message, err error)
	}{
		"transform WorkflowState to Compensation": {
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(int64(12345), "fooElementName", "")
			},
			runTransformFn: func(f proto.Message) (proto.Message, error) {
				return transform(f, "Compensation", fieldMappings)
			},
			assertFn: func(f proto.Message, to proto.Message, err error) {
				assert.NoError(t, err)
				wfStateUnixTimeNano := test.GetVal(f, "unixTimeNano").Int()
				wfStateElementName := test.GetVal(f, "elementName").String()
				compensationTotalSteps := test.GetVal(to, "totalSteps").Int()
				compensationForTrackingId := test.GetVal(to, "forTrackingId").String()
				assert.Equal(t, wfStateUnixTimeNano, compensationTotalSteps)
				assert.Equal(t, wfStateElementName, compensationForTrackingId)
			},
		},
		"returns error when there is no valid mapping": {
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(int64(12345), "fooElementName", "")
			},
			runTransformFn: func(f proto.Message) (proto.Message, error) {
				return transform(f, "WorkflowTimer", fieldMappings)
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "no mapping found for 'WorkflowState-WorkflowTimer'")
			},
		},
		"errors when the wrong type is mapped": {
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(int64(12345), "fooElementName", "WorkflowId")
			},
			runTransformFn: func(f proto.Message) (proto.Message, error) {
				fMappings := map[string]map[string]string{
					"WorkflowState-Compensation": {
						"workflowId": "totalSteps",
					},
				}
				return transform(f, "Compensation", fMappings)
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "cannot convert string to int")
			},
		},
		"errors when the wrong type of a zero valued field is mapped": {
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(int64(12345), "fooElementName", "WorkflowId")
			},
			runTransformFn: func(f proto.Message) (proto.Message, error) {
				fMappings := map[string]map[string]string{
					"WorkflowState-Compensation": {
						"executionId": "totalSteps",
					},
				}
				return transform(f, "Compensation", fMappings)
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "cannot convert string to int")
			},
		},
		"errors when non existing field is mapped": {
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(int64(12345), "fooElementName", "WorkflowId")
			},
			runTransformFn: func(f proto.Message) (proto.Message, error) {
				fMappings := map[string]map[string]string{
					"WorkflowState-Compensation": {
						"whatFieldIsThis": "totalSteps",
					},
				}
				return transform(f, "Compensation", fMappings)
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "WorkflowState does not contain the field 'whatFieldIsThis'")
			},
		},
	}

	//TODO can I perform some kind of pre flight validation of the mappings?
	//but to do so we'd need to somehow use a dynamic type parameter and i am not sure
	//this is possible...
	//need to research this...or perhaps see if some kind of type inference is possible with
	//a generic function and reflection created parameter and return value???

	for caseName, params := range cases {
		t.Run(caseName, func(t *testing.T) {
			f := params.createFromFn()
			to, err := params.runTransformFn(f)
			params.assertFn(f, to, err)
		})
	}

}

func TestGetField(t *testing.T) {
	var lastFiredValue int64
	lastFiredValue = 0
	workflowId := "workflowIdStr"
	cancellationState := int32(1)

	state := test.NewWorkflowStateWithTimerLastFired(workflowId, cancellationState, lastFiredValue) //1 is cancellation state completed

	cases := map[string]struct {
		fieldPath []string
		assertFn  func(fieldVal protoreflect.Value, err error)
	}{
		"returns singleLevelField": {
			fieldPath: []string{"workflowId"},
			assertFn: func(v protoreflect.Value, err error) {
				assert.Equal(t, protoreflect.ValueOf(workflowId), v)
				assert.NoError(t, err)
			},
		},
		"returns nestedField": {
			fieldPath: []string{"timer", "lastFired"},
			assertFn: func(v protoreflect.Value, err error) {
				assert.Equal(t, protoreflect.ValueOf(lastFiredValue), v)
				assert.NoError(t, err)
			},
		},
		"errors on nonExistingField": {
			fieldPath: []string{"nonExistingField"},
			assertFn: func(v protoreflect.Value, err error) {
				assert.True(t, v.Equal(protoreflect.ValueOf(nil)))
				assert.ErrorContains(t, err, "WorkflowState does not contain the field 'nonExistingField'")
			},
		},
		"returns zero value of emptyNestedField": {
			fieldPath: []string{"error", "id"},
			assertFn: func(fieldVal protoreflect.Value, err error) {
				assert.Equal(t, protoreflect.ValueOf(""), fieldVal)
				assert.NoError(t, err)
			},
		},
		"returns enum field": {
			fieldPath: []string{"state"},
			assertFn: func(fieldVal protoreflect.Value, err error) {
				assert.Equal(t, protoreflect.ValueOf(cancellationState).Int(), int64(fieldVal.Enum()))
				assert.NoError(t, err)
			},
		},
		//TODO handle collection types like map, list???
	}

	for testCase, testParams := range cases {
		t.Run(testCase, func(t *testing.T) {
			fieldValue, err := getField(state, testParams.fieldPath)
			testParams.assertFn(fieldValue, err)
		})
	}

}

func TestSetField(t *testing.T) {
	cancellationState := int32(1)
	state := test.NewEmptyWorkflowState()
	cases := map[string]struct {
		fieldPath  []string
		fieldValue any
		assertFn   func(expected any, setWfState proto.Message, err error)
	}{
		"sets single level field": {
			fieldPath:  []string{"elementName"},
			fieldValue: "foo",
			assertFn: func(expected any, s proto.Message, err error) {
				assert.Equal(t, expected, test.GetVal(s, "elementName").String())
				assert.NoError(t, err)
			},
		},
		"sets nested field with nil parent": {
			fieldPath:  []string{"timer", "lastFired"},
			fieldValue: int64(123),
			assertFn: func(expected any, s proto.Message, err error) {
				timer := test.GetVal(s, "timer").Message()
				lastFired := test.GetVal(timer.Interface(), "lastFired").Int()

				assert.Equal(t, expected, lastFired)
				assert.NoError(t, err)
			},
		},
		"sets nested field with valid parent": {
			fieldPath:  []string{"timer", "count"},
			fieldValue: int64(321),
			assertFn: func(expected any, s proto.Message, err error) {
				assert.Equal(t, expected, state.Timer.Count)
				assert.NoError(t, err)
			},
		},
		"sets enum field": {
			fieldPath:  []string{"state"},
			fieldValue: protoreflect.EnumNumber(cancellationState),
			assertFn: func(expected any, s proto.Message, err error) {
				stateEnumNumber := test.GetVal(s, "state").Enum()
				assert.Equal(t, expected, stateEnumNumber)
				assert.NoError(t, err)
			},
		},
		"errors when setting field with wrong type": {
			fieldPath:  []string{"timer", "count"},
			fieldValue: "321",
			assertFn: func(_ any, _ proto.Message, err error) {
				assert.ErrorContains(t, err, "type mismatch: cannot convert string to int")
			},
		},
		//TODO handle collection types like map, list???
	}

	for caseName, params := range cases {
		t.Run(caseName, func(t *testing.T) {
			err := setField(state, params.fieldPath, protoreflect.ValueOf(params.fieldValue))

			params.assertFn(params.fieldValue, state, err)
		})
	}

}

//func registerDescriptors(t *testing.T) {
//	protofile, err := os.ReadFile("../../model/models.pb")
//	require.NoError(t, err)
//
//	fdSet := &descriptorpb.FileDescriptorSet{}
//	err = proto.Unmarshal(protofile, fdSet)
//	require.NoError(t, err)
//
//	//protoregistry.GlobalFiles.RangeFiles(func(descriptor protoreflect.FileDescriptor) bool {
//	//	slog.Info("$$$RANGEFILES", "descriptor", fmt.Sprintf("%+v", descriptor))
//	//	return true
//	//})
//
//	//modelsProto := fdSet.GetFile()[0]
//	for _, fileDescriptorProto := range fdSet.GetFile() {
//		slog.Info("%%%", "fileDescriptorProto", fmt.Sprintf("%+v", fileDescriptorProto))
//		//fileDescriptorProto.Name//used as the path in the protogregistry.GlobalFiles
//
//		_, err := protoregistry.GlobalFiles.FindFileByPath(*fileDescriptorProto.Name)
//		//_, err := protoregistry.GlobalFiles.FindFileByPath("shar-workflow/models.proto")
//		//if errors.Is(err, protoregistry.NotFound) {
//		fdr, err := protodesc.NewFile(fileDescriptorProto, protoregistry.GlobalFiles)
//		require.NoError(t, err)
//
//		err = protoregistry.GlobalFiles.RegisterFile(fdr)
//		require.NoError(t, err)
//
//		for _, messageDescriptorProto := range fileDescriptorProto.MessageType {
//			messageDescriptor := fdr.Messages().ByName(protoreflect.Name(*messageDescriptorProto.Name))
//			messageDescriptorType := dynamicpb.NewMessageType(messageDescriptor)
//
//			err := protoregistry.GlobalTypes.RegisterMessage(messageDescriptorType)
//			require.NoError(t, err)
//		}
//		//} else if err != nil {
//		//	panic(err)
//		//}
//
//		//protoregistry.GlobalTypes.RangeMessages(func(msgType protoreflect.MessageType) bool {
//		//	slog.Info("$$$msgType " + string(msgType.Descriptor().FullName()))
//		//	return true
//		//})
//
//	}
//}
