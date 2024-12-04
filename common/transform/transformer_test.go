package transform

import (
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/common/transform/test"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"os"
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

func TestTransform(t *testing.T) {
	fieldMappings := map[string]map[string]string{
		"WorkflowState-Compensation": {
			"unixTimeNano": "totalSteps",
			"elementName":  "forTrackingId",
		},
	}

	cases := map[string]struct {
		fieldMappings        map[string]map[string]string
		fileDescriptorProtos []string

		createFromFn   func() proto.Message
		runTransformFn func(tfmer Transformer, f proto.Message) (proto.Message, error)

		assertFn func(fr proto.Message, to proto.Message, err error)
	}{
		"transform WorkflowState to Compensation": {
			fieldMappings: fieldMappings,
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(map[string]any{
					"unixTimeNano": int64(12345), "elementName": "fooElementName"})
			},
			runTransformFn: func(tfmer Transformer, f proto.Message) (proto.Message, error) {
				return tfmer.Transform(f, "Compensation")
			},
			assertFn: func(f proto.Message, to proto.Message, err error) {
				assert.NoError(t, err)
				assert.Equal(t, test.GetVal(f, "unixTimeNano").Int(), test.GetVal(to, "totalSteps").Int())
				assert.Equal(t, test.GetVal(f, "elementName").String(), test.GetVal(to, "forTrackingId").String())
			},
		},
		"returns error when there is no valid mapping": {
			fieldMappings: fieldMappings,
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(map[string]any{
					"unixTimeNano": int64(12345), "elementName": "fooElementName"})
			},
			runTransformFn: func(tfmer Transformer, f proto.Message) (proto.Message, error) {
				return tfmer.Transform(f, "WorkflowTimer")
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "no mapping found for 'WorkflowState-WorkflowTimer'")
			},
		},
		"errors when the wrong type is mapped": {
			fieldMappings: map[string]map[string]string{
				"WorkflowState-Compensation": {
					"workflowId": "totalSteps",
				},
			},
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(map[string]any{
					"unixTimeNano": int64(12345), "elementName": "fooElementName",
					"workflowId": "WorkflowId",
				})
			},
			runTransformFn: func(tfmer Transformer, f proto.Message) (proto.Message, error) {
				return tfmer.Transform(f, "Compensation")
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "assigning invalid type string")
			},
		},
		"errors when the wrong type of a zero valued field is mapped": {
			fieldMappings: map[string]map[string]string{
				"WorkflowState-Compensation": {
					"executionId": "totalSteps",
				},
			},
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(map[string]any{
					"unixTimeNano": int64(12345), "elementName": "fooElementName",
					"workflowId": "WorkflowId",
				})
			},
			runTransformFn: func(tfmer Transformer, f proto.Message) (proto.Message, error) {
				return tfmer.Transform(f, "Compensation")
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "assigning invalid type string")
			},
		},
		"errors when non existing field is mapped": {
			fieldMappings: map[string]map[string]string{
				"WorkflowState-Compensation": {
					"whatFieldIsThis": "totalSteps",
				},
			},
			createFromFn: func() proto.Message {
				return test.NewWorkflowState(map[string]any{
					"unixTimeNano": int64(12345), "elementName": "fooElementName",
					"workflowId": "WorkflowId",
				})
			},
			runTransformFn: func(tfmer Transformer, f proto.Message) (proto.Message, error) {
				return tfmer.Transform(f, "Compensation")
			},
			assertFn: func(_ proto.Message, to proto.Message, err error) {
				assert.Nil(t, to)
				assert.ErrorContains(t, err, "WorkflowState does not contain the field 'whatFieldIsThis'")
			},
		},
	}

	for caseName, params := range cases {
		t.Run(caseName, func(t *testing.T) {
			fileDescriptorProto, err := os.ReadFile("../../model/models.pb")
			if err != nil {
				panic(err)
			}
			tzf, err := NewTransformer(params.fieldMappings, fileDescriptorProto)
			from := params.createFromFn()

			to, err := params.runTransformFn(tzf, from)
			params.assertFn(from, to, err)
		})
	}

}

func TestGetField(t *testing.T) {

	var lastFiredValue int64
	lastFiredValue = 123
	workflowId := "workflowIdStr"
	cancellationState := int32(1)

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
			doesntMatter := map[string]map[string]string{}
			fileDescriptorProto, err := os.ReadFile("../../model/models.pb")
			if err != nil {
				panic(err)
			}
			tfmer, err := NewTransformer(doesntMatter, fileDescriptorProto)
			if err != nil {
				panic(err)
			}

			state := test.NewWorkflowStateWithTimerLastFired(workflowId, cancellationState, lastFiredValue) //1 is cancellation state completed

			fieldValue, err := tfmer.getField(state, testParams.fieldPath)
			testParams.assertFn(fieldValue, err)
		})
	}

}

func TestSetField(t *testing.T) {

	cancellationState := int32(1)
	state := test.NewWorkflowState(map[string]any{})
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
				timer := test.GetVal(s, "timer").Message()
				count := test.GetVal(timer.Interface(), "count").Int()

				assert.Equal(t, expected, count)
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
				assert.ErrorContains(t, err, "assigning invalid type string")
			},
		},
		//TODO handle collection types like map, list???
	}

	for caseName, params := range cases {
		t.Run(caseName, func(t *testing.T) {
			doesntMatter := map[string]map[string]string{}
			fileDescriptorProto, err := os.ReadFile("../../model/models.pb")
			if err != nil {
				panic(err)
			}
			tfmer, err := NewTransformer(doesntMatter, fileDescriptorProto)
			if err != nil {
				panic(err)
			}

			err = tfmer.setField(state, params.fieldPath, protoreflect.ValueOf(params.fieldValue))

			params.assertFn(params.fieldValue, state, err)
		})
	}

}
