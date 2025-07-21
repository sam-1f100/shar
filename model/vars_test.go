package model

import (
	"context"
	"github.com/stretchr/testify/require"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestVarsGet(t *testing.T) {
	/*
		type testType struct {
			int
			string
		}
	*/
	vars := NewVars()
	vars.SetString("1", "value")
	vars.SetFloat64("2", 77777.77777)
	// TODO: Re-implement structs
	// vars.SetStruct("4": testType{1, "2"}}

	s, err := vars.GetString("1")

	assert.NoError(t, err)
	assert.Equal(t, "value", s)

	f, err := vars.GetFloat64("2")

	assert.NoError(t, err)
	assert.Equal(t, 77777.77777, f)

	// Test again for New setting function
	vars, err = NewVarsFromMap(map[string]any{"1": "value", "2": 77777.77777})
	assert.NoError(t, err)

	s, err = vars.GetString("1")

	assert.NoError(t, err)
	assert.Equal(t, "value", s)

	f, err = vars.GetFloat64("2")

	assert.NoError(t, err)
	assert.Equal(t, 77777.77777, f)

	// Check for error if unsupported type injection is attempted:
	f32 := float32(1.1)
	_, err = NewVarsFromMap(map[string]any{"1": "value", "2": 77777.77777, "3": f32})
	assert.Error(t, err)

	// y, err := model.get[testType](vars, "4")
	// assert.NoError(t, err)
	// assert.Equal(t, testType{1, "2"}, y)
}

func TestGetNestedFields(t *testing.T) {
	err := global_telemetry.Setup(context.Background(), "TestGetNestedFields")
	require.NoError(t, err)
	vars := NewVars()

	err = vars.SetJsonObj("jsonObj",
		`{
				"user": {
					"profile": {
						"name": "John", 
						"age": 43,
						"settings": {
							"theme": "dark"
						}
					}
				}, 
				"displayName": "aDisplayName",
				"items": [1, 2, 3],
				"complexItems": [
					{
						"fieldInElementOfArray": 23
					},
					{
						"fieldInElementOfArray": 25
					}
				]
			}`,
	)
	require.NoError(t, err)

	err = vars.SetJsonArr("foo", "[]")
	require.NoError(t, err)

	err = vars.SetJsonArr("jsonArrField", `[0,1,2]`)
	require.NoError(t, err)

	err = vars.SetJsonArr("jsonObjArrField",
		`[
					{
						"fieldInObjInArr": 55
					},
					{
						"fieldInObjInArr": 66
					},
					{
						"fieldInObjInArr": 77
					}
				]`)
	require.NoError(t, err)

	err = vars.SetJsonArr("jsonArrArrField",
		`[
					[
						55,66,77
					],
					[
						88,99,100
					],
					[
						101,102,103
					]
				]`)
	require.NoError(t, err)

	for caseName, caseParams := range map[string]struct {
		pathKey  string
		testFn   func(string) (any, error)
		assertFn func(*testing.T, any, error)
	}{
		"retrieves valid float64 field": {
			pathKey: "jsonObj.user.profile.age",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(43), val)
			},
		},
		"errors when path has invalidField": {
			pathKey: "jsonObj.user.profileINVALID.age",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "evaluate expression: evaluate expression: cannot fetch age from ")
			},
		},
		"errors when path attempts to traverse a non object field": {
			pathKey: "jsonObj.displayName.notValidField",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "evaluate expression: evaluate expression: invalid operation: int")
			},
		},
		"errors when path attempts to retrieve a non float64 value": {
			pathKey: "jsonObj.displayName",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "evaluate expression:  expression: jsonObj.displayNameerror=interface conversion: interface {} is string, not float64")
			},
		},
		"retrieves float64 value in the specified array index": {
			pathKey: "jsonObj.items[1]",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(2), val)
			},
		},
		"retrieves float64 value traversing into a specific index of an array of complex objects": {
			pathKey: "jsonObj.complexItems[1].fieldInElementOfArray",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(25), val)
			},
		},
		"errors when invalid index in array path specified": {
			pathKey: "jsonObj.complexItems[N].fieldInElementOfArray",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				assert.ErrorContains(t, err, "evaluate expression: evaluate expression: invalid operation: int(")
			},
		},
		"errors when index in array path specified is out of bounds": {
			pathKey: "jsonObj.complexItems[23].fieldInElementOfArray",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				assert.ErrorContains(t, err, "evaluate expression: index out of range: 23")
			},
		},
		"retrieves Float64 value from jsonArr": {
			pathKey: "jsonArrField[2]",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(2), val)
			},
		},
		"retrieves Float64 value from object nested inside jsonArr": {
			pathKey: "jsonObjArrField[1].fieldInObjInArr",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(66), val)
			},
		},
		"retrieves Float64 value from jsonArr nested inside jsonArr": {
			pathKey: "jsonArrArrField[1][1]",
			testFn:  func(s string) (any, error) { return vars.GetNestedFloat64(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(99), val)
			},
		},
		"retrieves nested map[string]any value from jsonObj": {
			pathKey: "jsonObj.user",
			testFn:  func(s string) (any, error) { return vars.GetNestedMap(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, map[string]any{
					"profile": map[string]any{
						"name": "John",
						"age":  float64(43),
						"settings": map[string]any{
							"theme": "dark",
						},
					},
				}, val)
			},
		},
		"retrieves nested slice scalar values from jsonObj": {
			pathKey: "jsonObj.items",
			testFn:  func(s string) (any, error) { return vars.GetNestedSlice(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, []any{float64(1), float64(2), float64(3)}, val)
			},
		},
		"retrieves nested slice complex values from jsonObj": {
			pathKey: "jsonObj.complexItems",
			testFn:  func(s string) (any, error) { return vars.GetNestedSlice(s) },
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, []any{
					map[string]any{
						"fieldInElementOfArray": float64(23),
					},
					map[string]any{
						"fieldInElementOfArray": float64(25),
					},
				}, val)
			},
		},
	} {
		t.Run(caseName, func(t *testing.T) {
			nestedValue, err := caseParams.testFn(caseParams.pathKey)
			caseParams.assertFn(t, nestedValue, err)
		})
	}
}
