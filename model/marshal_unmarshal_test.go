package model

import (
	"context"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"testing"
)

type person struct {
	//Friends []string
	Age     int64
	Address struct {
		HouseNumber int64
		Postcode    string
	}
}

func TestMarshalUnmarshal(t *testing.T) {
	v := NewVars()

	p := person{
		//Friends: []string{"John", "Fred"},
		Age: 40,
		Address: struct {
			HouseNumber int64
			Postcode    string
		}{
			HouseNumber: 21,
			Postcode:    "CO1 1AA",
		},
	}

	err := SetStruct(v, "person", &p)
	assert.NoError(t, err)
	n, err := GetStruct[person](v, "person")
	assert.NoError(t, err)
	assert.Equal(t, *n, p)

	ctx := context.Background()
	b, err := v.Encode(ctx)
	require.NoError(t, err)
	c := NewVars()
	err = c.Decode(ctx, b)
	require.NoError(t, err)
	n, err = GetStruct[person](c, "person")
	assert.NoError(t, err)
	assert.Equal(t, *n, p)
}

func TestJsonStringMarshalUnmarshal(t *testing.T) {
	cases := map[string]struct {
		origJsonString string
		setJsonStrFn   func(t *testing.T, vars *ClientVars, jsonStrKeyName string, origJsonString string) error
	}{
		"sets and gets json obj string": {
			origJsonString: `{"name": "John", "age": 30, "active": true}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets json array string": {
			origJsonString: `[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]`,
			setJsonStrFn:   setJsonArray,
		},
		"sets and gets empty json object": {
			origJsonString: `{}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets empty json array string": {
			origJsonString: `[]`,
			setJsonStrFn:   setJsonArray,
		},
		"sets and gets nested json object string": {
			origJsonString: `{"user": {"profile": {"name": "John", "settings": {"theme": "dark"}}}, "items": [1, 2, 3]}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets mixed variable types": {
			origJsonString: `{"validJsonObj": {"name": "Alice"}, "validJsonArr": [1, 2, 3]}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets json with special characters": {
			origJsonString: `{"message": "Hello\nWorld\t\"quoted\"", "unicode": "café", "emoji": "😀"}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets json numbers": {
			origJsonString: `{"int": 42, "float": 3.14, "negative": -10, "zero": 0, "scientific": 1.23e-4}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets json boolean and null": {
			origJsonString: `{"isActive": true, "isDeleted": false, "metadata": null}`,
			setJsonStrFn:   setJsonObj,
		},
		"sets and gets json array of primitives": {
			origJsonString: `{		"stringArray":  ["apple", "banana", "cherry"],
				"numberArray":  [1, 2.5, -3, 0],
				"booleanArray": [true, false, true],
				"mixedArray":   ["text", 42, true, null]
			}`,
			setJsonStrFn: setJsonObj,
		},
		"sets and gets json with whitespace": {
			origJsonString: `  {  "name"  :  "John"  ,  "age"  :  30  }  `,
			setJsonStrFn:   setJsonObj,
		},
	}

	for caseName, caseParams := range cases {
		t.Run(caseName, func(t *testing.T) {
			vars := NewVars()
			jsonStrKeyName := "aJsonString"
			err := caseParams.setJsonStrFn(t, vars, jsonStrKeyName, caseParams.origJsonString)
			require.NoError(t, err)

			ctx := context.Background()
			//encode to map[string]any => msg pack bytes
			msgPackBytes, err := vars.Encode(ctx)
			require.NoError(t, err)

			//decode from msg pack bytes => map[string]any
			decodeVars := NewVars()
			err = decodeVars.Decode(ctx, msgPackBytes)
			require.NoError(t, err)

			jsonString, err := GetJsonString(decodeVars, jsonStrKeyName)
			require.NoError(t, err)

			assert.JSONEq(t, caseParams.origJsonString, jsonString)
		})
	}
}

func TestSettingInvalidJson(t *testing.T) {
	cases := map[string]struct {
		invalidJson   string
		expectedError string
	}{
		"key but no value": {`{"name": "John", "age":}`, "SetJsonString: invalid "},
		"unquoted string":  {`{"broken": json}`, "SetJsonString: invalid character 'j' looking for beginning of value"},
	}

	for caseName, caseParams := range cases {
		t.Run(caseName, func(t *testing.T) {
			vars := NewVars()
			err := SetJsonString[map[string]interface{}](vars, "invalidJson", caseParams.invalidJson)

			assert.ErrorContains(t, err, caseParams.expectedError)
		})
	}
}

func TestGetNestedFields(t *testing.T) {
	vars := NewVars()
	err := SetJsonString[map[string]interface{}](vars, "jsonObj",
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

	err = SetJsonString[[]any](vars, "jsonArrField", `[0,1,2]`)
	require.NoError(t, err)

	err = SetJsonString[[]any](vars, "jsonObjArrField",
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

	err = SetJsonString[[]any](vars, "jsonArrArrField",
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
		assertFn func(*testing.T, any, error)
	}{
		"retrieves valid float64 field": {
			pathKey: "jsonObj.user.profile.age",
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(43), val)
			},
		},
		"errors when path has invalidField": {
			pathKey: "jsonObj.user.profileINVALID.age",
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "getValue from a field called 'profileINVALID'")
			},
		},
		"errors when path attempts to traverse a non object field": {
			pathKey: "jsonObj.displayName.notValidField",
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "trying to traverse deeper into non object field 'displayName'")
			},
		},
		"errors when path attempts to retrieve a non float64 value": {
			pathKey: "jsonObj.displayName",
			assertFn: func(t *testing.T, _ any, err error) {
				assert.ErrorContains(t, err, "asserting a float64 value in field 'displayName'")
			},
		},
		"retrieves float64 value in the specified array index": {
			pathKey: "jsonObj.items[1]",
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(2), val)
			},
		},
		"retrieves float64 value traversing into a specific index of an array of complex objects": {
			pathKey: "jsonObj.complexItems[1].fieldInElementOfArray",
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(25), val)
			},
		},
		"errors when invalid index in array path specified": {
			pathKey: "jsonObj.complexItems[N].fieldInElementOfArray",
			assertFn: func(t *testing.T, val any, err error) {
				assert.ErrorContains(t, err, "convert index 'N' for fieldname 'complexItems' to int")
			},
		},
		"errors when index in array path specified is out of bounds": {
			pathKey: "jsonObj.complexItems[23].fieldInElementOfArray",
			assertFn: func(t *testing.T, val any, err error) {
				assert.ErrorContains(t, err, "getting index '23' from field 'complexItems':")
			},
		},
		"retrieves Float64 value from jsonArr": {
			pathKey: "jsonArrField[2]",
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(2), val)
			},
		},
		"retrieves Float64 value from object nested inside jsonArr": {
			pathKey: "jsonObjArrField[1].fieldInObjInArr",
			assertFn: func(t *testing.T, val any, err error) {
				require.NoError(t, err)
				assert.Equal(t, float64(66), val)
			},
		},
		//"retrieves Float64 value from jsonArr nested inside jsonArr": {
		//	pathKey: "jsonArrArrField[1][1]",
		//	assertFn: func(t *testing.T, val any, err error) {
		//		require.NoError(t, err)
		//		assert.Equal(t, float64(99), val)
		//	},
		//},
	} {
		t.Run(caseName, func(t *testing.T) {
			nestedValue, err := vars.GetNestedFloat64(caseParams.pathKey)
			caseParams.assertFn(t, nestedValue, err)
		})
	}
}

func setJsonObj(t *testing.T, vars *ClientVars, jsonStrKeyName string, origJsonString string) error {
	err := SetJsonString[map[string]interface{}](vars, jsonStrKeyName, origJsonString)
	require.NoError(t, err)
	return err
}

func setJsonArray(t *testing.T, vars *ClientVars, jsonStrKeyName string, origJsonString string) error {
	err := SetJsonString[[]map[string]interface{}](vars, jsonStrKeyName, origJsonString)
	require.NoError(t, err)
	return err
}
