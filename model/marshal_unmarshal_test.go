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
		//test invalid jsonStr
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

			//TODO should we test expr paths here???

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
