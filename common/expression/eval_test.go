package expression

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

var eng = &ExprEngine{}

func TestPositive(t *testing.T) {
	ctx := context.Background()
	vrs := make(map[string]interface{})
	res, err := Eval[bool](ctx, eng, "97 == 97", vrs)
	assert.NoError(t, err)
	assert.Equal(t, true, res)
}

func TestNoVariable(t *testing.T) {
	ctx := context.Background()
	vrs := make(map[string]interface{})
	res, err := Eval[bool](ctx, eng, "a == 4.5", vrs)
	assert.NoError(t, err)
	assert.Equal(t, false, res)
}

func TestVariable(t *testing.T) {
	ctx := context.Background()
	vrs := make(map[string]interface{})
	vrs["a"] = 4.5
	res, err := Eval[bool](ctx, eng, "a == 4.5", vrs)
	assert.NoError(t, err)
	assert.Equal(t, true, res)
}

func TestNestedPathExpression(t *testing.T) {
	//can be represented as Json and set using model.SetJsonString(clientVars, "keyName", complexNestedJsonObj)
	complexNestedData := map[string]any{
		"user": map[string]any{
			"profile": map[string]any{
				"name": "John",
				"settings": map[string]any{
					"theme": "dark",
				},
			},
		},
		"items": []any{float64(1), float64(2), float64(3)},
	}
	vrs := make(map[string]interface{})
	vrs["complexNestedData"] = complexNestedData

	ctx := context.Background()
	res, err := Eval[string](ctx, eng, "=complexNestedData.user.profile.name", vrs)
	assert.NoError(t, err)
	assert.Equal(t, "John", res)

	res2, err := Eval[float64](ctx, eng, "=complexNestedData.items[0]", vrs)
	assert.NoError(t, err)
	assert.Equal(t, float64(1), res2)
}

func TestParseJsonVariables_ValidJsonObject(t *testing.T) {
	vars := map[string]any{
		"jsonObj": `{"name": "John", "age": 30, "active": true}`,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"name":   "John",
		"age":    float64(30), // JSON numbers are parsed as float64
		"active": true,
	}
	assert.Equal(t, expected, vars["jsonObj"])
}

func TestParseJsonVariables_ValidJsonArray(t *testing.T) {
	vars := map[string]any{
		"jsonArr": `[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]`,
	}

	vars = ParseJsonVariables(vars)

	expected := []map[string]any{
		{"id": float64(1), "name": "Alice"},
		{"id": float64(2), "name": "Bob"},
	}
	assert.Equal(t, expected, vars["jsonArr"])
}

func TestParseJsonVariables_InvalidJson(t *testing.T) {
	vars := map[string]any{
		"invalidJson": `{"name": "John", "age":}`, // Invalid JSON
		"plainText":   "just a regular string",
	}

	vars = ParseJsonVariables(vars)

	// Should remain unchanged for invalid JSON
	assert.Equal(t, `{"name": "John", "age":}`, vars["invalidJson"])
	assert.Equal(t, "just a regular string", vars["plainText"])
}

func TestParseJsonVariables_NonStringValues(t *testing.T) {
	vars := map[string]any{
		"number":  42,
		"boolean": true,
		"slice":   []string{"a", "b", "c"},
		"map":     map[string]string{"key": "value"},
	}

	vars = ParseJsonVariables(vars)

	// Non-string values should remain unchanged
	assert.Equal(t, 42, vars["number"])
	assert.Equal(t, true, vars["boolean"])
	assert.Equal(t, []string{"a", "b", "c"}, vars["slice"])
	assert.Equal(t, map[string]string{"key": "value"}, vars["map"])
}

func TestParseJsonVariables_NilValues(t *testing.T) {
	vars := map[string]any{
		"nilValue":  nil,
		"validJson": `{"test": "value"}`,
	}

	vars = ParseJsonVariables(vars)

	assert.Nil(t, vars["nilValue"])
	assert.Equal(t, map[string]any{"test": "value"}, vars["validJson"])
}

func TestParseJsonVariables_EmptyString(t *testing.T) {
	vars := map[string]any{
		"empty": "",
	}

	vars = ParseJsonVariables(vars)

	assert.Equal(t, "", vars["empty"])
}

func TestParseJsonVariables_EmptyJsonStructures(t *testing.T) {
	vars := map[string]any{
		"emptyObj": `{}`,
		"emptyArr": `[]`,
	}

	vars = ParseJsonVariables(vars)

	assert.Equal(t, map[string]any{}, vars["emptyObj"])
	assert.Equal(t, []map[string]any{}, vars["emptyArr"])
}

func TestParseJsonVariables_NestedJsonStructures(t *testing.T) {
	vars := map[string]any{
		"nested": `{"user": {"profile": {"name": "John", "settings": {"theme": "dark"}}}, "items": [1, 2, 3]}`,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"user": map[string]any{
			"profile": map[string]any{
				"name": "John",
				"settings": map[string]any{
					"theme": "dark",
				},
			},
		},
		"items": []any{float64(1), float64(2), float64(3)},
	}
	assert.Equal(t, expected, vars["nested"])
}

func TestParseJsonVariables_MixedDataTypes(t *testing.T) {
	vars := map[string]any{
		"validJsonObj":  `{"name": "Alice"}`,
		"validJsonArr":  `[1, 2, 3]`,
		"invalidJson":   `{"broken": json}`,
		"regularString": "hello world",
		"number":        123,
		"boolean":       false,
		"nilValue":      nil,
	}

	vars = ParseJsonVariables(vars)

	assert.Equal(t, map[string]any{"name": "Alice"}, vars["validJsonObj"])
	assert.Equal(t, `[1, 2, 3]`, vars["validJsonArr"])

	assert.Equal(t, `{"broken": json}`, vars["invalidJson"])
	assert.Equal(t, "hello world", vars["regularString"])
	assert.Equal(t, 123, vars["number"])
	assert.Equal(t, false, vars["boolean"])
	assert.Nil(t, vars["nilValue"])
}

func TestParseJsonVariables_JsonWithSpecialCharacters(t *testing.T) {
	vars := map[string]any{
		"specialChars": `{"message": "Hello\nWorld\t\"quoted\"", "unicode": "café", "emoji": "😀"}`,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"message": "Hello\nWorld\t\"quoted\"",
		"unicode": "café",
		"emoji":   "😀",
	}
	assert.Equal(t, expected, vars["specialChars"])
}

func TestParseJsonVariables_JsonNumbers(t *testing.T) {
	vars := map[string]any{
		"numbers": `{"int": 42, "float": 3.14, "negative": -10, "zero": 0, "scientific": 1.23e-4}`,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"int":        float64(42),
		"float":      3.14,
		"negative":   float64(-10),
		"zero":       float64(0),
		"scientific": 1.23e-4,
	}
	assert.Equal(t, expected, vars["numbers"])
}

func TestParseJsonVariables_JsonBooleanAndNull(t *testing.T) {
	vars := map[string]any{
		"boolAndNull": `{"isActive": true, "isDeleted": false, "metadata": null}`,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"isActive":  true,
		"isDeleted": false,
		"metadata":  nil,
	}
	assert.Equal(t, expected, vars["boolAndNull"])
}

func TestParseJsonVariables_ArrayOfPrimitives(t *testing.T) {
	vars := map[string]any{
		"stringArray":  `["apple", "banana", "cherry"]`,
		"numberArray":  `[1, 2.5, -3, 0]`,
		"booleanArray": `[true, false, true]`,
		"mixedArray":   `["text", 42, true, null]`,
	}

	vars = ParseJsonVariables(vars)

	assert.Equal(t, `["apple", "banana", "cherry"]`, vars["stringArray"])
	assert.Equal(t, `[1, 2.5, -3, 0]`, vars["numberArray"])
	assert.Equal(t, `[true, false, true]`, vars["booleanArray"])
	assert.Equal(t, `["text", 42, true, null]`, vars["mixedArray"])
}

func TestParseJsonVariables_EmptyMap(t *testing.T) {
	vars := map[string]any{}

	vars = ParseJsonVariables(vars)

	// Should handle empty map without panic
	assert.Empty(t, vars)
}

func TestParseJsonVariables_WhitespaceJson(t *testing.T) {
	vars := map[string]any{
		"whitespace": `  {  "name"  :  "John"  ,  "age"  :  30  }  `,
	}

	vars = ParseJsonVariables(vars)

	expected := map[string]any{
		"name": "John",
		"age":  float64(30),
	}
	assert.Equal(t, expected, vars["whitespace"])
}
