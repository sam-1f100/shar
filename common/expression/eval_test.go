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
