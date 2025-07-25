package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"gitlab.com/shar-workflow/shar/common/expression"
	"iter"
	"strings"
)

// Vars is a map of variables. The variables must be primitive go types.
type Vars interface {
	GetString(key string) (string, error)
	GetStrings(key string) ([]string, error)
	GetNestedString(key string) (string, error)
	GetInt64(key string) (int64, error)
	GetInt64s(key string) ([]int64, error)
	GetNestedInt64(key string) (int64, error)
	GetBool(key string) (bool, error)
	GetBools(key string) ([]bool, error)
	GetNestedBool(key string) (bool, error)
	GetFloat64(key string) (float64, error)
	GetFloat64s(key string) ([]float64, error)
	GetNestedFloat64(key string) (float64, error)
	GetNestedMap(key string) (map[string]any, error)
	GetNestedSlice(key string) ([]any, error)
	GetJson(key string) (string, error)
	SetString(key string, value string)
	SetStrings(key string, value []string)
	SetInt64(key string, value int64)
	SetInt64s(key string, value []int64)
	SetFloat64(key string, value float64)
	SetFloat64s(key string, value []float64)
	SetBool(key string, value bool)
	SetBools(key string, value []bool)
	SetJson(key, json string) error
	Decode(ctx context.Context, vars []byte) error
	Encode(ctx context.Context) ([]byte, error)
	Keys() iter.Seq[string]
	Len() int
}

// ErrVarNotFound is returned when a variable is not found in the provided Vars map.
var ErrVarNotFound = errors.New("variable not found")

// COMPLEX is a type restriction of complex types used in conjunction with Set/GetJson
type COMPLEX interface {
	map[string]interface{} | []map[string]interface{} | []any
}

// PERMISSABLETYPES defines what the allowable types of data are in complex nested data
type PERMISSABLETYPES interface {
	float64 | int64 | string | bool | map[string]any | []any
}

// SetJson converts either a json obj or an arr into map[string]any/[]any and sets it into vals
func SetJson(key string, jsonStr string, vals map[string]any) error {
	var complex any
	trimmedJson := strings.TrimSpace(jsonStr)
	if trimmedJson[0:1] == "{" {
		complex = map[string]any{}
	} else if trimmedJson[0:1] == "[" {
		complex = []any{}
	} else {
		return fmt.Errorf("json string var is niether an object or an array")
	}

	err := json.Unmarshal([]byte(jsonStr), &complex)
	if err != nil {
		return fmt.Errorf("SetJson: %w", err)
	}
	vals[key] = complex
	return nil
}

// GetJson retrieves the named variable and marshals it to a json representation
func GetJson(vars map[string]any, key string) (string, error) {
	objOrArray := vars[key]
	jsonObjOrArr, err := json.Marshal(objOrArray)
	if err != nil {
		return "", fmt.Errorf("GetJson: %w", err)
	}

	return string(jsonObjOrArr), nil
}

// GetNestedVal accepts a dot delimited pathKey to traverse a nested data structure and
// retrieve the value in the field at the end of the pathKey. The path key can also traverse
// into a specific element of a slice with the sliceField[index] notation
func GetNestedVal[PT PERMISSABLETYPES](exprEvaluator expression.Engine, pathKey string, vals map[string]any) (PT, error) { //nolint:ireturn
	ctx := context.Background()
	val, err := expression.Eval[PT](ctx, exprEvaluator, pathKey, vals)

	if err != nil {
		var pt PT
		return pt, fmt.Errorf("GetNestedVal: %w", err)
	}
	return val, err
}
