package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"strconv"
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
	SetString(key string, value string)
	SetStrings(key string, value []string)
	SetInt64(key string, value int64)
	SetInt64s(key string, value []int64)
	SetFloat64(key string, value float64)
	SetFloat64s(key string, value []float64)
	SetBool(key string, value bool)
	SetBools(key string, value []bool)
	SetJsonObj(key, jsonObj string) error
	SetJsonArr(key, jsonArr string) error
	Decode(ctx context.Context, vars []byte) error
	Encode(ctx context.Context) ([]byte, error)
	Keys() iter.Seq[string]
	Len() int
}

// ErrVarNotFound is returned when a variable is not found in the provided Vars map.
var ErrVarNotFound = errors.New("variable not found")

// COMPLEX is a type restriction of complex types used in conjunction with Set/GetJsonString
type COMPLEX interface {
	map[string]interface{} | []map[string]interface{} | []any
}

// PERMISSABLETYPES defines what the allowable types of data are in complex nested data
type PERMISSABLETYPES interface {
	float64 | int64 | string | bool | map[string]any | []any
}

// SetJsonObj converts a json obj into map[string]any and sets it into vals
func SetJsonObj(key string, jsonObj string, vals map[string]any) error {
	var m map[string]any
	err := json.Unmarshal([]byte(jsonObj), &m)
	if err != nil {
		return fmt.Errorf("SetJsonObj: %w", err)
	}
	vals[key] = m
	return nil
}

// SetJsonArr converts a json arr into []any and sets it into vals
func SetJsonArr(key string, jsonArr string, vals map[string]any) error {
	var a []any
	err := json.Unmarshal([]byte(jsonArr), &a)
	if err != nil {
		return fmt.Errorf("SetJsonArr: %w", err)
	}
	vals[key] = a
	return nil
}

// GetNestedVal accepts a dot delimited pathKey to traverse a nested data structure and
// retrieve the value in the field at the end of the pathKey. The path key can also traverse
// into a specific element of a slice with the sliceField[index] notation
func GetNestedVal[PT PERMISSABLETYPES](pathKey string, vals map[string]any) (PT, error) { //nolint:ireturn
	val, err := getValue(vals, buildPathSegments(pathKey))
	if err != nil {
		var pt PT
		return pt, fmt.Errorf("GetNestedVal: %w", err)
	}
	typedVal, ok := val.(PT)
	if !ok {
		var pt PT
		desiredType := fmt.Sprintf("%T", pt)
		actualType := fmt.Sprintf("%T", val)
		return pt, fmt.Errorf("getValue: asserting a '%s' value in field '%s' which is of actual type '%s'", desiredType, pathKey, actualType)
	}

	return typedVal, nil
}

func buildPathSegments(pathKey string) []string {
	const segmentSeparator = "."
	pathKeyWithDelimitedMultidimensionalArrays := strings.ReplaceAll(pathKey, "][", "]"+segmentSeparator+"[")
	return strings.Split(pathKeyWithDelimitedMultidimensionalArrays, segmentSeparator)
}

func getValue[PT COMPLEX](parent PT, pathSegments []string) (any, error) {
	fieldName := pathSegments[0]

	fieldName, isSliceField, sliceIdx, err := maybeSliceField(fieldName)
	if err != nil {
		return 0, fmt.Errorf("getValue determine if slice field: %w", err)
	}

	var childFieldVal any
	var ok bool

	switch pt := any(parent).(type) {
	case map[string]interface{}:
		mapParent := any(parent).(map[string]interface{})
		childFieldVal, ok = mapParent[fieldName]
		if !ok {
			return 0, fmt.Errorf("getValue from a field called '%s'", fieldName)
		}
	case []any:
		childFieldVal = parent
	default:
		return 0, fmt.Errorf("getValue determine parent type '%s'", pt)
	}

	if isSliceField {
		sliceChildFieldVal, _ := childFieldVal.([]any)
		childFieldVal, err = sliceElementAtIdx(sliceChildFieldVal, sliceIdx, fieldName)
		if err != nil {
			return 0, fmt.Errorf("getValue retrieve slice element at idx: %w", err)
		}
	}

	if len(pathSegments) <= 1 { //we've reached the target field
		return childFieldVal, nil
	} else { // need to descend further into tree
		switch typedChildFieldVal := childFieldVal.(type) {
		case map[string]any:
			return getValue(typedChildFieldVal, pathSegments[1:])
		case []any:
			return getValue(typedChildFieldVal, pathSegments[1:])
		default:
			return 0, fmt.Errorf("getValue: trying to traverse deeper into non container field '%s'", fieldName)
		}
	}
}

func sliceElementAtIdx(sliceChildFieldVal []any, sliceIdx int, fieldName string) (any, error) {
	childFieldVal, err := func() (childFieldV any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				childFieldV = nil
				err = fmt.Errorf("recovered: %v", recovered)
			}
		}()
		childFieldV = sliceChildFieldVal[sliceIdx]
		err = nil
		return
	}()
	if err != nil {
		return nil, fmt.Errorf("getting index '%d' from field '%s': %w", sliceIdx, fieldName, err)
	}
	return childFieldVal, nil
}

func maybeSliceField(fieldName string) (string, bool, int, error) {
	var isSliceField bool
	var sliceIdx int
	var err error
	if strings.Contains(fieldName, "[") && strings.Contains(fieldName, "]") {
		var sliceIdxWithRightBracket string
		fieldName, sliceIdxWithRightBracket, isSliceField = strings.Cut(fieldName, "[")
		idx, _, _ := strings.Cut(sliceIdxWithRightBracket, "]")
		sliceIdx, err = strconv.Atoi(idx)
		if err != nil {
			return "", false, 0, fmt.Errorf("convert index '%s' for fieldname '%s' to int: %w", idx, fieldName, err)
		}
	}
	return fieldName, isSliceField, sliceIdx, nil
}
