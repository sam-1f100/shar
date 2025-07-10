package model

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"reflect"
	"strconv"
	"strings"

	"github.com/vmihailenco/msgpack/v5"
	"gitlab.com/shar-workflow/shar/common/logx"
)

// ClientVars holds a map of client-defined variables with string keys and values of workflow variables.
type ClientVars struct {
	vals map[string]any
}

// NewVars creates and returns a new instance of ClientVars.
func NewVars() *ClientVars {
	return &ClientVars{
		vals: make(map[string]any),
	}
}

// NewVarsFromMap creates and returns a new instance of ClientVars populated with the given map of vars.
func NewVarsFromMap(vars map[string]any) (*ClientVars, error) {
	for k, v := range vars {
		switch v.(type) {
		case string, bool, int64, float64, []string, []bool, []int64, []float64:
			continue
		default:
			t := reflect.TypeOf(v)
			return nil, fmt.Errorf("%s has value of type %s which is not a suppported, please convert to string, bool, int64 or float64", k, t)
		}
	}

	return &ClientVars{
		vals: vars,
	}, nil
}

// get takes the desired return type as parameter and safely searches the map and returns the value
// if it is found and is of the desired type.
func get[V any](vars *ClientVars, key string) (V, error) { //nolint:ireturn
	// v is the return type value
	var v V

	if vars.vals[key] == nil {
		return v, fmt.Errorf("workflow var %s found nil", key)
	}
	if t := reflect.TypeOf(v); t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Slice {
		vx := reflect.ValueOf(vars.vals[key]).Interface().([]interface{})
		ret := reflect.MakeSlice(reflect.TypeOf(v).Elem(), len(vx), len(vx))
		for i := 0; i < len(vx); i++ {
			ret.Index(i).Set(reflect.ValueOf(vx[i]))
		}
		return ret.Interface().(V), nil
	}

	v, ok := vars.vals[key].(V)
	if !ok {
		return v, fmt.Errorf("workflow var %s not present: %w", key, ErrVarNotFound)
	}

	return v, nil
}

// GetString validates that a key has an underlying value in the map[string]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetString(key string) (string, error) {
	v, err := get[string](vars, key)
	if err != nil {
		return "", fmt.Errorf("getString: %w", err)
	}
	return v, nil
}

// GetStrings validates that a key has an underlying value in the map[string]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetStrings(key string) ([]string, error) {
	v, err := get[[]string](vars, key)
	if err != nil {
		return nil, fmt.Errorf("getStrings: %w", err)
	}
	return v, nil
}

// GetInt64 validates that a key has an underlying value in the map[int]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetInt64(key string) (int64, error) {
	xt, ok := vars.vals[key]
	if !ok {
		return 0, fmt.Errorf("workflow var %s not present: %w", key, ErrVarNotFound)
	}
	return asInt64(key, xt)
}

func asInt64(key string, val any) (int64, error) {
	switch ut := val.(type) {
	case int8:
		return int64(ut), nil
	case int16:
		return int64(ut), nil
	case int32:
		return int64(ut), nil
	case int64:
		return ut, nil
	case uint8:
		return int64(ut), nil
	case uint16:
		return int64(ut), nil
	case uint32:
		return int64(ut), nil
	default:
		return 0, fmt.Errorf("workflow var %s is %s not int64: %w", key, reflect.TypeOf(val).Name(), ErrVarNotFound)
	}
}

// GetInt64s validates that a key has an underlying value in the map[string]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetInt64s(key string) ([]int64, error) {
	v, err := get[[]int64](vars, key)
	if err != nil {
		return nil, fmt.Errorf("getStrings: %w", err)
	}
	return v, nil
}

// GetBool validates that a key has an underlying value in the map[int]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetBool(key string) (bool, error) {
	v, err := get[bool](vars, key)
	if err != nil {
		return false, fmt.Errorf("getBool: %w", err)
	}
	return v, nil
}

// GetBools validates that a key has an underlying value in the map[string]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetBools(key string) ([]bool, error) {
	v, err := get[[]bool](vars, key)
	if err != nil {
		return nil, fmt.Errorf("getStrings: %w", err)
	}
	return v, nil
}

// GetFloat64 validates that a key has an underlying value in the map[int]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetFloat64(key string) (float64, error) {
	return get[float64](vars, key)
}

// GetFloat64s validates that a key has an underlying value in the map[string]interface{} vars
// and safely returns the result.
func (vars *ClientVars) GetFloat64s(key string) ([]float64, error) {
	v, err := get[[]float64](vars, key)
	if err != nil {
		return nil, fmt.Errorf("getStrings: %w", err)
	}
	return v, nil
}

// SetString sets a string value for the specified key in the Vars map.
func (vars *ClientVars) SetString(key string, value string) {
	vars.vals[key] = value
}

// SetStrings sets a string value for the specified key in the Vars map.
func (vars *ClientVars) SetStrings(key string, value []string) {
	vars.vals[key] = value
}

// SetInt64 sets an int64 value for the specified key in the Vars map.
func (vars *ClientVars) SetInt64(key string, value int64) {
	vars.vals[key] = value
}

// SetInt64s sets an int64 value for the specified key in the Vars map.
func (vars *ClientVars) SetInt64s(key string, value []int64) {
	vars.vals[key] = value
}

// SetFloat64 sets a float64 value for the specified key in the Vars map.
func (vars *ClientVars) SetFloat64(key string, value float64) {
	vars.vals[key] = value
}

// SetFloat64s sets a float64 value for the specified key in the Vars map.
func (vars *ClientVars) SetFloat64s(key string, value []float64) {
	vars.vals[key] = value
}

// SetBool sets a boolean value for the specified key in the Vars map.
func (vars *ClientVars) SetBool(key string, value bool) {
	vars.vals[key] = value
}

// SetBools sets a boolean value for the specified key in the Vars map.
func (vars *ClientVars) SetBools(key string, value []bool) {
	vars.vals[key] = value
}

// Encode encodes the map of workflow variables into a go binary to be sent across the wire.
func (vars *ClientVars) Encode(ctx context.Context) ([]byte, error) {
	b, err := msgpack.Marshal(vars.vals)
	if err != nil {
		return nil, logx.Err(ctx, "encode vars", err, slog.Any("vars", vars))
	}
	return b, nil
}

// Decode decodes a go binary object containing workflow variables.
func (vars *ClientVars) Decode(ctx context.Context, b []byte) error {
	if len(b) == 0 {
		return nil
	}

	if err := msgpack.Unmarshal(b, &vars.vals); err != nil {
		return logx.Err(ctx, "decode vars", err, slog.Any("vars", vars))
	}
	return nil
}

// Len returns the number of key-value pairs in ClientVars.
func (vars *ClientVars) Len() int {
	return len(vars.vals)
}

// Keys returns an iterator sequence of all the keys in the ClientVars map.
func (vars *ClientVars) Keys() iter.Seq[string] {
	return maps.Keys(vars.vals)
}

// CONTAINERS is a type restriction used in conjunction with Set/GetJsonString
type CONTAINERS interface {
	map[string]interface{} | []map[string]interface{} | []any
}

// SetJsonString parses the supplied json string into the specified CONTAINERS type
func SetJsonString[T CONTAINERS](vars *ClientVars, key string, jsonStr string) error {
	var mapOrSlice T
	err := json.Unmarshal([]byte(jsonStr), &mapOrSlice)
	if err != nil {
		return fmt.Errorf("SetJsonString: %w", err)
	}
	vars.vals[key] = mapOrSlice
	return nil
}

// GetJsonString retrieves the named variable and marshals it to a json representation
func GetJsonString(vars *ClientVars, key string) (string, error) {
	objOrArray := vars.vals[key]
	jsonObjOrArr, err := json.Marshal(objOrArray)
	if err != nil {
		return "", fmt.Errorf("GetJsonString: %w", err)
	}

	return string(jsonObjOrArr), nil
}

// GetNestedFloat64 accepts a dot delimited pathKey to traverse a nested data structure and
// retrieve the value in the field at the end of the pathKey. The path key can also traverse
// into a specific element of a slice with the sliceField[index] notation
func (vars *ClientVars) GetNestedFloat64(pathKey string) (float64, error) {
	pathSegments := strings.Split(pathKey, ".")
	// TODO can we parse the segments for multi-dimensional arrays (replace ][ ].[) and insert a "."
	// this should then place a "." at each container boundary to traverse into
	val, err := getValue(vars.vals, pathSegments)
	//TODO this should possibly accept either map[string]any OR []map[string]any / []any
	if err != nil {
		return 0, fmt.Errorf("GetNestedFloat64: %w", err)
	}

	return val, nil
}

func gT[T CONTAINERS](p T) {
	switch any(p).(type) {
	case []any:
	case map[string]interface{}:
	case []map[string]interface{}:
	}
}

func getValue(parent map[string]any, pathSegments []string) (float64, error) {
	fieldName := pathSegments[0]

	var sliceIdxWithRightBracket string
	var isSliceField bool
	var sliceIdx int
	var err error
	if strings.Contains(fieldName, "[") && strings.Contains(fieldName, "]") {
		fieldName, sliceIdxWithRightBracket, isSliceField = strings.Cut(fieldName, "[")
		idx, _, _ := strings.Cut(sliceIdxWithRightBracket, "]")
		sliceIdx, err = strconv.Atoi(idx)
		if err != nil {
			return 0, fmt.Errorf("convert index '%s' for fieldname '%s' to int: %w", idx, fieldName, err)
		}
	}

	//in the case of a map parent
	childFieldVal, ok := parent[fieldName]
	if !ok {
		return 0, fmt.Errorf("getValue from a field called '%s'", fieldName)
	}

	//TODO what happens if we have a slice of slices???
	//in the case of a slice parent
	//childFieldVal := parent (as the parent is itself a slice)

	if isSliceField {
		sliceChildFieldVal, _ := childFieldVal.([]any)
		childFieldVal, err = func() (childFieldV any, err error) {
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
			return 0, fmt.Errorf("getting index '%d' from field '%s': %w", sliceIdx, fieldName, err)
		}
	}

	if len(pathSegments) <= 1 { //we've reached the target field
		//TODO but what if we dealing with nested arrays???
		val, ok := childFieldVal.(float64)
		if !ok {
			return 0, fmt.Errorf("getValue: asserting a float64 value in field '%s'", fieldName)
		}
		return val, nil
	} else {
		//TODO what happens if we have a slice of slices???
		//check to see what the type of the container is,
		//map[string]interface or []any and call the appropriate generic function
		objOrSlice, ok := childFieldVal.(map[string]any)
		if !ok {
			return 0, fmt.Errorf("getValue: trying to traverse deeper into non object field '%s'", fieldName)
		}
		return getValue(objOrSlice, pathSegments[1:])
	}
}

// GetStruct unmarshals a SHAR variable into a struct.
func GetStruct[T any](vars *ClientVars, key string) (*T, error) {
	t := new(T)
	k, ok := vars.vals[key]
	if !ok {
		return t, fmt.Errorf("workflow var %s found nil: %w", key, ErrVarNotFound)
	}
	switch k.(type) {
	case map[string]interface{}:
		b, err := json.Marshal(k)
		if err != nil {
			return nil, fmt.Errorf("marshal json %s: %w", key, err)
		}
		if err := json.Unmarshal(b, t); err != nil {
			return nil, fmt.Errorf("unmarshal json %s: %w", key, err)
		}
	default:
		return nil, fmt.Errorf("workflow var %s is %s not map[string]interface{}: %w", key, reflect.TypeOf(k).Name(), ErrVarNotFound)
	}
	return t, nil
}

// SetStruct marshals a struct into a SHAR variable.
func SetStruct[T any](v *ClientVars, key string, t *T) error {
	if err := scanType(t); err != nil {
		return fmt.Errorf("set struct: %w", err)
	}
	b, err := json.Marshal(t)
	if err != nil {
		return fmt.Errorf("marshal struct json %s: %w", key, err)
	}
	mp := make(map[string]interface{})
	if err := json.Unmarshal(b, &mp); err != nil {
		return fmt.Errorf("unmarshal struct json %s: %w", key, err)
	}
	(*v).vals[key] = mp
	return nil
}

func scanType[T any](t *T) error {
	tp := reflect.TypeOf(t).Elem()
	if err := scanReflect(tp); err != nil {
		return fmt.Errorf("type contains fields incompatible with SHAR variables: %w", err)
	}
	return nil
}

func scanReflect(t reflect.Type) error {
	fmt.Println(t.Name())
	if t.Kind() != reflect.Struct {
		return fmt.Errorf("type %s is not a struct", t.Name())
	}
	for i := 0; i < t.NumField(); i++ {
		fld := t.Field(i)
		switch fld.Type.Kind() {
		case reflect.Int64:
		case reflect.Float64:
		case reflect.Bool:
		case reflect.String:
		case reflect.Struct:
			if err := scanReflect(fld.Type); err != nil {
				return fmt.Errorf("validate struct %s: %w", t.Name(), err) // nolint
			}
		default:
			return fmt.Errorf("field %s (%s) is not of a permitted type", fld.Name, fld.Type.Name())
		}
	}
	return nil
}
