package flag

import (
	"fmt"
	"reflect"
	"strings"
	"time"
)

const (
	// CorrelationKey is the flag name for the correlation key for a BPMN message.
	CorrelationKey = "correlationKey"
	// Server is the fhe flag name for the server address.
	Server = "server"
	// LogLevel is the flag name for the logging level.
	LogLevel = "loglevel"
	// Vars is the flag name for variables passed to the workflow engine.
	Vars = "vars"
	// VarsShort is the flag name for variables passed to the workflow engine.
	VarsShort = "v"
	// CorrelationKeyShort is the short flag name for the correlation key for a BPMN message.
	CorrelationKeyShort = "k"
	// ServerShort is the the short flag name for the server address.
	ServerShort = "s"
	// LogLevelShort is the short flag name for the logging level.
	LogLevelShort = "l"
	// DebugTrace is the short flag name for the trace switch.
	DebugTrace = "debug"
	// DebugTraceShort is the short flag name for the trace switch.
	DebugTraceShort = "d"
	// JsonOutput is the flag name for machine-readable json responses.
	JsonOutput = "json"
	// JsonOutputShort is the short flag name for machine-readable json responses.
	JsonOutputShort = "j"
	// Namespace if the flag name for namespace.
	Namespace = "namespace"
	// NamespaceShort is the short flag name for the namespace.
	NamespaceShort = "n"
	// Filter specifies field filters when listening to a message stream
	Filter = "filter"
	// FilterShort short form for Filter
	FilterShort = "f"
)

// Set is the set of flags associated with the CLI.
type Set struct {
	Server         string
	LogLevel       string
	CorrelationKey string
	DebugTrace     bool
	Vars           []string
	Json           bool
	Namespace      string
	FilterFields   FilterFields
	Ago            time.Duration
}

// Value contains the values of the SHAR CLI flags.
var Value Set

// FilterFields are the set of fields that are filterable on
type FilterFields struct {
	ProcessInstanceId string
	ExecutionId       string
	ProcessId         string
	WorkflowId        string
	ElementId         string
	ElementType       string
	//UnixTimeNano      int64
}

// Enabled determines if the filter is enabled
func (ff *FilterFields) Enabled() bool {
	if ff.ProcessId != "" || ff.ProcessInstanceId != "" || ff.ExecutionId != "" || ff.WorkflowId != "" || ff.ElementId != "" || ff.ElementType != "" /*|| ff.UnixTimeNano != 0 */ {
		return true
	}
	return false
}

// String string val of filter fields
func (ff *FilterFields) String() string {
	return fmt.Sprintf("%#v", ff)
}

// Set parses the filterFields syntax
func (ff *FilterFields) Set(filterFields string) error {
	fieldValuePairs := strings.Split(filterFields, ",")

	badlyFormattedFieldValues := make([]string, 0, len(fieldValuePairs))
	fieldsFailedSetting := make([]string, 0, len(fieldValuePairs))

	for _, fieldValuePair := range fieldValuePairs {
		fieldValPair := strings.Split(fieldValuePair, "=")
		if len(fieldValPair) != 2 {
			badlyFormattedFieldValues = append(badlyFormattedFieldValues, fieldValuePair)
			continue
		}

		err := trySettingField(ff, fieldValPair[0], fieldValPair[1])
		if err != nil {
			fieldsFailedSetting = append(fieldsFailedSetting, err.Error())
			continue
		}

	}

	if len(badlyFormattedFieldValues) > 0 {
		return fmt.Errorf("invalid format filter fields: %s", strings.Join(badlyFormattedFieldValues, ","))
	}

	if len(fieldsFailedSetting) > 0 {
		return fmt.Errorf("setting fields: %s", strings.Join(fieldsFailedSetting, ","))
	}

	return nil
}

func trySettingField(ff *FilterFields, fieldName string, fieldValue string) error {
	v := reflect.ValueOf(ff).Elem()
	field := v.FieldByName(fieldName)

	if !field.IsValid() || !field.CanSet() {
		return fmt.Errorf("invalid or unsettable field")
	}

	newValue := reflect.ValueOf(fieldValue)

	// Try direct assignment first
	if newValue.Type().AssignableTo(field.Type()) {
		field.Set(newValue)
		return nil
	}

	// Try conversion
	if newValue.Type().ConvertibleTo(field.Type()) {
		field.Set(newValue.Convert(field.Type()))
		return nil
	}

	return fmt.Errorf("cannot assign %s=%s or convert %v to %v", fieldName, fieldValue, newValue.Type(), field.Type())
}

// Type is the type of the filter field
func (ff *FilterFields) Type() string {
	return "FilterFields"
}
