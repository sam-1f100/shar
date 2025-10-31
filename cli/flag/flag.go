package flag

import (
	"fmt"
	"strings"
	"time"

	"golang.org/x/exp/maps"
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
	// Version is the flag name for the version command.
	Version = "version"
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
	// Raw is the flag name for printing the raw, non cut down json data.
	Raw = "raw"
	// RawShort is the shortform flag name for raw.
	RawShort = "r"
	// Namespace if the flag name for namespace.
	Namespace = "namespace"
	// NamespaceShort is the short flag name for the namespace.
	NamespaceShort = "n"
	// Filter specifies field filters when listening to a message stream
	Filter = "filter"
	// FilterShort short form for Filter
	FilterShort = "f"
)

const (
	// STATE workflow state stream type
	STATE = "state"
	// API stream type
	API = "api"
	// SYSTEM stream type
	SYSTEM = "system"
)

var validEnabledStreams = map[string]struct{}{STATE: {}, API: {}, SYSTEM: {}}

// EnabledStreamTypes stores what types of stream are viewable
type EnabledStreamTypes struct {
	enabled map[string]struct{}
}

// APIEnabled is the API stream type enabled
func (est *EnabledStreamTypes) APIEnabled() bool {
	_, ok := est.enabled[API]
	return ok
}

// StateEnabled is the STATE stream type enabled
func (est *EnabledStreamTypes) StateEnabled() bool {
	_, ok := est.enabled[STATE]
	return ok
}

// Set a pflagValue
func (est *EnabledStreamTypes) Set(value string) error {
	est.enabled = map[string]struct{}{}

	streamsToEnable := strings.Split(value, ",")

	var invalidStreams []string
	for _, streamToEnable := range streamsToEnable {
		_, ok := validEnabledStreams[streamToEnable]
		if !ok {
			invalidStreams = append(invalidStreams, streamToEnable)
		} else {
			est.enabled[streamToEnable] = struct{}{}
		}
	}
	if len(invalidStreams) > 0 {
		return fmt.Errorf("invalid streams to enable: '%v'", strings.Join(invalidStreams, "','"))
	}

	return nil
}

func (est *EnabledStreamTypes) String() string {
	return strings.Join(maps.Keys(est.enabled), ",")
}

// Type of a pflag value
func (est *EnabledStreamTypes) Type() string {
	return "EnabledStreamTypes"
}

// Set is the set of flags associated with the CLI.
type Set struct {
	Server             string
	LogLevel           string
	CorrelationKey     string
	DebugTrace         bool
	Vars               []string
	Json               bool
	Raw                bool
	Namespace          string
	Filter             string
	Version            bool
	Ago                time.Duration
	EnabledStreamTypes EnabledStreamTypes
}

// Value contains the values of the SHAR CLI flags.
var Value Set
