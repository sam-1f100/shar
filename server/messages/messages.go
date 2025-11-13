package messages

const (
	// WorkflowTelemetryTimer is the message subject for triggering telemetry messages from the server.
	WorkflowTelemetryTimer = "WORKFLOW.Message.Telemetry"
)

const (
	// WorkflowTelemetryClientCount is the message subject for workflow client count telemetry.
	WorkflowTelemetryClientCount = "WORKFLOW_TELEMETRY.Client.Count"
	// WorkflowTelemetryLog is the message subject for telemetry logging.
	WorkflowTelemetryLog = "WORKFLOW_TELEMETRY.Log"
)

// WorkflowLogLevel represents a subject suffix for logging levels
type WorkflowLogLevel string

const (
	// LogFatal is the suffix for a fatal error.
	LogFatal WorkflowLogLevel = ".Fatal"
	// LogError is the suffix for an error.
	LogError WorkflowLogLevel = ".Error"
	// LogWarn is the suffix for a warning.
	LogWarn WorkflowLogLevel = ".Warning"
	// LogInfo is the suffix for an information message.
	LogInfo WorkflowLogLevel = ".Info"
	// LogDebug is the suffix for a debug message.
	LogDebug WorkflowLogLevel = ".Debug"
)

// LogLevels provides a way of using an index to select a log level.
var LogLevels = []WorkflowLogLevel{
	LogFatal,
	LogError,
	LogWarn,
	LogInfo,
	LogDebug,
}
