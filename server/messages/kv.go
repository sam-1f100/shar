package messages

var (
	// KvJob is the name of the key value store that holds workflow jobs.
	KvJob = "WORKFLOW_JOB"
	// KvVersion is the name of the key value store that holds an ordered list of workflow version IDs for a given workflow
	KvVersion = "WORKFLOW_VERSION"
	// KvDefinition is the name of the key value store that holds the state machine definition for workflows
	KvDefinition = "WORKFLOW_DEF"
	// KvTelemetry is the name of the key value store that holds open workflow telemetry spans until they are completed.
	KvTelemetry = "WORKFLOW_TELEM"
	// KvInstance is the name of the key value store that holds workflow instance information.
	KvInstance = "WORKFLOW_INSTANCE"
	// KvExecution is the name of the key value store that holds execution information.
	KvExecution = "WORKFLOW_EXECUTION"
	// KvUserTask is the name of the key value store that holds active user tasks.
	KvUserTask = "WORKFLOW_USERTASK"
	// KvOwnerName is the name of the key value store that holds owner names for owner IDs
	KvOwnerName = "WORKFLOW_OWNERNAME"
	// KvOwnerID is the name of the key value store that holds owner IDs for owner names.
	KvOwnerID = "WORKFLOW_OWNERID"
	// KvClientTaskID is the name of the key value store that holds the unique ID used by clients to subscribe to service task messages.
	KvClientTaskID = "WORKFLOW_CLIENTTASK"
	// KvProcessInstance is the name of the key value store holding process instances.
	KvProcessInstance = "WORKFLOW_PROCESS"
	// KvGateway is the name of the key value store holding gateway instances.
	KvGateway = "WORKFLOW_GATEWAY"
	// KvLock is the name of the key value store holding locks.
	KvLock = "WORKFLOW_GENLCK"
	// KvMessageTypes is the name of the key value store containing known message types.
	KvMessageTypes = "WORKFLOW_MSGTYPES"
	// KvTaskSpecVersions is the name of the key value store holding task specification versions.
	KvTaskSpecVersions = "WORKFLOW_TSPECVER"
	// KvTaskSpec is the name of the key value store holding task specification.
	KvTaskSpec = "WORKFLOW_TSKSPEC"
	// KvProcess is the name of the key value store mapping process names to workflow names.
	KvProcess = "WORKFLOW_PROCESS_MAPPING"
	// KvMessages is the name of the key value store containing messages.
	KvMessages = "WORKFLOW_MESSAGES"
	// KvClients is the name of the key value store containing connected clients.
	KvClients = "WORKFLOW_CLIENTS"
	// KvFatalError is the name of the key value store containing fatal errs.
	KvFatalError = "WORKFLOW_FATAL_ERROR"
	// KvUserTaskState represents the state of a user task within a workflow.
	KvUserTaskState = "WORKFLOW_TASK_STATE"
	// KvWorkflowHistory is the key value containing history
	KvWorkflowHistory = "WORKFLOW_HISTORY"
	// KvDepends is the key value containing workflow dependencies
	KvDepends = "WORKFLOW_DEPENDS"
	// KvLiveSharServerInstances is the key value containing current, live shar server instances
	KvLiveSharServerInstances = "LIVE_SHAR_SERVER_INSTANCES"
)
