package messages

const (
	// API is the API subject prefix.
	API = "WORKFLOW.Api."
	// APIStoreWorkflow is the store Workflow API subject.
	APIStoreWorkflow = API + "StoreWorkflow"
	// APILaunchProcess is the launch process API subject.
	APILaunchProcess = API + "LaunchProcess"
	// APIListWorkflows is the list workflows API subject.
	APIListWorkflows = API + "ListWorkflows"
	// APIEnsureTaskSubject is the ensure task subject API subject.
	APIEnsureTaskSubject = API + "EnsureTaskSubject"
	// APIListExecution is the list workflow instances API subject.
	APIListExecution = API + "ListExecution"
	// APIListExecutionProcesses is the get processes of a running workflow instance API subject.
	APIListExecutionProcesses = API + "ListExecutionProcesses"
	// APICancelExecution is the cancel an execution API subject.
	APICancelExecution = API + "CancelExecution"
	// APISendMessage is the send workflow message API subject.
	APISendMessage = API + "SendMessage"
	// APICancelProcessInstance is the cancel process instance API message subject.
	APICancelProcessInstance = API + "CancelProcessInstance"
	// APICompleteManualTask is the complete manual task API subject.
	APICompleteManualTask = API + "CompleteManualTask"
	// APICompleteServiceTask is the complete service task API subject.
	APICompleteServiceTask = API + "CompleteServiceTask"
	// APICompleteUserTask is the complete user task API subject.
	APICompleteUserTask = API + "CompleteUserTask"
	// APICompleteSendMessageTask is the complete send message task API subject.
	APICompleteSendMessageTask = API + "CompleteSendMessageTask"
	// APIDeprecateServiceTask is the deprecate service task API subject.
	APIDeprecateServiceTask = API + "DeprecateServiceTask"
	// APIListExecutableProcess is the list executable process API subject.
	APIListExecutableProcess = API + "APIListExecutableProcess"
	// APIListUserTasks is the list user tasks API subject.
	APIListUserTasks = API + "ListUserTasks"
	// APIOpenUserTask is the endpoint for locking a user task and retrieving its specification and state.
	APIOpenUserTask = API + "OpenUserTask"
	// APIGetUserTask is the get user task API subject.
	APIGetUserTask = API + "GetUserTask"
	// APIGetTaskSpecVersions is the get task versions API subject.
	APIGetTaskSpecVersions = API + "GetTaskSpecVersions"
	// APIHandleWorkflowError is the handle workflow error API subject.
	APIHandleWorkflowError = API + "HandleWorkflowError"
	// APIHandleWorkflowFatalError is the handle workflow fatal error API subject.
	APIHandleWorkflowFatalError = API + "HandleWorkflowFatalError"
	// APIRegisterTask registers a task with SHAR and returns the id.  If the task already exists then the ID is returned of the existing task.
	APIRegisterTask = API + "RegisterTask"
	// APIGetProcessInstanceStatus is the get process instance status API subject.
	APIGetProcessInstanceStatus = API + "GetProcessInstanceStatus"
	// APIGetTaskSpec is the get task spec API message subject.
	APIGetTaskSpec = API + "GetTaskSpec"
	// APIGetWorkflowVersions is the get workflow versions API message subject.
	APIGetWorkflowVersions = API + "StreamWorkflowVersions"
	// APIGetWorkflow is the get workflow API message subject.
	APIGetWorkflow = API + "GetWorkflow"
	// APIGetProcessHistory is the get process history API message subject.
	APIGetProcessHistory = API + "GetProcessHistory"
	// APIGetProcessInstanceHeaders is the get process instance headers API message subject.
	APIGetProcessInstanceHeaders = API + "GetProcessInstanceHeaders"
	// APIDisableWorkflow is the disable workflow API message subject.
	APIDisableWorkflow = API + "APIDisableWorkflow"
	// APIEnableWorkflow is the enable workflow API message subject.
	APIEnableWorkflow = API + "APIEnableWorkflow"
	// APIPauseServiceTask is the pause service task API message subject.
	APIPauseServiceTask = API + "APIPauseServiceTask"
	// APIResumeServiceTask is the resume service task API message subject.
	APIResumeServiceTask = API + "APIResumeServiceTask"
	// APIGetVersionInfo is the get server version information API message subject.
	APIGetVersionInfo = API + "GetVersionInfo"
	// APIGetTaskSpecUsage is the get task spec usage API message subject.
	APIGetTaskSpecUsage = API + "GetTaskSpecUsage"
	// APIListTaskSpecUIDs is the list task spec UIDs API message subject.
	APIListTaskSpecUIDs = API + "ListTaskSpecUIDs"
	//APIGetFatalErrors gets fatal errors given a key prefix to search against
	APIGetFatalErrors = API + "GetFatalErrors"
	// APIHeartbeat // is the heartbeat API message subject.
	APIHeartbeat = API + "Heartbeat"
	// APILog // is the client logging message subject.
	APILog = API + "Log"
	// APIListNamespaces is the list namespaces API message subject.
	APIListNamespaces = API + "ListNamespaces"
	// APIPruneWorkflowVersions is the prune workflow versions API message subject.
	APIPruneWorkflowVersions = API + "PruneWorkflowVersions"
	// APIGetJob is the get job API subject.
	APIGetJob = API + "GetJob"
	// APIResolveWorkflow is the resolve workflow API subject.
	APIResolveWorkflow = API + "ResolveWorkflow"
	// APIGetCompensationInputVariables is the get compensation input variables message subject.
	APIGetCompensationInputVariables = API + "GetCompensationInputVariables"
	// APIGetCompensationOutputVariables is the get compensation output variables message subject.
	APIGetCompensationOutputVariables = API + "GetCompensationOutputVariables"
	// APIRetry attempts to execute a previously failed activity again
	APIRetry = API + "Retry"
	// ApiSaveUserTask represents the constant for saving user task state.
	ApiSaveUserTask = API + "SaveUserTask"
)
