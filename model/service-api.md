### Shar

| name | request | response | description |
|------|---------|----------|------------ |
| StoreWorkflow | StoreWorkflowRequest | StoreWorkflowResponse |  StoreWorkflow persists the bpmn model into shar |
| CancelProcessInstance | CancelProcessInstanceRequest | CancelProcessInstanceResponse |  CancelProcessInstance cancels the process instance given the process instance id |
| LaunchProcess | LaunchWorkflowRequest | LaunchWorkflowResponse |  LaunchProcess launches a new instance of the given process id with the given vars and headers |
| ListWorkflows | ListWorkflowsRequest | ListWorkflowsResponse |  ListWorkflows lists all bpmn workflows that have been stored in SHAR |
| ListExecutionProcesses | ListExecutionProcessesRequest | ListExecutionProcessesResponse |  ListExecutionProcesses lists all process instance ids associated with the given execution id |
| ListExecution | ListExecutionRequest | ListExecutionResponse |  ListExecution lists all currently running executions in SHAR for the given workflow name |
| SendMessage | SendMessageRequest | SendMessageResponse |  SendMessage will send a message for a given message name and correlation id. If correlation id is not supplied, it will look for a process id that is startable by message name and launch it. |
| CompleteManualTask | CompleteManualTaskRequest | CompleteManualTaskResponse |  CompleteManualTask completes a manual task for a given tracking id with the supplied vars |
| CompleteServiceTask | CompleteServiceTaskRequest | CompleteServiceTaskResponse |  CompleteServiceTask completes a service task for a given tracking id with the supplied vars |
| ListUserTasks | ListUserTasksRequest | ListUserTasksResponse |  ListUserTasks lists user tasks for the given owner and group |
| OpenUserTask | OpenUserTaskRequest | OpenUserTaskResponse |  OpenUserTask opens a user task |
| SaveUserTask | SaveUserTaskRequest | SaveUserTaskResponse |  SaveUserTask saves a user task with the given vars |
| AbandonUserTask | AbandonUserTaskRequest | AbandonUserTaskResponse |  AbandonUserTask |
| CompleteUserTask | CompleteUserTaskRequest | CompleteUserTaskResponse |  CompleteUserTask completes the user task with the provided id |
| GetUserTask | GetUserTaskRequest | GetUserTaskResponse |  GetUserTask retrieves the user task with the given owner and tracking id |
| HandleWorkflowError | HandleWorkflowErrorRequest | HandleWorkflowErrorResponse |  HandleWorkflowError invokes bpmn error paths for a given task |
| HandleWorkflowFatalError | HandleWorkflowFatalErrorRequest | HandleWorkflowFatalErrorResponse |  HandleWorkflowFatalError triggers fatal error handling mechanisms for service tasks |
| CompleteSendMessageTask | CompleteSendMessageRequest | CompleteSendMessageResponse |  CompleteSendMessageTask accepts message send completion events from the client |
| GetWorkflowVersions | GetWorkflowVersionsRequest | GetWorkflowVersionsResponse |  GetWorkflowVersions retrieves workflow versions for the supplied bpmn workflow name |
| GetWorkflow | GetWorkflowRequest | GetWorkflowResponse |  GetWorkflow gets a workflow given its uuid |
| GetProcessInstanceStatus | GetProcessInstanceStatusRequest | GetProcessInstanceStatusResponse |  GetProcessInstanceStatus retrieves the currently executing element of the given process instance id |
| GetProcessHistory | GetProcessHistoryRequest | GetProcessHistoryResponse |  GetProcessHistory retrieves the element execution history of the given process instance id |
| GetVersionInfo | GetVersionInfoRequest | GetVersionInfoResponse |  GetVersionInfo gets version info of the server and minimum compatible client version |
| RegisterTask | RegisterTaskRequest | RegisterTaskResponse |  RegisterTask validates and register a service task specification |
| GetTaskSpec | GetTaskSpecRequest | GetTaskSpecResponse |  GetTaskSpec retrieves a task spec given the service task uid |
| DeprecateServiceTask | DeprecateServiceTaskRequest | DeprecateServiceTaskResponse |  DeprecateServiceTask deprecates a service task for the provided name given it is not part of an executing workflow/process instance |
| GetTaskSpecVersions | GetTaskSpecVersionsRequest | GetTaskSpecVersionsResponse |  GetTaskSpecVersions gets the versions of a service task of the given name |
| GetTaskSpecUsage | GetTaskSpecUsageRequest | GetTaskSpecUsageResponse |  GetTaskSpecUsage returns the process ids (and their workflow names) that reference the given service task uids |
| ListTaskSpecUIDs | ListTaskSpecUIDsRequest | ListTaskSpecUIDsResponse |  ListTaskSpecUIDs lists (optionally including deprecated) service tasks defined in SHAR |
| Heartbeat | HeartbeatRequest | HeartbeatResponse |  Heartbeat receives pings from SHAR clients for use with client telemetry metrics |
| Log | LogRequest | LogResponse |  Log publishes a message to the log subject |
| GetJob | GetJobRequest | GetJobResponse |  GetJob retreives a job by the provided job id |
| ResolveWorkflow | ResolveWorkflowRequest | ResolveWorkflowResponse |  ResolveWorkflow populates service task uids into the given processes service task elements |
| RetryActivity | RetryActivityRequest | RetryActivityResponse |  RetryActivity will retry a fatally errored service task of the provided process instance id with the given element id and vars. If the optional priorElementId is provided, the process will be retried from that element |
| DisableWorkflow | DisableWorkflowRequest | DisableWorkflowResponse |  DisableWorkflow will disable a workflow of the given name and prevent its processes from being launched |
| EnableWorkflow | EnableWorkflowRequest | EnableWorkflowResponse |  EnableWorkflow will re-enable the workflow of the given name |
| PauseServiceTask | PauseServiceTaskRequest | PauseServiceTaskResponse |  |
| ResumeServiceTask | ResumeServiceTaskRequest | ResumeServiceTaskResponse |  |
### StoreWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflow | Workflow | Workflow describes the bpmn processes |  -  |
| partition | string | Partition isolates this workflow from others within a namespace of the same name |   |
### Workflow

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name defines the common name that describes the workflow. |   |
| process | map[string]Process | Process is a map of process names to workflow state machines. |  -  |
| messages | Element | Messages define the messages that can be sent by the workflow. |  -  |
| errors | Error | Errors define the errors used by the workflow. |  -  |
| gzipSource | bytes | Source for round tripping. |   |
| collaboration | Collaboration | Collaboration between processes. |  -  |
| messageReceivers | map[string]MessageReceivers | are the activity ids that receive a given message. |  -  |
| autoLaunchHeaders | bytes | AutoLaunchHeaders contains any headers added to processes that are launched non-interactively. |   |
| expressionLanguage | string | ExpressionLanguage defines the default expression language for this workflow. |   |
| partition | string | Partition that isolates workflows with the same name from each other within a namespace |   |
### Process

| name | type | description | validation |
|------|------|-------------|------------|
| elements | Element | Elements describes each state in the state machine. |  -  |
| Id | string | Id - the id of the process . |   |
| metadata | Metadata | Metadata created by SHAR to describe process behavior. |  -  |
| subProcess | bool | SubProcess flag identifies sub-processes and prevents direct launch. |   |
| executable | bool | Executable flag indicates that this process can be started by the engine. |   |
### Element

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - the unique identifier for the workflow state machine element. |   |
| name | string | Name - the name of the state machine element. |   |
| type | string | Type - the type of state machine element |   |
| documentation | string | Documentation - any documentation describing the state machine element. |   |
| execute | string | Execute - describes the execution parameter,  This is used for different purposes depending on the type. |   |
| outbound | Targets | Outbound - a number of possible transitions to other state machine state elements.s |  -  |
| compensateWith | string | CompensateWith defines the element used for compensation. |   |
| msg | string | TODO: Document |   |
| candidates | string | Candidates - used for user related state machine types to define users that may complete the task. |   |
| candidateGroups | string | CandidateGroups - used for user related state machine types to define groups that may complete a task. |   |
| errors | CatchError | Errors - a number of catchable errors for this state machine element. |  -  |
| error | Error | Error - an error that may be thrown. |  -  |
| inputTransform | map[string]string | InputTransform - a transformation to perform between variable names when calling a state machine task. |   |
| outputTransform | map[string]string | OutputTransform - a transformation to perform between variable names when exiting a state machine task. |   |
| timer | WorkflowTimerDefinition | Timer - a time to wait before execution for timer tasks. |  -  |
| boundaryTimer | Timer | BoundaryTimer - a number of timed transitions between this and another state. |  -  |
| gateway | GatewaySpec | GatewaySpec - if this element is a gateway, this contains the type specification for it. |  -  |
| iteration | Iteration | Iteration - gives any instructions for multi instance execution. |  -  |
| version | string | Version - provides version information about a resource such as a task. |   |
| retryBehaviour | DefaultTaskRetry | RetryBehaviour - the style and type of retry associated with a service task. |  -  |
| isForCompensation | bool | IsForCompensation - this element is used for compensation activities. |   |
| withinGateways | map[string]string | WithinGateways contains the convergentGateway element Ids that this particular element is on a branch of |   |
| serviceTaskSetName | string | ServiceTaskSetName is the unique identifier for a particular service task set |   |
| callBehavior | CallBehavior | CallBehavior specifies behaviours of a call |  -  |
### Targets

| name | type | description | validation |
|------|------|-------------|------------|
| target | Target | Target - the target for a state transition. |  -  |
| defaultTarget | int64 | DefaultTarget - the ordinal for a default target. |   |
### Target

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id for the transition. |   |
| conditions | string | Conditions -to apply to the transition specified as Expr. |   |
| target | string | Target ID for the transition. |   |
### CatchError

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - the unique id. |   |
| errorId | string | Id - the id of the error. |   |
| target | string | Target ID for the transition. |   |
| outputTransform | map[string]string | OutputTransform - The transformation to apply to variables during the transition. |   |
### Error

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - the unique id for the error. |   |
| name | string | Name - the error unique name. |   |
| code | string | Code - the unique code for the error. |   |
### WorkflowTimerDefinition

| name | type | description | validation |
|------|------|-------------|------------|
| type | WorkflowTimerType | Type - whether the workflow timer is relative or absolute. |  enum  |
| value | int64 | Value - the time parameter. |   |
| repeat | int64 | Repeat - the repeat interval for the timer. |   |
| dropEvents | bool | DropEvents - unused. |   |
### WorkflowTimerType (Enum)

| name | value | description |
|------|------|-------------|
| duration | 0 | Duration - a relative timer |
| fixed | 1 | Fixed - an absolute timer |
### Timer

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - the unique identifier for the timer. |   |
| duration | string | Duration - the duration of the timer. |   |
| target | string | Target - state machine element ID to transition to. |   |
| outputTransform | map[string]string | OutputTransform - The transformation to apply to variables during the transition. |   |
### GatewaySpec

| name | type | description | validation |
|------|------|-------------|------------|
| type | GatewayType |  |  enum  |
| direction | GatewayDirection |  |  enum  |
| reciprocalId | string |  |   |
| fixedExpectations | string |  |   |
### GatewayType (Enum)

| name | value | description |
|------|------|-------------|
| exclusive | 0 | Exclusive - When splitting, it routes the sequence flow to exactly one of the outgoing branches. When merging, it awaits one incoming branch to complete before triggering the outgoing flow. |
| inclusive | 1 | Inclusive - When splitting, one or more branches are activated. All active incoming branches must complete before merging. |
| parallel | 2 | Parralel - When used to split the sequence flow, all outgoing branches are activated simultaneously. When merging parallel branches it waits for all incoming branches to complete before triggering the outgoing flow. |
### GatewayDirection (Enum)

| name | value | description |
|------|------|-------------|
| divergent | 0 |  |
| convergent | 1 |  |
### Iteration

| name | type | description | validation |
|------|------|-------------|------------|
| collection | string |  |   |
| iterator | string |  |   |
| collateAs | string |  |   |
| collateFrom | string |  |   |
| until | string |  |   |
| execute | ThreadingType |  |  enum  |
### ThreadingType (Enum)

| name | value | description |
|------|------|-------------|
| Sequential | 0 |  |
| Parallel | 2 |  |
### DefaultTaskRetry

| name | type | description | validation |
|------|------|-------------|------------|
| number | uint32 | Retry - the recommended number of retries for the task. | arbitrary positive integer |
| strategy | RetryStrategy | Strategy for retrying the task. |  enum  |
| initMilli | int64 | InitMilli - initial backoff delay for Static, Linear, Incremental. | positive int |
| intervalMilli | int64 | IntervalMilli - delay interval (Linear) amount to add each attempt (Incremental). | positive int |
| maxMilli | int64 | MaxMilli - delay ceiling (Static, Linear, Incremental). | positive int |
| defaultExceeded | DefaultRetryExceededBehaviour | DefaultExceeded - specifies what to do by default when the attempts have been exhausted.  This only specifies the strategy, and doesn't contain runtime parameters. |  -  |
### RetryStrategy (Enum)

| name | value | description |
|------|------|-------------|
| Linear | 0 | Retry at regular intervals. |
| Exponential | 1 | Retry at increasingly large intervals. |
### DefaultRetryExceededBehaviour

| name | type | description | validation |
|------|------|-------------|------------|
| action | RetryErrorAction | Action to take when retries are exceeded. |  enum  |
| variable | string | Variable - name of variable to set for the SetVariableValue action. | shar-variable |
| variableType | string | VariableType - type of the variable for the SetVariableValue action. | "string", "int", "float", "bool" |
| variableValue | string | Variable value to set for the SetVariableValue action. | arbitrary string representation of a valid value for variableType |
| errorCode | string | ErrorCode for the ThrowWorkflowError action. | a valid workflow error code for the task. |
### RetryErrorAction (Enum)

| name | value | description |
|------|------|-------------|
| PauseWorkflow | 0 | PauseWorkflow - exhausting retries will pause the workflow and send a shar operational message. |
| ThrowWorkflowError | 1 | ThrowWorkflowError - throw a workflow error. |
| SetVariableValue | 2 | SetVariableValue - set a workflow variable value. |
| FailWorkflow | 3 | FailWorkflow - exhausting retries will fail the workflow. |
### CallBehavior

| name | type | description | validation |
|------|------|-------------|------------|
| sendAllParentVariables | bool | SendAllParentVariables specifies that parent variables should be sent as-is. |   |
| returnAllChildVariables | bool | ReturnAllChildVariables specifies that child variables should be returned as-is. |   |
### Metadata

| name | type | description | validation |
|------|------|-------------|------------|
| timedStart | bool | Workflow contains timed start activities that can trigger a process. |   |
### Collaboration

| name | type | description | validation |
|------|------|-------------|------------|
| participant | Participant | Participant in a collaboration. |  -  |
| messageFlow | MessageFlow | MessageFlow describes the collaboration message participants. |  -  |
### Participant

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - participation ID. |   |
| processId | string | ProcessId of the participating process. |   |
### MessageFlow

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id for the message flow. |   |
| sender | string | Source of the message. |   |
| recipient | string | Recipient of the message. |   |
### MessageReceivers

| name | type | description | validation |
|------|------|-------------|------------|
| messageReceiver | MessageReceiver | s are the elements receiving/referencing a message. They could be start events or intermediate catch events. |  -  |
| associatedWorkflowName | string |  |   |
### MessageReceiver

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
| processIdToStart | string |  |   |
### StoreWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
| WorkflowId | string | WorkflowId the id of the workflow |   |
### CancelProcessInstanceRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
| state | CancellationState |  |  enum  |
| error | Error |  |  -  |
### CancellationState (Enum)

| name | value | description |
|------|------|-------------|
| executing | 0 | CancellationState_executing - the state machine is executing. |
| completed | 1 | CancellationState_completed - the state machine has completed successfully. |
| terminated | 2 | CancellationState_terminated - the state machine instance was terminated. |
| errored | 3 | CancellationState_errored - an error occurred during state machine execution. |
| obsolete | 4 | CancellationState_obsolete - this state is obsolete due to an alternate flow. |
| compensating | 5 | CancellationState_compensating - this state is currently compensating. |
### CancelProcessInstanceResponse

| name | type | description | validation |
|------|------|-------------|------------|
### LaunchWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| processId | string |  |   |
| vars | bytes |  |   |
| headers | bytes |  |   |
| partition | string |  |   |
### LaunchWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
| executionId | string |  |   |
| workflowId | string |  |   |
### ListWorkflowsRequest

| name | type | description | validation |
|------|------|-------------|------------|
| Partition | string | name to list workflows for |   |
### ListWorkflowsResponse

| name | type | description | validation |
|------|------|-------------|------------|
| result | ListWorkflowResponse |  |  -  |
### ListWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
| name | string |  |   |
| version | int32 |  |   |
### ListExecutionProcessesRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### ListExecutionProcessesResponse

| name | type | description | validation |
|------|------|-------------|------------|
| processInstanceId | string | ProcessInstance - process instances belonging to this execution. |   |
### ListExecutionRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflowName | string |  |   |
| partition | string |  |   |
### ListExecutionResponse

| name | type | description | validation |
|------|------|-------------|------------|
| result | ListExecutionItem |  |  -  |
### ListExecutionItem

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
| version | string |  |   |
### SendMessageRequest

| name | type | description | validation |
|------|------|-------------|------------|
| name | string |  |   |
| correlationKey | string |  |   |
| vars | bytes |  |   |
| partition | string |  |   |
### SendMessageResponse

| name | type | description | validation |
|------|------|-------------|------------|
| executionId | string |  |   |
| workflowId | string |  |   |
### CompleteManualTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| trackingId | string |  |   |
| vars | bytes |  |   |
### CompleteManualTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### CompleteServiceTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| trackingId | string |  |   |
| vars | bytes |  |   |
| compensating | bool |  |   |
### CompleteServiceTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### ListUserTasksRequest

| name | type | description | validation |
|------|------|-------------|------------|
| owner | string |  |   |
| group | string |  |   |
### ListUserTasksResponse

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
| specUid | string |  |   |
| state | bytes |  |   |
| lockedBy | string |  |   |
### OpenUserTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### OpenUserTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
| state | bytes |  |   |
### SaveUserTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
| vars | bytes |  |   |
| overwrite | bool |  |   |
### SaveUserTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### AbandonUserTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
### AbandonUserTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### CompleteUserTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| Id | string |  |   |
### CompleteUserTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### GetUserTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| owner | string |  |   |
| trackingId | string |  |   |
### GetUserTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
| trackingId | string |  |   |
| owner | string |  |   |
| description | string |  |   |
| name | string |  |   |
| vars | bytes |  |   |
### HandleWorkflowErrorRequest

| name | type | description | validation |
|------|------|-------------|------------|
| trackingId | string |  |   |
| errorCode | string |  |   |
| message | string |  |   |
| vars | bytes |  |   |
| source | WorkflowErrorSource |  |  enum  |
### WorkflowErrorSource (Enum)

| name | value | description |
|------|------|-------------|
| processJob | 0 |  |
| retryFramework | 1 |  |
### HandleWorkflowErrorResponse

| name | type | description | validation |
|------|------|-------------|------------|
| handled | bool |  |   |
### HandleWorkflowFatalErrorRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflowState | WorkflowState |  |  -  |
| message | string |  |   |
| handlingStrategy | HandlingStrategy |  |  enum  |
### WorkflowState

| name | type | description | validation |
|------|------|-------------|------------|
| workflowId | string | WorkflowId - the ID of the workflow version that provides the template for execution. |   |
| executionId | string | executionId - The id of the Execution this workflow state is for |   |
| elementId | string | ElementId - the currently executing element withing the workflow state machine. |   |
| elementType | string | ElementType - the currently executing element type, cached here to reduce lookups. |   |
| id | string | Id - a stack of IDs that descibe the state and its parents up to the original execution ID. |   |
| executeVersion | string | ExecuteVersion specifies a particular version to execute. |   |
| execute | string | Execute - additional information required to execute depending on the element type. |   |
| state | CancellationState | State - the current execution state of the state machine. |  enum  |
| condition | string | Condition - a message condition that needs to be fulfilled before proceeding. |   |
| unixTimeNano | int64 | UnixTimeNano - the time this state was observed. |   |
| vars | bytes | Vars - A go binary encoded map[string]interface{} of variables. |   |
| owners | string | Owners - a list of user owners for this state that may be responsible for completing tasks |   |
| groups | string | Groups - a list of user groups for this state that may be responsible for completing tasks |   |
| error | Error | Error - an error being carried by the state if it has faulted. |  -  |
| timer | WorkflowTimer | Timer - a time needed to transition to the next state. |  -  |
| workflowName | string | WorkflowName - partitioned name of this workflow to avoid lookups. |   |
| processId | string | ProcessId - id of this process to avoid lookups. |   |
| processInstanceId | string | ProcessInstanceId - the unique ID for the process instance. |   |
| traversedGatewayPaths | map[string]TraversedGatewayPath | traversedGatewayPaths - each entry is keyed by a convergent gateway id and the value represents one path leading into this convergent gateway id. Each entry represents an inbound path into a convergent gateway |  -  |
| gatewayInstancePaths | map[string]GatewayPaths | gatewayInstancePaths - each entry is keyed by a gateway instance id and the value are all paths for the gateway instance |  -  |
| traceParent | string | TraceContext holds an OTEL trace context. |   |
| compensation | Compensation | Compensation holds compensation state parameters. |  -  |
| elementName | string | ElementName - the human readable name of this element |   |
| previousActivity | string | PreviousActivity - the ID of the last activity |   |
| previousElement | string | PreviousElement - the ID of the last element. |   |
| isCompensable | bool | IsCompensable - Can this state's activity be compensated |   |
| partition | string | Partition - the partition this particular workflow belongs to |   |
### WorkflowTimer

| name | type | description | validation |
|------|------|-------------|------------|
| lastFired | int64 | LastFired - the time in UNIX nanoseconds since the timer was last executed. |   |
| count | int64 | Count - the number of times the timer has fired. |   |
### TraversedGatewayPath

| name | type | description | validation |
|------|------|-------------|------------|
| convergentGatewayElementId | string | convergentGatewayElementId is the gateway elementId this path will eventually arrive at |   |
| gatewayInstanceId | string | gatewayInstanceId for the gateway this path belongs to |   |
| pathId | string | pathId is the unique id of this particular path and is the flowId from bpmn |   |
### GatewayPaths

| name | type | description | validation |
|------|------|-------------|------------|
| expectedPaths | string | ExpectedPaths - a list of paths that compose a gatew's expectaions |   |
### Compensation

| name | type | description | validation |
|------|------|-------------|------------|
| step | int64 | Step is the currently executing step in a compensation plan |   |
| totalSteps | int64 | TotalSteps is the total number of steps in the compensation plan. |   |
| forTrackingId | string | ForTrackingId is the trackingID of the job being compensated. |   |
### HandlingStrategy (Enum)

| name | value | description |
|------|------|-------------|
| Pause | 0 |  |
| TearDown | 1 |  |
### HandleWorkflowFatalErrorResponse

| name | type | description | validation |
|------|------|-------------|------------|
| handled | bool |  |   |
### CompleteSendMessageRequest

| name | type | description | validation |
|------|------|-------------|------------|
| trackingId | string |  |   |
| vars | bytes |  |   |
### CompleteSendMessageResponse

| name | type | description | validation |
|------|------|-------------|------------|
### GetWorkflowVersionsRequest

| name | type | description | validation |
|------|------|-------------|------------|
| name | string |  |   |
| partition | string |  |   |
### GetWorkflowVersionsResponse

| name | type | description | validation |
|------|------|-------------|------------|
| versions | WorkflowVersions |  |  -  |
### WorkflowVersions

| name | type | description | validation |
|------|------|-------------|------------|
| version | WorkflowVersion | WorkflowVersion - a single version of a workflow |  -  |
| isExecutionDisabled | bool | isExecutionDisabled - whether this workflow is allowed to be executed |   |
### WorkflowVersion

| name | type | description | validation |
|------|------|-------------|------------|
| id | string | Id - the launch ID for the workflow. |   |
| sha256 | bytes | Sha256 - the hash of the workflow configuration. |   |
| number | int32 | Number - the version number of the workflow |   |
### GetWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### GetWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
| definition | Workflow |  |  -  |
### GetProcessInstanceStatusRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### GetProcessInstanceStatusResponse

| name | type | description | validation |
|------|------|-------------|------------|
### GetProcessHistoryRequest

| name | type | description | validation |
|------|------|-------------|------------|
| Id | string |  |   |
### GetProcessHistoryResponse

| name | type | description | validation |
|------|------|-------------|------------|
| entry | ProcessHistoryEntry |  |  -  |
### ProcessHistoryEntry

| name | type | description | validation |
|------|------|-------------|------------|
| itemType | ProcessHistoryType |  |  enum  |
| workflowState | WorkflowState |  |  -  |
| compensating | bool |  |   |
### ProcessHistoryType (Enum)

| name | value | description |
|------|------|-------------|
| processExecute | 0 |  |
| activityExecute | 1 |  |
| activityComplete | 2 |  |
| processSpawnSync | 3 |  |
| processComplete | 4 |  |
| processAbort | 5 |  |
| activityAbort | 6 |  |
| jobAbort | 7 |  |
| jobExecute | 8 |  |
| jobComplete | 9 |  |
| compensationCheckpoint | 10 |  |
### GetVersionInfoRequest

| name | type | description | validation |
|------|------|-------------|------------|
| clientVersion | string |  |   |
| compatibleVersion | string |  |   |
### GetVersionInfoResponse

| name | type | description | validation |
|------|------|-------------|------------|
| serverVersion | string |  |   |
| minCompatibleVersion | string |  |   |
| natsServerVersion | string |  |   |
| natsClientVersion | string |  |   |
| goVersion | string |  |   |
| connect | bool |  |   |
### RegisterTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| spec | TaskSpec | Spec - the task specification. |  -  |
### TaskSpec

| name | type | description | validation |
|------|------|-------------|------------|
| version | string | Version of task specification. | "1.0" |
| kind | string | Kind of task specification. | "ServiceTask" or "UserTask". |
| metadata | TaskMetadata | Metadata document any non functional information regarding the TaskSpec. |  -  |
| behaviour | TaskBehaviour | Behaviour documents instance behaviour. |  -  |
| parameters | TaskParameters | Parameters document input and output parameters for the task. |  -  |
| events | TaskEvents | Events document errors and messages that can be emitted from the task. |  -  |
### TaskMetadata

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string | Uid of the task. | a ksuid |
| type | string | Type - the name for the task when referred to by process. | arbitrary string |
| version | string | Version - the task version number.  This is useful to describe that the task has internally changed without modifying the input/outout parameters. | semantic version number |
| short | string | Short description of the task. | arbitrary string |
| description | string | Description - a long description of the task. | arbitrary string |
| labels | string | Labels - a list of searchable tags for the task. | arbitrary string |
| extensionData | map[string]string | ExtensionData - a map of values that can be used by third party tools. | arbitrary string |
| serviceTaskSetName | string | ServiceTaskSetName - the name of the service this task belongs to. Allows a way to group multiple tasks together under the same service name if they are all related to the same service. |   |
### TaskBehaviour

| name | type | description | validation |
|------|------|-------------|------------|
| defaultRetry | DefaultTaskRetry | Retry - the recommended retry behavior for the task, this could be overriden by a workflow. |  -  |
| estimatedMaxDuration | uint64 | EstimatedMaxDuration documents how long the task is expected to run for. | a unix millisecond duration |
| unsafe | bool | Unsafe labels the task as non-idempotent.  Non-idempotent tasks are highly unrecommended. | boolean |
| mock | bool | Mock this task as it has no concrete implementation. | boolean |
| deprecated | bool | Deprecated task.  Workflows can not be executed that include this task. | boolean |
| mockBehaviour | TaskMockBehaviours | MockBehaviour lists behaviours exhibited by the task when mocked. |  -  |
| global | bool | Global indicates that this task should be available across namespaces. |   |
### TaskMockBehaviours

| name | type | description | validation |
|------|------|-------------|------------|
| errorCodeExpr | string | errorCodeExpr generates a workflow error with the code specified by this expression.  If this is, or returns an empty string, no error is returned. |   |
| fatalErrorExpr | string | fatalErrorExpr is a boolean expression that if true, will throw a workflow fatal error. |   |
### TaskParameters

| name | type | description | validation |
|------|------|-------------|------------|
| parameterGroup | ParameterGroup | ParameterGroup is a list of parameters with their categorization.  This is useful for display. | arbitrary string |
| input | Parameter | Input documents input parameters to the task. |  -  |
| output | Parameter | Output documents output parameters for the task. |  -  |
### ParameterGroup

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name of the parameter group. | arbitrary string |
| short | string | Short description of the parameter group. | arbitrary string |
| description | string | Description - a long description of the parameter group. | arbitrary string |
### Parameter

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name of the parameter. | arbitrary string |
| short | string | Short description of the parameter. | arbitrary string |
| description | string | Description - a long description of the parameter. | arbitrary string |
| type | string | Type of the parameter. | "string", "int", "float", "bool", "complex" |
| customTypeExtension | string | Subtype describing the use of the type. | eg. "IPAddress" |
| collection | bool | Collection specifies the parameter is an array. | bool |
| group | string | Group declares this parameter as part of a named parameter group. | parameter group name. |
| extensionData | map[string]string | ExtensionData - a map of values that can be used by third party tools. | arbitrary map of string/string |
| mandatory | bool | Mandatory specifies that this parameter is required. | bool |
| validateExpr | string | ValidateExpr - an EXPR that is used to validate the field value. | a valid EXPR expression prefixed by'=' |
| example | string | Example - an example EXPR that is used to provide a hint to a user on the nature of a task.  It is also used when the task is being used as a mock before implementation. | a valid EXPR expression prefixed by'=' |
### TaskEvents

| name | type | description | validation |
|------|------|-------------|------------|
| error | TaskError | Error workflow events that can be returned from the task. |  -  |
| message | Message | Message workflow events that can be returned from the task. |  -  |
### TaskError

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name of the error. | arbitrary string |
| code | string | Code a unique code for the error. | NATS-safe identifier |
| short | string | Short description of the error. | arbitrary string |
| description | string | Description - a long description of the error. | arbitrary string |
### Message

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name - Message name for a workflow message. | arbitrary string |
| correlationKey | string | CorrelationKey - the workflow message correlation key. | NATS-safe identifier |
| short | string | Short description of the parameter. | arbitrary string |
| description | string | Description - a long description of the parameter. | arbitrary string |
### RegisterTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string | Uid of the registered task. |   |
### GetTaskSpecRequest

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string | Uid of the registered task. |   |
### GetTaskSpecResponse

| name | type | description | validation |
|------|------|-------------|------------|
| spec | TaskSpec | Spec - the task specification. |  -  |
### DeprecateServiceTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name of the task specification. |   |
### DeprecateServiceTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
| usage | TaskSpecUsageReport |  |  -  |
| success | bool |  |   |
### TaskSpecUsageReport

| name | type | description | validation |
|------|------|-------------|------------|
| workflow | string |  |   |
| process | string |  |   |
| executingWorkflow | string |  |   |
| executingProcessInstance | string |  |   |
### GetTaskSpecVersionsRequest

| name | type | description | validation |
|------|------|-------------|------------|
| name | string | Name of the task specification. |   |
### GetTaskSpecVersionsResponse

| name | type | description | validation |
|------|------|-------------|------------|
| versions | TaskSpecVersions |  |  -  |
### TaskSpecVersions

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### GetTaskSpecUsageRequest

| name | type | description | validation |
|------|------|-------------|------------|
| id | string |  |   |
### GetTaskSpecUsageResponse

| name | type | description | validation |
|------|------|-------------|------------|
### ListTaskSpecUIDsRequest

| name | type | description | validation |
|------|------|-------------|------------|
| IncludeDeprecated | bool |  |   |
### ListTaskSpecUIDsResponse

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string |  |   |
### HeartbeatRequest

| name | type | description | validation |
|------|------|-------------|------------|
| host | string |  |   |
| id | string |  |   |
| time | int64 |  |   |
### HeartbeatResponse

| name | type | description | validation |
|------|------|-------------|------------|
### LogRequest

| name | type | description | validation |
|------|------|-------------|------------|
| hostname | string |  |   |
| clientId | string |  |   |
| trackingId | bytes |  |   |
| level | int64 |  |   |
| time | int64 |  |   |
| source | LogSource |  |  enum  |
| message | string |  |   |
| attributes | map[string]string |  |   |
### LogSource (Enum)

| name | value | description |
|------|------|-------------|
| logSourceEngine | 0 |  |
| logSourceWorkflow | 2 |  |
| logSourceClient | 3 |  |
| logSourceJob | 4 |  |
| logSourceTelemetry | 5 |  |
### LogResponse

| name | type | description | validation |
|------|------|-------------|------------|
### GetJobRequest

| name | type | description | validation |
|------|------|-------------|------------|
| jobId | string |  |   |
### GetJobResponse

| name | type | description | validation |
|------|------|-------------|------------|
| job | WorkflowState |  |  -  |
### ResolveWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflow | Workflow |  |  -  |
### ResolveWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
| workflow | Workflow |  |  -  |
### RetryActivityRequest

| name | type | description | validation |
|------|------|-------------|------------|
| processInstanceId | string |  |   |
| elementId | string |  |   |
| vars | bytes |  |   |
| priorElementId | string |  |   |
### RetryActivityResponse

| name | type | description | validation |
|------|------|-------------|------------|
### DisableWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflowName | string |  |   |
| partition | string |  |   |
### DisableWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
### EnableWorkflowRequest

| name | type | description | validation |
|------|------|-------------|------------|
| workflowName | string |  |   |
| partition | string |  |   |
### EnableWorkflowResponse

| name | type | description | validation |
|------|------|-------------|------------|
### PauseServiceTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string |  |   |
### PauseServiceTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
### ResumeServiceTaskRequest

| name | type | description | validation |
|------|------|-------------|------------|
| uid | string |  |   |
### ResumeServiceTaskResponse

| name | type | description | validation |
|------|------|-------------|------------|
