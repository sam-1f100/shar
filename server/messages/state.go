package messages

const (
	// StateExecutionComplete is the execution complete state
	StateExecutionComplete = ".State.Execution.Complete"
	// StateProcessExecute is the process execute state
	StateProcessExecute = ".State.Process.Execute"
	// StateProcessAbort is the process abort state
	StateProcessAbort = ".State.Process.Abort"
	// StateProcessComplete is the process complete state
	StateProcessComplete = ".State.Process.Complete"
	// StateProcessTerminated is the process terminated state
	StateProcessTerminated = ".State.Process.Terminated"
	//StateTraversalExecute  is the traversal execute state
	StateTraversalExecute = ".State.Traversal.Execute"
	// StateTraversalComplete is the traversal complete state
	StateTraversalComplete = ".State.Traversal.Complete"
	// StateActivityExecute is the activity execute state
	StateActivityExecute = ".State.Activity.Execute"
	// StateActivityComplete is the activity complete state
	StateActivityComplete = ".State.Activity.Complete"
	// StateActivityAbort is the activity abort state
	StateActivityAbort = ".State.Activity.Abort"
	// StateExecutionExecute is the execution execute state
	StateExecutionExecute = ".State.Execution.Execute"
	// StateExecutionAbort is the execute abort state
	StateExecutionAbort = ".State.Execution.Abort"
	//StateJobExecute is the job execute state
	StateJobExecute = ".State.Job.Execute."
	// StateJobExecuteServiceTask is the execute service task state
	StateJobExecuteServiceTask = ".State.Job.Execute.ServiceTask"
	// StateJobAbortServiceTask is the abort service task state
	StateJobAbortServiceTask = ".State.Job.Abort.ServiceTask"
	// StateJobCompleteServiceTask is the complete service task state
	StateJobCompleteServiceTask = ".State.Job.Complete.ServiceTask"
	// StateJobAbortGateway is the abort gateway state
	StateJobAbortGateway = ".State.Job.Abort.Gateway"
	// StateJobAwaitGateway is the await gateway state
	StateJobAwaitGateway = ".State.Job.Await.Gateway"
	// StateJobComplete is the complete job state
	StateJobComplete = ".State.Job.Complete."
	// StateJobExecuteUserTask is the execute user task state
	StateJobExecuteUserTask = ".State.Job.Execute.UserTask"
	// StateJobCompleteUserTask is the complete user task state
	StateJobCompleteUserTask = ".State.Job.Complete.UserTask"
	// StateJobExecuteManualTask is the execute manual task state
	StateJobExecuteManualTask = ".State.Job.Execute.ManualTask"
	// StateJobCompleteManualTask is the complete manual task state
	StateJobCompleteManualTask = ".State.Job.Complete.ManualTask"
	// StateJobExecuteSendMessage is the execute send message state
	StateJobExecuteSendMessage = ".State.Job.Execute.SendMessage"
	// StateJobCompleteSendMessage is the complete send message state
	StateJobCompleteSendMessage = ".State.Job.Complete.SendMessage"
	// StateLog is the log
	StateLog = ".State.Log."
)
const (
	// WorkFlowJobAbortAll is the wildcard state message subject for all job abort messages.
	WorkFlowJobAbortAll = streamNS + ".State.Job.Abort.*"
	// WorkFlowJobCompleteAll is the wildcard state message subject for all job completion messages.
	WorkFlowJobCompleteAll = streamNS + "" + StateJobComplete + "*"
	// WorkflowActivityAbort is the state message subject for aborting an activity.
	WorkflowActivityAbort = streamNS + "" + StateActivityAbort
	// WorkflowActivityAll is the wildcard state message subject for all activity messages.
	WorkflowActivityAll = streamNS + ".State.Activity.>"
	// WorkflowActivityComplete is the state message subject for completing an activity.
	WorkflowActivityComplete = streamNS + "" + StateActivityComplete
	// WorkflowActivityExecute is the state message subject for executing an activity.
	WorkflowActivityExecute = streamNS + "" + StateActivityExecute
	// WorkflowCommands is the wildcard state message subject for all workflow commands.
	WorkflowCommands = streamNS + ".Command.>"
	// WorkflowElementTimedExecute is the state message subject for a timed element execute operation.
	WorkflowElementTimedExecute = streamNS + ".Timers.ElementExecute"
	// WorkflowGeneralAbortAll is the wildcard state message subject for all abort messages/.
	WorkflowGeneralAbortAll = streamNS + ".State.*.Abort"
	// WorkflowExecutionAbort is the state message subject for an execution instace being aborted.
	WorkflowExecutionAbort = streamNS + "" + StateExecutionAbort
	// WorkflowExecutionAll is the wildcard state message subject for all execution state messages.
	WorkflowExecutionAll = streamNS + ".State.Execution.>"
	// WorkflowExecutionComplete is the state message subject for completing an execution instance.
	WorkflowExecutionComplete = streamNS + "" + StateExecutionComplete
	// WorkflowExecutionExecute is the state message subject for executing an execution instance.
	WorkflowExecutionExecute = streamNS + "" + StateExecutionExecute
	// WorkflowExecutionTerminated is the state message subject for an execution instance terminating.
	WorkflowExecutionTerminated = streamNS + ".State.Execution.Terminated"
	// WorkflowJobAwaitMessageExecute is the state message subject for awaiting a message.
	WorkflowJobAwaitMessageExecute = streamNS + "" + StateJobExecute + "AwaitMessage"
	// WorkflowJobAwaitMessageComplete is the state message subject for completing awaiting a message.
	WorkflowJobAwaitMessageComplete = streamNS + ".State.Job.Complete.AwaitMessage"
	// WorkflowJobAwaitMessageAbort is the state message subject for aborting awaiting a message.
	WorkflowJobAwaitMessageAbort = streamNS + ".State.Job.Abort.AwaitMessage"
	// WorkflowJobLaunchComplete is the state message subject for completing a launch subworkflow task.
	WorkflowJobLaunchComplete = streamNS + ".State.Job.Complete.Launch"
	// WorkflowJobLaunchExecute is the state message subject for executing a launch subworkflow task.
	WorkflowJobLaunchExecute = streamNS + "" + StateJobExecute + "Launch"
	// WorkflowJobManualTaskAbort is the state message subject for sborting a manual task.
	WorkflowJobManualTaskAbort = streamNS + ".State.Job.Abort.ManualTask"
	// WorkflowJobManualTaskComplete is the state message subject for completing a manual task.
	WorkflowJobManualTaskComplete = streamNS + "" + StateJobCompleteManualTask
	// WorkflowJobManualTaskExecute is the state message subject for executing a manual task.
	WorkflowJobManualTaskExecute = streamNS + "" + StateJobExecute + "ManualTask"
	// WorkflowJobSendMessageComplete is the state message subject for completing a send message task.
	WorkflowJobSendMessageComplete = streamNS + "" + StateJobCompleteSendMessage
	// WorkflowJobSendMessageExecute is the state message subject for executing a send workfloe message task.
	WorkflowJobSendMessageExecute = streamNS + "" + StateJobExecute + "SendMessage.*"
	// WorkflowJobSendMessageExecuteWild is the wildcard state message subject for executing a send workfloe message task.
	WorkflowJobSendMessageExecuteWild = streamNS + "" + StateJobExecute + "SendMessage.>"
	// WorkflowJobServiceTaskAbort is the state message subject for aborting an in progress service task.
	WorkflowJobServiceTaskAbort = streamNS + "" + StateJobAbortServiceTask
	// WorkflowJobServiceTaskComplete is the state message subject for a completed service task,
	WorkflowJobServiceTaskComplete = streamNS + "" + StateJobCompleteServiceTask
	// WorkflowJobServiceTaskExecute is the raw state message subject for executing a service task.  An identifier is added to the end to route messages to the clients.
	WorkflowJobServiceTaskExecute = streamNS + "" + StateJobExecute + "ServiceTask"
	// WorkflowJobServiceTaskExecuteWild is the wildcard state message subject for all execute service task messages.
	WorkflowJobServiceTaskExecuteWild = streamNS + "" + StateJobExecute + "ServiceTask.>"
	// WorkflowJobServiceTaskSetExecuteWild is the state message subject for service tasks that are a part of a service task set
	WorkflowJobServiceTaskSetExecuteWild = streamNS + "" + StateJobExecute + "Set.%s.ServiceTask.%s.%s"
	// WorkflowJobTimerTaskComplete is the state message subject for completing a timed task.
	WorkflowJobTimerTaskComplete = streamNS + ".State.Job.Complete.Timer"
	// WorkflowJobTimerTaskExecute is the state message subject for executing a timed task.
	WorkflowJobTimerTaskExecute = streamNS + "" + StateJobExecute + "Timer"
	// WorkflowJobUserTaskAbort is the state message subject for aborting a user task.
	WorkflowJobUserTaskAbort = streamNS + ".State.Job.Abort.UserTask"
	// WorkflowJobUserTaskComplete is the state message subject for completing a user task.
	WorkflowJobUserTaskComplete = streamNS + "" + StateJobCompleteUserTask
	// WorkflowJobUserTaskExecute is the state message subject for executing a user task.
	WorkflowJobUserTaskExecute = streamNS + "" + StateJobExecute + "UserTask"
	// WorkflowJobGatewayTaskComplete is the state message subject for completing a gateway task.
	WorkflowJobGatewayTaskComplete = streamNS + ".State.Job.Complete.Gateway"
	// WorkflowJobGatewayTaskExecute is the state message subject for executing a gateway task.
	WorkflowJobGatewayTaskExecute = streamNS + "" + StateJobExecute + "Gateway"
	// WorkflowJobGatewayTaskActivate is the state message subject for activating a gateway task for creation or re-entry.
	WorkflowJobGatewayTaskActivate = streamNS + ".State.Job.Activate.Gateway"
	// WorkflowJobGatewayTaskReEnter is the state message subject for re entering an existing gateway task.
	WorkflowJobGatewayTaskReEnter = streamNS + ".State.Job.ReEnter.Gateway"
	// WorkflowJobGatewayTaskAbort is the state message subject for aborting a gateway task.
	WorkflowJobGatewayTaskAbort = streamNS + "" + StateJobAbortGateway
	// WorkflowJobGatewayTaskAwait is the state message subject for waiting for all branches of a convergent gateway task.
	WorkflowJobGatewayTaskAwait = streamNS + "" + StateJobAwaitGateway
	//WorkflowActivityRetry is the state message to attempt retry of a prior failed activity (initially a servicetask/job)
	WorkflowActivityRetry = streamNS + ".State.Activity.Retry"
	// WorkflowLog is the state message subject for logging messages to a workflow activity.
	WorkflowLog = streamNS + "" + StateLog
	// WorkflowLogAll is the wildcard state message subject for all logging messages.
	WorkflowLogAll = streamNS + "" + StateLog + ".*"
	// WorkflowMessage is the state message subject for all workflow messages.
	WorkflowMessage = streamNS + ".Message"
	// WorkflowProcessComplete is the state message subject for completing a workfloe process.
	WorkflowProcessComplete = streamNS + "" + StateProcessComplete
	// WorkflowProcessExecute is the state message subject for executing a workflow process.
	WorkflowProcessExecute = streamNS + "" + StateProcessExecute
	// WorkflowProcessAbort is the state message subject for aborting a workflow process.
	WorkflowProcessAbort = streamNS + "" + StateProcessAbort
	// WorkflowProcessTerminated is the state message subject for a workflow process terminating.
	WorkflowProcessTerminated = streamNS + "" + StateProcessTerminated
	// WorkflowProcessCompensate is the state message subject for a workflow compensation event.
	WorkflowProcessCompensate = streamNS + ".State.Process.Compensate"
	// WorkflowStateAll is the wildcard subject for catching all state messages.
	WorkflowStateAll = streamNS + ".State.>"
	// WorkflowTraversalComplete is the state message subject for completing a traversal.
	WorkflowTraversalComplete = streamNS + "" + StateTraversalComplete
	// WorkflowTraversalExecute is the state message subject for executing a new traversal.
	WorkflowTraversalExecute = streamNS + "" + StateTraversalExecute
)
