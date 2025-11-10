package messages

const (
	// WorkflowSystemTaskCreate is the task created broadcast message.
	WorkflowSystemTaskCreate = streamNS + ".System.Task.Create"
	// WorkflowSystemTaskUpdate is the task updated broadcast message.
	WorkflowSystemTaskUpdate = streamNS + ".System.Task.Update"
	// WorkflowSystemTaskPause is the task paused broadcast message.
	WorkflowSystemTaskPause = streamNS + ".System.Task.Pause"
	// WorkflowSystemTaskResume is the task resumed broadcast message.
	WorkflowSystemTaskResume = streamNS + ".System.Task.Resume"
	// WorkflowSystemProcessCreate is the process Create broadcast message.
	WorkflowSystemProcessCreate = streamNS + ".System.ProcessInstance.Create"
	// WorkflowSystemProcessPause is the process paused broadcast message.
	WorkflowSystemProcessPause = streamNS + ".System.Process.Pause"
	// WorkflowSystemProcessError is the process error broadcast message.
	WorkflowSystemProcessError = streamNS + ".System.Process.Error"
	// WorkflowSystemWorkflowDisableLaunchAttempted is the disabled Workflow launch attempted broadcast message.
	WorkflowSystemWorkflowDisableLaunchAttempted = streamNS + ".System.Workflow.DisableLaunchAttempted"
	// WorkflowSystemHistoryArchive is the archive message for history items.
	WorkflowSystemHistoryArchive = streamNS + ".System.History.Archive"
	// WorkflowSystemProcessFatalError is the process fatal error broadcast message.
	WorkflowSystemProcessFatalError = streamNS + ".System.Process.FatalError"
	// WorkflowSystemDeleteWorkflowVersions is the delete workflow versions broadcast message.
	WorkflowSystemDeleteWorkflowVersions = streamNS + ".System.Delete.WorkflowVersions"
)
