package output

// ExecutionOutput is the output format for an execution.
type ExecutionOutput struct {
	ExecutionId string
	Process     []ProcessInstanceOutput
}

// ProcessStatusListOutput is the output format for displaying activities and tasks in a process.
type ProcessStatusListOutput struct {
	ItemType          string   `json:"itemType,omitempty"`
	ElementId         string   `json:"elementId,omitempty"`
	ElementName       string   `json:"elementName,omitempty"`
	CancellationState string   `json:"cancellationState,omitempty"`
	UnixTimeNano      int64    `json:"unixTimeNano,omitempty"`
	Execute           string   `json:"execute,omitempty"`
	Id                []string `json:"id,omitempty"`
	Compensating      bool     `json:"compensating,omitempty"`
	PreviousActivity  string   `json:"previousActivity,omitempty"` // PreviousActivity - the ID of the last activity
	PreviousElement   string   `json:"previousElement,omitempty"`  // PreviousElement - the ID of the last element.
}

// ProcessInstanceOutput is the output format for displaying processes
type ProcessInstanceOutput struct {
	ProcessId         string                    `json:"processId,omitempty"`
	ProcessInstanceId string                    `json:"processInstanceId,omitempty"`
	WorkflowName      string                    `json:"workflowName,omitempty"`
	WorkflowId        string                    `json:"workflowId,omitempty"`
	ExecutionId       string                    `json:"executionId,omitempty"`
	State             []ProcessStatusListOutput `json:"state,omitempty"`
}
