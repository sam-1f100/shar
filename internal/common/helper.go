package common

import "fmt"

// MessageIdentifier creates unique message identifier from partition, workflowname and messagename
func MessageIdentifier(partition, workflowName, messageName string) string {
	return fmt.Sprintf("%s_%s_%s", partition, workflowName, messageName)
}
