package common

import (
	"fmt"
	"strings"
)

// MessageIdentifier creates unique message identifier from partition, workflowname and messagename
func MessageIdentifier(partition, workflowName, messageName string) string {
	return fmt.Sprintf("%s_%s_%s", partition, workflowName, messageName)
}

// JoinWithDot joins given slice of strings with dot
func JoinWithDot(names []string) string {
	return strings.Join(names, ".")
}
