package task

import (
	"crypto/sha256"
	"fmt"
	"gitlab.com/shar-workflow/shar/common/base62"
	"gitlab.com/shar-workflow/shar/model"
)

// CreateUID creates a hash task UID given a task spec
func CreateUID(spec *model.TaskSpec) (string, error) {
	vals := []string{
		spec.Kind,
		spec.Version,
		spec.Metadata.Type,
		spec.Metadata.Version,
	}
	if spec.Parameters != nil {
		if spec.Parameters.Input != nil {
			for _, v := range spec.Parameters.Input {
				inutParameterVals := []string{
					v.Type,
					v.Name,
					fmt.Sprint(v.Collection),
					fmt.Sprint(v.Mandatory),
				}
				vals = append(vals, inutParameterVals...)
			}
		}
		if spec.Parameters.Output != nil {
			for _, v := range spec.Parameters.Output {
				outputParameterVals := []string{
					v.Type,
					v.Name,
					fmt.Sprint(v.Collection),
				}
				vals = append(vals, outputParameterVals...)
			}
		}
	}

	return hashAndEncode(vals)
}

func hashAndEncode(vals []string) (string, error) {
	h := sha256.New()
	for _, v := range vals {
		_, err := h.Write([]byte(v))
		if err != nil {
			return "", fmt.Errorf("getting task hash: %w", err)
		}
	}

	return base62.StdEncoding.EncodeToString(h.Sum(nil)), nil
}

// ServiceTaskConsumerName constructs a service task consumer name given a namespace and a task uid
func ServiceTaskConsumerName(namespace string, taskUid string) string {
	return ("ServiceTask_") + namespace + "_" + taskUid
}

// ServiceTaskSetConsumerName constructs a service task set consumer given a namespace and set name
func ServiceTaskSetConsumerName(ns string, taskSetName string) string {
	return "ServiceTaskSet_" + ns + "_" + taskSetName
}
