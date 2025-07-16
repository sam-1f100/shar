package task

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"gitlab.com/shar-workflow/shar/common/base62"
	"gitlab.com/shar-workflow/shar/model"
	"slices"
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

func CreateServiceTaskSetUID(serviceTaskSetName string, serviceTasks []*model.TaskSpec) (string, error) {
	vals := []string{serviceTaskSetName}

	//ensure the hash is calculated on taskSpecs consistently ordered by type
	slices.SortFunc(serviceTasks, func(a, b *model.TaskSpec) int {
		return cmp.Compare(a.Metadata.Type, b.Metadata.Type)
	})

	serviceTaskUids := make([]string, 0, len(serviceTasks))
	for _, serviceTask := range serviceTasks {
		taskUid, err := CreateUID(serviceTask)
		if err != nil {
			return "", fmt.Errorf("calc task uid:%w", err)
		}
		serviceTaskUids = append(serviceTaskUids, taskUid)
	}

	vals = append(vals, serviceTaskUids...)
	serviceTaskSetUid, err := hashAndEncode(vals)
	if err != nil {
		return "", fmt.Errorf("calc task set uid:%w", err)
	}
	return serviceTaskSetUid, nil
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

// ServiceTaskConsumerNamePrefix is ServiceTask consumer name prefix
const ServiceTaskConsumerNamePrefix = "ServiceTask_"

// ServiceTaskConsumerName constructs a service task consumer name given a namespace and a task uid
func ServiceTaskConsumerName(namespace string, taskUid string) string {
	return ServiceTaskConsumerNamePrefix + namespace + "_" + taskUid
}

func ServiceTaskSetConsumerName(ns string, taskSetName string) string {
	return "ServiceTaskSet_" + ns + "_" + taskSetName
}
