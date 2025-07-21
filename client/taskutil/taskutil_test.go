package taskutil

import (
	"context"
	"fmt"
	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	task2 "gitlab.com/shar-workflow/shar/common/task"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
	"os"
	"testing"
)

func TestServiceTaskSet(t *testing.T) {
	t.Parallel()

	testParams := map[string]struct {
		serviceTaskSetFile         string
		serviceTaskFiles           []string
		expectedServiceTaskSetName string
		expectedServiceTaskSetUid  string
	}{
		"associates service task files with service task set": {
			serviceTaskSetFile:         "service_taskset_v0.1.yaml",
			serviceTaskFiles:           []string{"service_task_one_in_setv0.1.yaml", "service_task_two_in_setv0.1.yaml", "service_task_three_in_setv0.1.yaml"},
			expectedServiceTaskSetName: "ServiceTaskSetName",
			expectedServiceTaskSetUid:  "theServiceTaskSetUid",
		},
	}

	for testName, testParam := range testParams {
		t.Run(testName, func(t *testing.T) {
			defer disAssociateServiceTasksWithSet(t, testParam.serviceTaskFiles)

			t.Parallel()
			ctx := context.Background()
			err := AssociateServiceTasksWithSet(ctx, testParam.serviceTaskSetFile)
			require.NoError(t, err)

			for _, serviceTaskFile := range testParam.serviceTaskFiles {

				serviceTask := &model.TaskSpec{}
				err = PopulateModelFrom(serviceTaskFile, serviceTask)
				require.NoError(t, err)

				assert.Equal(t, testParam.expectedServiceTaskSetName, *serviceTask.Metadata.ServiceTaskSetName)
			}
		})
	}

}

func TestServiceTaskUid(t *testing.T) {
	serviceTask := &model.TaskSpec{}
	err := PopulateModelFrom("service_task_one_in_setv0.1.yaml", serviceTask)
	require.NoError(t, err)

	uid, err := task2.CreateUID(serviceTask)
	require.NoError(t, err)
	assert.Equal(t, "ks188WEfCYbctLb6cpYArh5mux40B4fj5WuShT9WwSm", uid)
}

func disAssociateServiceTasksWithSet(t *testing.T, serviceTaskFiles []string) {
	for _, serviceTaskFile := range serviceTaskFiles {
		serviceTask := &model.TaskSpec{}
		err := PopulateModelFrom(serviceTaskFile, serviceTask)
		require.NoError(t, err)

		emptySetName := ""
		serviceTask.Metadata.ServiceTaskSetName = &emptySetName
		serviceTaskBytes, err := yaml.Marshal(serviceTask)
		require.NoError(t, err)
		err = os.WriteFile(serviceTaskFile, serviceTaskBytes, 0600)
		require.NoError(t, err)
	}
}

func PopulateModelFrom[T proto.Message](fileName string, model T) error {
	fileBytes, err := os.ReadFile(fileName)
	if err != nil {
		return fmt.Errorf("reading file:%w", err)
	}

	err = yaml.Unmarshal(fileBytes, model)
	if err != nil {
		return fmt.Errorf("unmarshal file to yaml:%w", err)
	}

	return nil
}
