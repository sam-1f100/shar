package taskutil

import (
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

func TestServiceTaskUid(t *testing.T) {
	serviceTask := &model.TaskSpec{}
	err := PopulateModelFrom("service_task_onev0.1.yaml", serviceTask)
	require.NoError(t, err)

	uid, err := task2.CreateUID(serviceTask)
	require.NoError(t, err)
	assert.Equal(t, "ks188WEfCYbctLb6cpYArh5mux40B4fj5WuShT9WwSm", uid)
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
