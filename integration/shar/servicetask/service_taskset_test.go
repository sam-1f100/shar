package intTest

import (
	"context"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/client/taskutil"
	"testing"
)

func TestServiceTaskSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	//create client
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	//assoc tasks with set
	err := taskutil.AssociateServiceTasksWithSet(ctx, "service_taskset_v0.1.yaml")

	//reg tasks + fns
	_, err = taskutil.LoadTaskFromYamlFile(ctx, cl, "")
	require.NoError(t, err)

	var taskFn task.ServiceFn
	_, err = taskutil.RegisterTaskFunctionFromYamlFile(ctx, cl, "", taskFn)

	//reg wf

	//launch wf

	//assert wf complete
}
