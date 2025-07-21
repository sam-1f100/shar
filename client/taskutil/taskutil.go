package taskutil

import (
	"context"
	"fmt"
	"github.com/goccy/go-yaml"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/client/task"
	task2 "gitlab.com/shar-workflow/shar/common/task"
	"gitlab.com/shar-workflow/shar/model"
	"os"
)

// LoadSpecFromBytes loads and parses a task.yaml file to a *model.TaskSpec type.
func LoadSpecFromBytes(c *client.Client, buf []byte) (*model.TaskSpec, error) {
	spec := &model.TaskSpec{}
	err := yaml.Unmarshal(buf, spec)
	if err != nil {
		return nil, fmt.Errorf("failed to parse task spec: %w", err)
	}
	return spec, nil
}

// LoadTaskYaml registers a service task with a task spec.
// It returns the unique identifier of the registered task.
func LoadTaskYaml(ctx context.Context, c *client.Client, taskYaml []byte) (uid string, err error) {
	taskSpec, err := LoadSpecFromBytes(c, taskYaml)
	if err != nil {
		return uid, fmt.Errorf("RegisterTaskFromYaml: %w", err)
	}
	if err := c.StoreTask(ctx, taskSpec); err != nil {
		return uid, fmt.Errorf("RegisterTaskYaml: %w", err)
	}
	if uid, err = task2.CreateUID(taskSpec); err != nil {
		return uid, fmt.Errorf("RegisterTaskYaml: %w", err)
	}
	return uid, nil
}

// RegisterTaskFunctionFromYaml registers a service task with a task spec from YAML.
// It first loads and parses the task YAML,
// and then calls the RegisterTaskFunction method on the client object to register the task.
func RegisterTaskFunctionFromYaml(ctx context.Context, c *client.Client, taskYamlBytes []byte, fn task.ServiceFn) (string, error) {
	taskSpec, err := LoadSpecFromBytes(c, taskYamlBytes)
	if err != nil {
		return "", fmt.Errorf("RegisterTaskFromYaml: %w", err)
	}
	if err := c.RegisterTaskFunction(ctx, taskSpec, fn); err != nil {
		return "", fmt.Errorf("RegisterTaskYaml: %w", err)
	}
	uid, err := task2.CreateUID(taskSpec)
	if err != nil {
		return "", fmt.Errorf("RegisterTaskYaml: %w", err)
	}
	return uid, nil
}

// LoadTaskFromYamlFile registers a service task with a task spec.
func LoadTaskFromYamlFile(ctx context.Context, cl *client.Client, yamlFile string) (string, error) {
	sb, err := os.ReadFile(yamlFile)
	if err != nil {
		return "", fmt.Errorf("register task yaml file: %w", err)
	}
	uid, err := LoadTaskYaml(ctx, cl, sb)
	if err != nil {
		return "", fmt.Errorf("RegisterTaskYamlFile: %w", err)
	}
	return uid, nil
}

// RegisterTaskFunctionFromYamlFile registers a service task function from a task spec YAML file.
// It first loads and parses the task YAML,
// and then calls the RegisterTaskFunction method on the client object to register the task function.
func RegisterTaskFunctionFromYamlFile(ctx context.Context, c *client.Client, yamlFile string, fn task.ServiceFn) (string, error) {
	yamlBytes, err := os.ReadFile(yamlFile)
	if err != nil {
		return "", fmt.Errorf("register task yaml file: %w", err)
	}
	uid, err := RegisterTaskFunctionFromYaml(ctx, c, yamlBytes, fn)
	if err != nil {
		return "", fmt.Errorf("RegisterTaskFunctionFromYaml: %w", err)
	}
	return uid, nil
}

func AssociateServiceTasksWithSet(_ context.Context, serviceTaskSetFile string) error {
	serviceTaskSetFileBytes, err := os.ReadFile(serviceTaskSetFile)
	if err != nil {
		return fmt.Errorf("read service task set yaml file: %w", err)
	}
	serviceTaskSet := &model.ServiceTaskSet{}
	err = yaml.Unmarshal(serviceTaskSetFileBytes, serviceTaskSet)
	if err != nil {
		return fmt.Errorf("unmarshal service task set yaml file: %w", err)
	}

	tasks := make(map[string]*model.TaskSpec, len(serviceTaskSet.ServiceTasks))
	for _, serviceTaskFile := range serviceTaskSet.ServiceTasks {
		serviceTaskBytes, err := os.ReadFile(serviceTaskFile)
		if err != nil {
			return fmt.Errorf("read service task yaml file: %w", err)
		}
		serviceTask := &model.TaskSpec{}
		err = yaml.Unmarshal(serviceTaskBytes, serviceTask)
		if err != nil {
			return fmt.Errorf("unmarshal service task yaml: %w", err)
		}
		tasks[serviceTaskFile] = serviceTask
	}

	//set the serviceTaskSetName and serviceTaskSetUid into service task files
	err = associateServiceTaskSpecsWithSet(serviceTaskSet.Meta.Name, tasks)
	if err != nil {
		return fmt.Errorf("associateServiceTaskSpecsWithSet: %w", err)
	}

	return nil
}

func associateServiceTaskSpecsWithSet(serviceTaskSetName string, serviceTasks map[string]*model.TaskSpec) error {
	tasks := make([]*model.TaskSpec, len(serviceTasks))
	for _, serviceTask := range serviceTasks {
		tasks = append(tasks, serviceTask)
	}

	for serviceTaskFilePath, serviceTask := range serviceTasks {
		serviceTask.Metadata.ServiceTaskSetName = &serviceTaskSetName

		serviceTaskYamlBytes, err := yaml.Marshal(serviceTask)
		if err != nil {
			return fmt.Errorf("marshal service task yaml file: %w", err)
		}
		err = os.WriteFile(serviceTaskFilePath, serviceTaskYamlBytes, 0644)
		if err != nil {
			return fmt.Errorf("write out service task file in task set: %w", err)
		}
	}

	return nil
}
