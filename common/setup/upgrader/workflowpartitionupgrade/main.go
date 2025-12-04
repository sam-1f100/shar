package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/caarlos0/env/v6"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common/namespace"
	common2 "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"google.golang.org/protobuf/proto"
)

type EnvVars struct {
	NatsURL string `env:"NATS_URL" envDefault:"nats://127.0.0.1:4222"`
}

var envVars EnvVars

func main() {
	if err := env.Parse(&envVars); err != nil {
		panic(err)
	}

	if err := workflowPartitionUpgrade(context.Background(), initJetStream()); err != nil {
		panic(err)
	}
}

func initJetStream() jetstream.JetStream { //nolint:ireturn

	natsConn, err := nats.Connect(envVars.NatsURL)
	if err != nil {
		panic(err)
	}

	jetStream, err := jetstream.New(natsConn)
	if err != nil {
		panic(err)
	}

	return jetStream
}

//goland:noinspection GoSnakeCaseUsage
func workflowPartitionUpgrade(ctx context.Context, js jetstream.JetStream) error {

	//collect WORKFLOW_VERSION kvs
	kvStoreLister := js.KeyValueStores(ctx)
	for kvStatus := range kvStoreLister.Status() {
		bucketName := kvStatus.Bucket()
		if strings.HasSuffix(bucketName, messages.KvVersion) {
			ns := strings.Split(bucketName, "_")[0]

			wfMessageTypesKVName := namespace.PrefixWith(ns, messages.KvMessageTypes)
			wfMessageTypesKV, err := js.KeyValue(ctx, wfMessageTypesKVName)
			if err != nil {
				slog.Error("failed to get wf message types KV ", "err", err, "wfMessageTypesKVName", wfMessageTypesKVName)
				continue
			}

			processIdWfMappingKVName := namespace.PrefixWith(ns, messages.KvProcess)
			processIdWfMappingKV, err := js.KeyValue(ctx, processIdWfMappingKVName)
			if err != nil {
				slog.Error("failed to get process wf mapping def KV ", "err", err, "processIdWfMappingKV", processIdWfMappingKV)
				continue
			}

			wfDefKvName := namespace.PrefixWith(ns, messages.KvDefinition)
			wfDef, err := js.KeyValue(ctx, wfDefKvName)
			if err != nil {
				slog.Error("failed to get wf def KV ", "err", err, "wfDefKvName", wfDefKvName)
				continue
			}

			workflowVersionKV, err := js.KeyValue(ctx, bucketName)
			if err != nil {
				slog.Error("failed to get workflow version kv", "err", err)
				continue
			}

			workflowNames, err := workflowVersionKV.ListKeys(ctx)
			if err != nil {
				slog.Error("failed to get workflow version keys", "err", err, "bucketName", bucketName)
				continue
			}

			for workflowName := range workflowNames.Keys() {
				markWfNameRecordSuccessfullyMigrated := true
				if strings.HasPrefix(workflowName, constants.DEFAULT) {
					slog.Info("workflow partition upgrade skipped", "workflowName", workflowName)
					continue // don't migrate already updated workflows
				}

				workflowVersions, err := workflowVersionKV.Get(ctx, workflowName)
				if err != nil {
					slog.Error("failed to get workflow version kv", "err", err, "workflowName", workflowName)
					continue
				}

				wfVers := &model.WorkflowVersions{}
				err = proto.Unmarshal(workflowVersions.Value(), wfVers)
				if err != nil {
					slog.Error("failed to unmarshall workflow version ", "err", err, "workflowName", workflowName)
					continue
				}

				for _, vr := range wfVers.Version {
					wfKVEntry, err := wfDef.Get(ctx, vr.Id)
					if err != nil {
						//failures in branches of the graph off of wf_version should not mark the
						//root of the branch as successful
						markWfNameRecordSuccessfullyMigrated = false
						slog.Error("failed to get workflow def ", "err", err, "wf Id", vr.Id, "workflowName", workflowName)
						continue
					}

					wf := &model.Workflow{}
					err = proto.Unmarshal(wfKVEntry.Value(), wf)
					if err != nil {
						markWfNameRecordSuccessfullyMigrated = false
						slog.Error("failed to unmarshall workflow def ", "err", err, "wf Id", vr.Id, "workflowName", workflowName)
						continue
					}

					//idempotently update process mapping, if key not found, log, continue
					for _, process := range wf.Process {
						processId := process.Id
						processIdWfMappingEntry, err := processIdWfMappingKV.Get(ctx, processId)
						if err != nil {
							if !errors.Is(err, jetstream.ErrKeyNotFound) {
								//if we can't get the processId mapping due to ErrKeyNotFound it might be because we've already updated the mapping entry
								//if it's any other reason, we probably should fail updating the workflow name record in wf ver
								markWfNameRecordSuccessfullyMigrated = false
							}
							slog.Error("failed to get process workflow mapping def ", "err", err, "process.Id", processId, "workflowName", workflowName)
							continue
						}

						workflowProcess := &model.WorkflowProcess{}
						err = proto.Unmarshal(processIdWfMappingEntry.Value(), workflowProcess)
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to unmarshall process workflow mapping def ", "err", err, "process.Id", processId, "workflowName", workflowName)
							continue
						}

						if !strings.HasPrefix(workflowProcess.Name, constants.DEFAULT) {
							workflowProcess.Name = common2.JoinWithDot([]string{constants.DEFAULT, workflowProcess.Name})
						}

						workflowProcessBytes, err := proto.Marshal(workflowProcess)
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to marshall process workflow mapping def ", "err", err, "process.Id", processId, "workflowName", workflowName)
							continue
						}

						partitionedProcessId := common2.JoinWithDot([]string{constants.DEFAULT, processId})
						_, err = processIdWfMappingKV.Put(ctx, partitionedProcessId, workflowProcessBytes)
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to save updated process workflow mapping def ", "err", err, "process.Id", processId, "workflowName", workflowName)
							continue
						}

						//get rid of the old entry
						err = processIdWfMappingKV.Delete(ctx, processId)
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to delete old partition wf mapping ", "err", err, "process.Id", processId, "workflowName", workflowName)
							continue
						}
					}

					//idempotently update msgType, if key not found, log, continue
					for _, m := range wf.Messages {
						messageName := m.Name
						messageTypeEntry, err := wfMessageTypesKV.Get(ctx, messageName)
						if err != nil {
							if !errors.Is(err, jetstream.ErrKeyNotFound) {
								//if we can't get the messagetype due to ErrKeyNotFound it might be because we've already updated the messagetype entry
								//if it's any other reason, we probably should fail updating the workflow name record in wf ver
								markWfNameRecordSuccessfullyMigrated = false
							}
							slog.Error("failed to get message type ", "err", err, "messageName", messageName, "workflowName", workflowName)
							continue
						}

						partitionedMessageName := common2.JoinWithDot([]string{constants.DEFAULT, messageName})

						_, err = wfMessageTypesKV.Put(ctx, partitionedMessageName, messageTypeEntry.Value())
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to update message type ", "err", err, "partitionedMessageName", partitionedMessageName, "workflowName", workflowName)
							continue
						}

						err = wfMessageTypesKV.Delete(ctx, messageName)
						if err != nil {
							markWfNameRecordSuccessfullyMigrated = false
							slog.Error("failed to delete old message type ", "err", err, "messageName", messageName, "workflowName", workflowName)
							continue
						}

					}

					//update the wf.Partition as the last step
					wf.Partition = constants.DEFAULT
					updatedWfBytes, err := proto.Marshal(wf)
					if err != nil {
						markWfNameRecordSuccessfullyMigrated = false
						slog.Error("failed to marshall updated workflow ", "err", err, "workflowName", workflowName)
						continue
					}
					_, err = wfDef.Put(ctx, vr.Id, updatedWfBytes)
					if err != nil {
						markWfNameRecordSuccessfullyMigrated = false
						slog.Error("failed to persist updated workflow ", "err", err, "vr.Id", vr.Id, "workflowName", workflowName)
						continue
					}

				}

				if markWfNameRecordSuccessfullyMigrated {
					//update the workflow version key prefix
					//this marks an entry as "complete"
					//delete the old entry
					partitionedWorkflowName := common2.JoinWithDot([]string{constants.DEFAULT, workflowName})
					_, err = workflowVersionKV.Put(ctx, partitionedWorkflowName, workflowVersions.Value())
					if err != nil {
						slog.Error("failed to persist updated workflow versions against partitioned name", "err", err, "partitionedWorkflowName", partitionedWorkflowName, "workflowName", workflowName)
						continue
					}

					err = workflowVersionKV.Delete(ctx, workflowName)
					if err != nil {
						slog.Error("failed to delete old workflow versions", "err", err, "workflowName", workflowName)
						continue
					}
				}
			}

		}

		//upgrade any shar runtime data
		if strings.HasSuffix(bucketName, messages.KvMessages) {
			err := migrateWorkflowMessages(ctx, js, bucketName)
			if err != nil {
				return fmt.Errorf("migrate workflow messages: %w", err)
			}
		}

		if strings.HasSuffix(bucketName, messages.KvExecution) {
			err := migrateExecutions(ctx, js, bucketName)
			if err != nil {
				return fmt.Errorf("migrate executions: %w", err)
			}
		}

		if strings.HasSuffix(bucketName, messages.KvProcessInstance) {
			err := migrateProcessInstances(ctx, js, bucketName)
			if err != nil {
				return fmt.Errorf("migrate process instances: %w", err)
			}
		}
	}

	return nil
}

func migrateProcessInstances(ctx context.Context, js jetstream.JetStream, processInstanceBucketName string) error {
	processInstancesKV, err := js.KeyValue(ctx, processInstanceBucketName)
	if err != nil {
		return fmt.Errorf("migrateProcessInstances: get the process instances bucket name: %w", err)
	}

	processInstanceKeyLister, err := processInstancesKV.ListKeys(ctx)
	if err != nil {
		return fmt.Errorf("migrateProcessInstances: get the process instances key lister: %w", err)
	}

	for processInstanceKey := range processInstanceKeyLister.Keys() {
		processInstanceEntry, err := processInstancesKV.Get(ctx, processInstanceKey)
		if err != nil {
			slog.Error("migrateProcessInstances: failed to get process instance entry", "err", err, "processInstanceKey", processInstanceKey)
			continue
		}
		processInstance := &model.ProcessInstance{}
		err = proto.Unmarshal(processInstanceEntry.Value(), processInstance)
		if err != nil {
			slog.Error("migrateProcessInstances: unmarshal process instance entry", "err", err, "processInstanceKey", processInstanceKey)
			continue
		}

		processInstance.Partition = constants.DEFAULT
		piBytes, err := proto.Marshal(processInstance)
		if err != nil {
			slog.Error("migrateProcessInstances: marshal process instance entry", "err", err, "processInstanceKey", processInstanceKey)
			continue
		}
		_, err = processInstancesKV.Put(ctx, processInstanceKey, piBytes)
		if err != nil {
			slog.Error("migrateProcessInstances: put process instance entry", "err", err)
			continue
		}
	}

	return nil
}

func migrateExecutions(ctx context.Context, js jetstream.JetStream, executionsBucketName string) error {
	executionsKV, err := js.KeyValue(ctx, executionsBucketName)
	if err != nil {
		return fmt.Errorf("migrateExecutions: failed to get messages bucket: %w", err)
	}
	executionKeys, err := executionsKV.ListKeys(ctx)
	if err != nil {
		return fmt.Errorf("migrateExecutions: failed to execution keys: %w", err)
	}

	for key := range executionKeys.Keys() {
		executionEntry, err := executionsKV.Get(ctx, key)
		if err != nil {
			slog.Error("migrateExecutions: failed to get execution by key", "key", key, "err", err)
		}
		execution := &model.Execution{}
		err = proto.Unmarshal(executionEntry.Value(), execution)
		if err != nil {
			slog.Error("migrateExecutions: failed to unmarshal execution entry", "key", key, "err", err)
		}
		execution.Partition = constants.DEFAULT
		executionBytes, err := proto.Marshal(execution)
		if err != nil {
			slog.Error("migrateExecutions: failed to marshal execution entry", "key", key, "err", err)
		}
		_, err = executionsKV.Put(ctx, key, executionBytes)
		if err != nil {
			slog.Error("migrateExecutions: failed to put execution entry", "key", key, "err", err)
		}
	}

	return nil
}

func migrateWorkflowMessages(ctx context.Context, js jetstream.JetStream, messagesBucketName string) error {
	messagesKV, err := js.KeyValue(ctx, messagesBucketName)
	if err != nil {
		return fmt.Errorf("migrateWorkflowMessages: failed to get messages bucket: %w", err)
	}

	messageKeys, err := messagesKV.ListKeys(ctx)
	if err != nil {
		return fmt.Errorf("migrateWorkflowMessages: failed to get message keys: %w", err)
	}

	for messageKey := range messageKeys.Keys() {
		message, err := messagesKV.Get(ctx, messageKey)
		if err != nil {
			slog.Error("migrateWorkflowMessages: failed to get message", "err", err, "messageKey", messageKey)
			continue
		}

		if !strings.HasPrefix(messageKey, constants.DEFAULT) {
			partitionedMessageKey := common2.JoinWithDot([]string{constants.DEFAULT, messageKey})
			_, err := messagesKV.Put(ctx, partitionedMessageKey, message.Value())
			if err != nil {
				slog.Error("migrateWorkflowMessages: failed to put message", "err", err, "messageKey", messageKey)
				continue
			}
			err = messagesKV.Delete(ctx, messageKey)
			if err != nil {
				slog.Error("migrateWorkflowMessages: failed to delete message", "err", err, "messageKey", messageKey)
				continue
			}
		}
	}

	return nil
}
