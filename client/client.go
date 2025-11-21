package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/go-version"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"github.com/vmihailenco/msgpack/v5"
	"gitlab.com/shar-workflow/shar/client/parser"
	task2 "gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/cache"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/logx"
	middleware2 "gitlab.com/shar-workflow/shar/common/middleware"
	"gitlab.com/shar-workflow/shar/common/setup/upgrader"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/task"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	version2 "gitlab.com/shar-workflow/shar/common/version"
	"gitlab.com/shar-workflow/shar/common/workflow"
	"gitlab.com/shar-workflow/shar/internal"
	api2 "gitlab.com/shar-workflow/shar/internal/client/api"
	comm "gitlab.com/shar-workflow/shar/internal/common"
	"gitlab.com/shar-workflow/shar/internal/common/client"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	"gitlab.com/shar-workflow/shar/model"
	errors2 "gitlab.com/shar-workflow/shar/server/errors"
	"gitlab.com/shar-workflow/shar/server/errors/keys"
	"gitlab.com/shar-workflow/shar/server/messages"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// HeartBeatInterval defines the time between client heartbeats.
const HeartBeatInterval = 1 * time.Second

type jobClient struct {
	cl                *Client
	jobID             string
	activityID        string
	processInstanceID string
	executionID       string
	originalInputs    *model.ClientVars
	originalOutputs   *model.ClientVars
}

// Log logs to the span related to this jobClient instance.
// Deprecated: Use Logger or LoggerWith methods to obtain a logger instance.
func (c *jobClient) Log(ctx context.Context, level slog.Level, message string, attrs map[string]string) error {
	return c.cl.clientLog(ctx, c.jobID, level, message, attrs)
}

func (c *jobClient) Logger() *slog.Logger {
	return c.loggerWith(c.cl.serviceLogger)
}

func (c *jobClient) loggerWith(logger *slog.Logger) *slog.Logger {
	return slogWith(logger, c.executionID, c.processInstanceID, c.activityID, c.jobID)
}

func (c *jobClient) OriginalVars() (inputVars model.Vars, outputVars model.Vars) { // nolint
	inputVars = c.originalInputs
	outputVars = c.originalOutputs
	return
}

func (c *jobClient) Headers(ctx context.Context) (map[string]string, error) {
	h, err := c.cl.GetProcessInstanceHeaders(ctx, c.processInstanceID)
	if err != nil {
		return nil, fmt.Errorf("get process instance headers: %w", err)
	}
	return h, nil
}

func (c *jobClient) CreateTraceSpan(ctx context.Context, spanName string) (context.Context, trace.Span) {
	tel := global_telemetry.Get(ctx)
	return tel.TracerProvider.Tracer("").Start(ctx, spanName)
}

func (c *jobClient) Namespace(ctx context.Context) string {
	if v := ctx.Value(internal.ProxiedForNamespace); v != nil {
		return v.(string)
	}
	return c.cl.ns
}

func slogWith(logger *slog.Logger, executionID, processInstanceID, activityID, jobID string) *slog.Logger {
	return logger.With(
		slog.String(keys.ExecutionID, executionID),
		slog.String(keys.ProcessInstanceID, processInstanceID),
		slog.String(keys.ActivityID, activityID),
		slog.String(keys.JobID, jobID),
	)
}

type messageClient struct {
	cl                *Client
	jobID             string
	activityID        string
	processInstanceID string
	executionID       string
	partition         string
}

// SendMessage sends a Workflow Message into the SHAR engine
func (c *messageClient) SendMessage(ctx context.Context, name string, key any, vars model.Vars) error {
	return c.cl.SendMessageWithPartition(ctx, c.partition, name, key, vars)
}

func (c *messageClient) Headers(ctx context.Context) (map[string]string, error) {
	h, err := c.cl.GetProcessInstanceHeaders(ctx, c.processInstanceID)
	if err != nil {
		return nil, fmt.Errorf("get process instance headers: %w", err)
	}
	return h, nil
}

// Log logs to the span related to this messageClient instance.
// Deprecated: Use Logger or LoggerWith methods to obtain a logger instance.
func (c *messageClient) Log(ctx context.Context, level slog.Level, message string, attrs map[string]string) error {
	return c.cl.clientLog(ctx, c.jobID, level, message, attrs)
}

func (c *messageClient) Logger() *slog.Logger {
	return c.LoggerWith(c.cl.logger)
}

func (c *messageClient) LoggerWith(logger *slog.Logger) *slog.Logger {
	return slogWith(logger, c.executionID, c.processInstanceID, c.activityID, c.jobID)
}

func (c *messageClient) CreateTraceSpan(ctx context.Context, spanName string) (context.Context, trace.Span) {
	tel := global_telemetry.Get(ctx)
	return tel.TracerProvider.Tracer("").Start(ctx, spanName)
}

func (c *messageClient) Namespace(ctx context.Context) string {
	if v := ctx.Value(internal.ProxiedForNamespace); v != nil {
		return v.(string)
	}
	return c.cl.ns
}

// Client implements a SHAR client capable of listening for service task activations, listening for Workflow Messages, and integrating with the API
type Client struct {
	id                              string
	host                            string
	js                              jetstream.JetStream
	SvcTasks                        map[string]*task2.FnDef `json:"svc_tasks,omitempty"`
	con                             *nats.Conn
	MsgSender                       map[string]*task2.FnDef `json:"msg_sender,omitempty"`
	storageType                     jetstream.StorageType
	ns                              string
	listenTasks                     map[string]struct{}
	msgListenTasks                  map[string]struct{}
	listenTaskSets                  map[string]struct{}
	fatalErrorListeners             map[string]task2.FatalErrorListenerFn
	txJS                            jetstream.JetStream
	txCon                           *nats.Conn
	concurrency                     int
	ExpectedCompatibleServerVersion *version.Version `json:"expected_compatible_server_version,omitempty"`
	ExpectedServerVersion           *version.Version `json:"expected_server_version,omitempty"`
	version                         *version.Version
	noRecovery                      bool
	closer                          chan struct{}
	shutdownOnce                    sync.Once
	sig                             chan os.Signal
	processing                      atomic.Int64
	noOSSig                         bool
	telemetryConfig                 telemetry.Config
	SendMiddleware                  []middleware2.Send    `json:"send_middleware,omitempty"`
	ReceiveMiddleware               []middleware2.Receive `json:"receive_middleware,omitempty"`
	cache                           cache.Backend[string, any]
	taskSpec                        map[string]*model.TaskSpec
	logger                          *slog.Logger
	tracer                          trace.Tracer
	serviceLogger                   *slog.Logger
	otelResource                    *resource.Resource
	otelServiceName                 string
	zone                            string
}

// New creates a new SHAR client instance
func New(option ...ConfigurationOption) *Client {
	serviceName := "shar-client"

	ctx := context.WithValue(context.Background(), ctxkey.Service, serviceName)
	if err := global_telemetry.Setup(ctx, serviceName); err != nil {
		panic(err)
	}
	ver, err := version.NewVersion(version2.Version)
	if err != nil {
		panic(err)
	}
	host, err := os.Hostname()
	if err != nil {
		panic(err)
	}
	ristrettoCache, err := cache.NewRistrettoCacheBackend[string, any]()
	if err != nil {
		panic(fmt.Errorf("create ristretto cache: %w", err))
	}
	c := &Client{
		id:                              ksuid.New().String(),
		host:                            host,
		storageType:                     jetstream.FileStorage,
		SvcTasks:                        make(map[string]*task2.FnDef),
		MsgSender:                       make(map[string]*task2.FnDef),
		listenTasks:                     make(map[string]struct{}),
		msgListenTasks:                  make(map[string]struct{}),
		listenTaskSets:                  make(map[string]struct{}),
		fatalErrorListeners:             make(map[string]task2.FatalErrorListenerFn),
		taskSpec:                        make(map[string]*model.TaskSpec),
		ns:                              constants.DEFAULT,
		concurrency:                     10,
		version:                         ver,
		ExpectedCompatibleServerVersion: upgrader.GetCompatibleVersion(),
		closer:                          make(chan struct{}),
		sig:                             make(chan os.Signal),
		telemetryConfig:                 telemetry.Config{Enabled: false},
		SendMiddleware:                  make([]middleware2.Send, 0),
		ReceiveMiddleware:               make([]middleware2.Receive, 0),
		cache:                           ristrettoCache,
		logger:                          global_telemetry.DefaultLogger(ctx, true),
		tracer:                          global_telemetry.Get(ctx).TracerProvider.Tracer(""),
		otelServiceName:                 serviceName,
		otelResource:                    resource.Default(),
		zone:                            constants.DEFAULT,
	}

	for _, i := range option {
		i(c)
	}

	if err := global_telemetry.SetupWithResource(ctx, c.otelServiceName, c.otelResource); err != nil {
		panic(err)
	}
	tCtx := context.WithValue(ctx, ctxkey.Service, c.otelServiceName)
	c.serviceLogger = global_telemetry.DefaultLogger(tCtx, true)
	return c
}

// Dial instructs the client to connect to a NATS server.
func (c *Client) Dial(ctx context.Context, natsURL string, opts ...ConnectOption) error {
	ctx, span := c.tracer.Start(ctx, "Dial")
	defer span.End()
	telCfg, err := global_telemetry.GetTelemetryEnvironment()
	if err != nil {
		return fmt.Errorf("get telemetry config: %w", err)
	}
	if telCfg.TracesEnabled {
		c.SendMiddleware = append(c.SendMiddleware,
			telemetry.CtxSpanToNatsMsgMiddleware(),
		)
		c.ReceiveMiddleware = append(c.ReceiveMiddleware,
			telemetry.NatsMsgToCtxWithSpanMiddleware(),
		)
	}
	c.ReceiveMiddleware = append(c.ReceiveMiddleware, c.retryNotifier)

	c.ReceiveMiddleware = append(c.ReceiveMiddleware,
		c.namespaceProxy,
	)
	dialOptions := &ConnectOptions{}
	opts = append(opts, WithNatsOption(nats.MaxReconnects(-1)))
	for _, opt := range opts {
		opt(dialOptions)
	}

	n, err := nats.Connect(natsURL, dialOptions.natsOptions...)
	if err != nil {
		return c.clientErr(context.Background(), err)
	}
	if err := common.CheckVersion(ctx, n); err != nil {
		return fmt.Errorf("check NATS version: %w", err)
	}
	txnc, err := nats.Connect(natsURL, dialOptions.natsOptions...)
	if err != nil {
		return c.clientErr(context.Background(), err)
	}

	var js jetstream.JetStream
	if dialOptions.jetStreamDomain != "" {
		js2, err := jetstream.NewWithDomain(n, dialOptions.jetStreamDomain)
		if err != nil {
			return c.clientErr(context.Background(), err)
		}
		js = js2
	} else {
		js2, err := jetstream.New(n)
		if err != nil {
			return c.clientErr(context.Background(), err)
		}
		js = js2
	}

	var txJS jetstream.JetStream
	if dialOptions.jetStreamDomain != "" {
		txJS2, err := jetstream.NewWithDomain(n, dialOptions.jetStreamDomain)
		if err != nil {
			return c.clientErr(context.Background(), err)
		}
		txJS = txJS2
	} else {
		txJS2, err := jetstream.New(n)
		if err != nil {
			return c.clientErr(context.Background(), err)
		}
		txJS = txJS2
	}
	c.js = js
	c.txJS = txJS
	c.con = n
	c.txCon = txnc
	_, err = c.GetServerVersion(ctx)
	if err != nil {
		return fmt.Errorf("server version: %w", err)
	}

	return nil
}

// DeprecateTaskSpec deprecates a task spec by name.
func (c *Client) DeprecateTaskSpec(ctx context.Context, name string) error {
	ctx, span := c.tracer.Start(ctx, "DeprecateTaskSpec")
	defer span.End()
	req := &model.DeprecateServiceTaskRequest{
		Name: name,
	}
	res := &model.DeprecateServiceTaskResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIDeprecateServiceTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	if !res.Success {
		return &ErrTaskInUse{Err: fmt.Errorf("attempt to deprectate a task in use"), Usage: res.Usage}
	}
	return nil
}

// StoreTask stores a task specification, and assigns the generated ID to the task metadata.
func (c *Client) StoreTask(ctx context.Context, spec *model.TaskSpec) error {
	ctx, span := c.tracer.Start(ctx, "StoreTask")
	defer span.End()
	id, err := c.registerServiceTask(ctx, spec)
	if err != nil {
		return fmt.Errorf("store task: %w", err)
	}
	spec.Metadata.Uid = id
	c.logger.DebugContext(ctx, "stored "+spec.Kind, "type", spec.Metadata.Type, "id", spec.Metadata.Uid)
	return nil
}

// RegisterTaskFunction registers a service task function.
// If the service task spec has no UID then it will be calculated and written to the Metadata.Uid field.
func (c *Client) RegisterTaskFunction(ctx context.Context, spec *model.TaskSpec, fn task2.ServiceFn) error {
	ctx, span := c.tracer.Start(ctx, "RegisterTaskFunction")
	defer span.End()
	def := &task2.FnDef{
		Type: task2.ExecutionTypeVars,
	}
	if fn != nil {
		def.Fn = fn
	}
	if err := c.registerTaskFunction(ctx, spec, def); err != nil {
		return fmt.Errorf("register task function: %w", err)
	}
	return nil
}

func (c *Client) registerTaskFunction(_ context.Context, spec *model.TaskSpec, def *task2.FnDef) error {
	if spec.Metadata == nil {
		return fmt.Errorf("task metadata is nil")
	}
	if spec.Metadata.Uid == "" {
		uid, err := task.CreateUID(spec)
		if err != nil {
			return fmt.Errorf("create uid: %w", err)
		}
		spec.Metadata.Uid = uid
	}
	if def.Fn != nil {
		if _, ok := c.SvcTasks[spec.Metadata.Uid]; ok {
			return fmt.Errorf("task '%s' already registered: %w", spec.Metadata.Type, errors2.ErrServiceTaskAlreadyRegistered)
		}
		c.SvcTasks[spec.Metadata.Uid] = def
		c.taskSpec[spec.Metadata.Uid] = spec

		if spec.Metadata.ServiceTaskSetName != nil {
			c.listenTaskSets[*spec.Metadata.ServiceTaskSetName] = struct{}{}
		} else {
			c.listenTasks[spec.Metadata.Uid] = struct{}{}
		}
	}
	return nil
}

// RegisterMessageSender registers a function that requires support for sending Workflow Messages
func (c *Client) RegisterMessageSender(ctx context.Context, workflowName string, messageName string, sender task2.SenderFn) error {
	partition := constants.DEFAULT
	return c.RegisterMessageSenderWithPartition(ctx, partition, workflowName, messageName, sender)
}

// RegisterMessageSenderWithPartition registers a function that requires support for sending Workflow Messages for the given partition name
func (c *Client) RegisterMessageSenderWithPartition(ctx context.Context, partition string, workflowName string, messageName string, sender task2.SenderFn) error {
	_, span := c.tracer.Start(ctx, "RegisterMessageSender")
	defer span.End()
	if _, ok := c.MsgSender[comm.MessageIdentifier(partition, workflowName, messageName)]; ok {
		return fmt.Errorf("message sender '%s' already registered: %w", messageName, errors2.ErrMessageSenderAlreadyRegistered)
	}
	c.MsgSender[comm.MessageIdentifier(partition, workflowName, messageName)] = &task2.FnDef{
		Type:      task2.ExecutionTypeVars,
		Fn:        sender,
		Partition: partition,
	}
	c.msgListenTasks[comm.MessageIdentifier(partition, workflowName, messageName)] = struct{}{}
	return nil
}

// Listen starts processing the client message queues.
func (c *Client) Listen(ctx context.Context) error {
	ctx, span := c.tracer.Start(ctx, "Listen")
	defer span.End()
	if err := c.listen(ctx); err != nil {
		return c.clientErr(ctx, err)
	}
	c.listenTerm(ctx)
	if err := c.listenFatalError(ctx); err != nil {
		return c.clientErr(ctx, err)
	}
	if err := c.startHeart(ctx); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

func (c *Client) listen(ctx context.Context) error {
	ctx = context.WithValue(ctx, ctxkey.SharNamespace, c.ns)
	ctx = context.WithValue(ctx, ctxkey.Service, "shar-client")
	tasks := make([]string, 0, len(c.listenTasks)+len(c.msgListenTasks))
	for uid := range c.listenTasks {
		tasks = append(tasks, uid)
	}
	for messageName := range c.msgListenTasks {
		tasks = append(tasks, messageName)
	}

	svcFnExecutor := func(ctx context.Context, trackingID string, job *model.WorkflowState, def *task2.FnDef, inVars model.Vars) (model.Vars, error) {
		switch def.Type {
		case task2.ExecutionTypeVars:
			id := common.TrackingID(job.Id)
			pidCtx := context.WithValue(ctx, client.InternalProcessInstanceId, job.ProcessInstanceId)
			pidCtx = context.WithValue(pidCtx, client.InternalExecutionId, job.ExecutionId)
			pidCtx = context.WithValue(pidCtx, client.InternalActivityId, id.ParentID())
			pidCtx = context.WithValue(pidCtx, client.InternalTaskId, id.ID())
			pidCtx = client.ReParentSpan(pidCtx, job)
			jc := &jobClient{
				cl:                c,
				activityID:        id.ParentID(),
				executionID:       job.ExecutionId,
				processInstanceID: job.ProcessInstanceId,
				jobID:             id.ID(),
			}
			if job.State == model.CancellationState_compensating {
				var err error
				jc.originalInputs, jc.originalOutputs, err = c.getCompensationVariables(ctx, job.ProcessInstanceId, job.Compensation.ForTrackingId)
				if err != nil {
					return model.NewVars(), fmt.Errorf("get compensation variables: %w", err)
				}
			}
			svcFn := def.Fn.(task2.ServiceFn)
			pidCtx = context.WithValue(pidCtx, ctxkey.Service, c.otelServiceName)
			v, err := svcFn(pidCtx, jc, inVars)
			if err != nil {
				return v, fmt.Errorf("execute service task: %w", err)
			}
			return v, nil
			/* Typed Execution
			case task2.ExecutionTypeTyped:
				id := common.TrackingID(job.Id)
				pidCtx := context.WithValue(ctx, client.InternalProcessInstanceId, job.ProcessInstanceId)
				pidCtx = context.WithValue(pidCtx, client.InternalExecutionId, job.ExecutionId)
				pidCtx = context.WithValue(pidCtx, client.InternalActivityId, id.ParentID())
				pidCtx = context.WithValue(pidCtx, client.InternalTaskId, id.ID())
				pidCtx = client.ReParentSpan(pidCtx, job)
				revMapping := make(map[string]string, len(def.OutMapping))
				for k, v := range def.OutMapping {
					revMapping[v] = k
				}
				fn := reflect.TypeOf(def.Fn)
				x := fn.In(2)
				t := coerceVarsToType(x, inVars, def.InMapping)
				em := t.Elem().Interface()
				fmt.Println(em)
				vl := reflect.ValueOf(def.Fn)
				jc := &jobClient{
					cl:                c,
					jobID:             id.ID(),
					processInstanceID: job.ProcessInstanceId,
					activityID:        id.ParentID(),
					executionID:       job.ExecutionId,
				}
				params := []reflect.Value{
					reflect.ValueOf(pidCtx),
					reflect.ValueOf(jc),
					reflect.ValueOf(em),
				}
				out := vl.Call(params)
				str := out[0].Interface()
				if err := out[1].Interface(); err != nil {
					return model.NewVars(), fmt.Errorf("execute task: %w", err.(error))
				}
				newVars := model.NewVars()
				outType := reflect.TypeOf(str)
				nf := outType.NumField()
				for i := 0; i < nf; i++ {
					typ := outType.Field(i)
					nm := typ.Name
					var v any
					if typ.Type.Kind() == reflect.Struct {
						v = structs.Map(reflect.ValueOf(str).Field(i).Interface())

					} else {
						v = out[i].Field(i).Interface()
					}
					//newVars[revMapping[nm]] = v
					fmt.Println(revMapping[nm], v)
				}
				return newVars, nil

			*/
		default:
			return model.NewVars(), fmt.Errorf("bad execution type: %d", def.Type)
		}
	}

	svcFnLocator := func(job *model.WorkflowState) (*task2.FnDef, error) {
		fnDef, ok := c.SvcTasks[job.ExecuteVersion] //this is task uid
		if !ok {
			err := fmt.Errorf("service task '%s' not found", job.ExecuteVersion)
			c.logger.ErrorContext(ctx, "find service function", "error", err, slog.String("fn", *job.Execute))
			return nil, fmt.Errorf("find service task function: %w", errors2.ErrWorkflowFatal{Err: err})
		}
		return fnDef, nil
	}

	msgFnLocator := func(job *model.WorkflowState) (*task2.FnDef, error) {
		partition := job.Partition
		if partition == "" {
			partition = constants.DEFAULT
		}
		messageIdentifier := comm.MessageIdentifier(partition, job.WorkflowName, *job.Execute)
		sendFn, ok := c.MsgSender[messageIdentifier]
		if !ok {
			return nil, fmt.Errorf("msg send task '%s' not found", messageIdentifier)
		}
		return sendFn, nil
	}

	msgFnExecutor := func(ctx context.Context, trackingID string, job *model.WorkflowState, def *task2.FnDef, inVars model.Vars) error {
		switch def.Type {
		case task2.ExecutionTypeVars:
			fn := def.Fn.(task2.SenderFn)
			if err := fn(ctx, &messageClient{
				cl: c, jobID: trackingID,
				executionID:       job.ExecutionId,
				processInstanceID: job.ProcessInstanceId,
				activityID:        common.TrackingID(job.Id).ParentID(),
				partition:         def.Partition,
			}, inVars); err != nil {
				c.logger.WarnContext(ctx, "nats listener", "error", err)
				return err
			}
			return nil
		default:
			return fmt.Errorf("bad execution type: %d", def.Type)
		}
	}

	workflowErrorHandler := func(ctx context.Context, ns string, trackingID string, taskId string, errorCode string, binVars []byte) (*model.HandleWorkflowErrorResponse, error) {
		taskSpec, ok := c.taskSpec[taskId]
		if !ok {
			return nil, fmt.Errorf("get task spec: %w", errors2.ErrWorkflowFatal{Err: fmt.Errorf("task '%s' not found", taskId)})
		}
		if taskSpec.Events == nil || taskSpec.Events.Error == nil {
			return nil, errors2.ErrWorkflowFatal{Err: fmt.Errorf("task does not define any errors")}
		}
		var errOk bool
		for _, e := range taskSpec.Events.Error {
			if e.Code == errorCode {
				errOk = true
				break
			}
		}
		if !errOk {
			return nil, errors2.ErrWorkflowFatal{Err: fmt.Errorf("task '%s' does not define error '%s'", taskId, errorCode)}
		}
		res := &model.HandleWorkflowErrorResponse{}
		req := &model.HandleWorkflowErrorRequest{TrackingId: trackingID, ErrorCode: errorCode, Vars: binVars}
		ctx = subj.SetNS(ctx, ns)
		if err2 := api2.Call(ctx, c.txCon, messages.APIHandleWorkflowError, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err2 != nil {
			// TODO: This isn't right.  If this call fails it assumes it is handled!
			retErr := fmt.Errorf("handle workflow error: %w", err2)
			return nil, logx.Err(ctx, "handle a workflow error", retErr, slog.Any("workflowError", errorCode))
		}
		return res, nil
	}

	params := client.ServiceTaskProcessParams{
		SvcFnExecutor:    svcFnExecutor,
		SvcFnLocator:     svcFnLocator,
		MsgFnLocator:     msgFnLocator,
		SvcTaskCompleter: c.completeServiceTask,
		MsgSendCompleter: c.completeSendMessage,
		MsgFnExecutor:    msgFnExecutor,
		WfErrorHandler:   workflowErrorHandler,
		PiErrorCanceller: c.cancelProcessInstanceWithError,
	}

	for _, taskUid := range tasks {
		spec := c.taskSpec[taskUid]
		if spec == nil {
			slog.Info("msg sender", "c.MsgSender", c.MsgSender)
			spec = &model.TaskSpec{
				Version: "1.0",
				Kind:    "MessageSender",
				Metadata: &model.TaskMetadata{
					Uid:  taskUid, //This is the message name in the format partition_wfName_messageName
					Type: taskUid,
				},
			}
		}
		durable, subject, err := c.getConsumer(ctx, spec)
		if err != nil {
			return fmt.Errorf("get consumer for task '%s': %w", taskUid, err)
		}
		c.logger.DebugContext(ctx, "listening for tasks", "subject", durable)
		consumer, err := c.js.Consumer(ctx, constants.WORKFLOW_STREAM, durable)
		if err != nil {
			return fmt.Errorf("get consumer '%s': %w", durable, err)
		}
		cInf, err := consumer.Info(ctx)
		if err != nil {
			return fmt.Errorf("listen obtaining consumer info for %s: %w", durable, err)
		}
		ackTimeout := cInf.Config.AckWait
		err = common.Process(ctx, c.js, constants.WORKFLOW_STREAM, "jobExecute", c.closer, subject, durable, c.concurrency, c.ReceiveMiddleware, client.ClientProcessFn(ackTimeout, &c.processing, c.noRecovery, c, params), c.signalFatalErr, common.WithBackoffFn(c.backoff))
		fmt.Println("TSK LISTENING TO:", subject)
		if err != nil {
			return fmt.Errorf("connect to service task consumer: %w", err)
		}
	}

	for serviceTaskSetName := range c.listenTaskSets {
		var global bool
		var j int
		for _, i := range c.taskSpec {
			if i.Metadata.ServiceTaskSetName != nil && *i.Metadata.ServiceTaskSetName == serviceTaskSetName {
				j++
				if j == 1 {
					global = i.Behaviour != nil && i.Behaviour.Global
				} else {
					newGlobal := i.Behaviour != nil && i.Behaviour.Global
					if newGlobal != global {
						return fmt.Errorf("service task set '%s' has multiple task specs with different global values", serviceTaskSetName)
					}
				}
			}
		}
		durable, subject, err := c.getConsumer(ctx, &model.TaskSpec{
			Kind: "ServiceTaskSet",
			Metadata: &model.TaskMetadata{
				ServiceTaskSetName: &serviceTaskSetName,
			},
			Behaviour: &model.TaskBehaviour{
				Global: global,
			},
		})
		if err != nil {
			return fmt.Errorf("get consumer for task set '%s': %w", serviceTaskSetName, err)
		}
		c.logger.InfoContext(ctx, "listening for task service set", "consumer name", durable)
		consumer, err := c.js.Consumer(ctx, constants.WORKFLOW_STREAM, durable)
		if err != nil {
			return fmt.Errorf("get consumer '%s': %w", durable, err)
		}
		cInf, err := consumer.Info(ctx)
		if err != nil {
			return fmt.Errorf("listen obtaining consumer info for %s: %w", durable, err)
		}

		serviceTaskSetSubject := fmt.Sprintf(messages.WorkflowJobServiceTaskSetExecuteWild, c.ns, serviceTaskSetName, "."+c.zone, "*")
		fmt.Println("TSK LISTENING TO:", "\n", serviceTaskSetSubject, "\n", subject)
		ackTimeout := cInf.Config.AckWait
		err = common.Process(ctx, c.js, constants.WORKFLOW_STREAM, "jobExecute", c.closer, serviceTaskSetSubject, durable, c.concurrency, c.ReceiveMiddleware, client.ClientProcessFn(ackTimeout, &c.processing, c.noRecovery, c, params), c.signalFatalErr, common.WithBackoffFn(c.backoff))
		if err != nil {
			return fmt.Errorf("connect to service task set consumer: %w", err)
		}

	}

	return nil
}

func (c *Client) signalFatalErr(ctx context.Context, state *model.WorkflowState, log *slog.Logger) {
	res := &model.HandleWorkflowFatalErrorResponse{}
	req := &model.HandleWorkflowFatalErrorRequest{WorkflowState: state, HandlingStrategy: model.HandlingStrategy_Pause}
	ctx = c.setNS(ctx, c.ns)

	if err2 := api2.Call(ctx, c.txCon, messages.APIHandleWorkflowFatalError, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err2 != nil {
		retErr := fmt.Errorf("handle workflow fatal error: %w", err2)
		log.Error("handle a workflow fatal error call failed", "err", retErr)
	}
}

func defaultPreProcessMessageFn(client *Client) func(ctx context.Context, msg jetstream.Msg) context.Context {
	fmt.Println("MSG")
	return func(ctx context.Context, msg jetstream.Msg) context.Context {
		ctx = context.WithValue(ctx, ctxkey.Service, client.otelServiceName)
		for _, middlewareFn := range client.ReceiveMiddleware {
			var err error
			if ctx, err = middlewareFn(ctx, msg); err != nil {
				global_telemetry.DefaultLogger(ctx, true).Error("process middleware", "error", err, "middleware", reflect.TypeOf(middlewareFn).Name())
				continue
			}
		}
		return ctx
	}
}

func (c *Client) listenFatalError(ctx context.Context) error {
	for processId, fatalErrorMessageHandlerFn := range c.fatalErrorListeners {
		messageSpec := common.MessageSpec{
			MessageDescription:  "fatal error",
			FilterSubject:       subj.NS(messages.WorkflowSystemProcessFatalError, c.ns) + "." + processId,
			MaxConcurrency:      4,
			PreProcessMessageFn: defaultPreProcessMessageFn(c),
			HandleMsgFn:         fatalErrorMessageHandlerFn,
		}

		dependencies := common.HandlerDependencies{
			Js:     c.js,
			Closer: c.closer,
			Logger: c.logger,
		}
		err := common.Handle(ctx, dependencies, messageSpec)
		if err != nil {
			return fmt.Errorf("initialising message handler for %s:%w", messageSpec.MessageDescription, err)
		}
	}
	return nil
}

// GetTaskSpecVersions returns the version IDs associated with the named task spec.
func (c *Client) GetTaskSpecVersions(ctx context.Context, name string) ([]string, error) {
	ctx, span := c.tracer.Start(ctx, "GetTaskSpecVersions")
	defer span.End()
	res := &model.GetTaskSpecVersionsResponse{}
	req := &model.GetTaskSpecVersionsRequest{Name: name}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetTaskSpecVersions, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.Versions.Id, nil
}

func (c *Client) completeServiceTask(ctx context.Context, trackingID string, newVars model.Vars, compensating bool) error {
	ev, err := newVars.Encode(ctx)
	if err != nil {
		return fmt.Errorf("decode variables for complete service task: %w", err)
	}
	res := &model.CompleteServiceTaskResponse{}
	req := &model.CompleteServiceTaskRequest{TrackingId: trackingID, Vars: ev, Compensating: compensating}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APICompleteServiceTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

func (c *Client) completeSendMessage(ctx context.Context, trackingID string, newVars model.Vars) error {
	ev, err := newVars.Encode(ctx)
	if err != nil {
		return fmt.Errorf("decode variables for complete send message: %w", err)
	}
	res := &model.CompleteSendMessageResponse{}
	req := &model.CompleteSendMessageRequest{TrackingId: trackingID, Vars: ev}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APICompleteSendMessageTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// LoadBPMNWorkflowFromBytes loads, parses, and stores a BPMN workflow in SHAR. Returns the uuid uniquely identifying the workflow.
func (c *Client) LoadBPMNWorkflowFromBytes(ctx context.Context, loadParams LoadWorkflowParams) (string, error) {
	ctx, span := c.tracer.Start(ctx, "LoadBPMNWorkflowFromBytes")
	defer span.End()
	rdr := bytes.NewReader(loadParams.WorkflowBPMN)
	wf, err := parser.Parse(ctx, &expression.ExprEngine{}, loadParams.Name, rdr)
	if err != nil {
		return "", c.clientErr(ctx, err)
	}

	hdr, err := headerToBytes(loadParams.LaunchHeaders)
	if err != nil {
		return "", fmt.Errorf("encode headers as bytes: %w", err)
	}
	wf.AutoLaunchHeaders = hdr
	wfID, err := c.loadWorkflow(ctx, loadParams.Partition, wf)
	if err != nil {
		return "", c.clientErr(ctx, err)
	}
	return wfID, err
}

func (c *Client) loadWorkflow(ctx context.Context, partition string, wf *model.Workflow) (string, error) {
	res := &model.StoreWorkflowResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIStoreWorkflow, c.ExpectedCompatibleServerVersion, c.SendMiddleware, &model.StoreWorkflowRequest{Workflow: wf, Partition: partition}, res); err != nil {
		return "", c.clientErr(ctx, err)
	}
	return res.WorkflowId, nil
}

// HasWorkflowDefinitionChanged - given a workflow name and a BPMN xml, return true if the resulting definition is different.
func (c *Client) HasWorkflowDefinitionChanged(ctx context.Context, name string, b []byte) (bool, error) {
	partition := constants.DEFAULT
	return c.HasWorkflowDefinitionChangedWithPartition(ctx, name, partition, b)
}

// HasWorkflowDefinitionChangedWithPartition - given a workflow name and partition and a BPMN xml, return true if the resulting definition is different.
func (c *Client) HasWorkflowDefinitionChangedWithPartition(ctx context.Context, name string, partition string, b []byte) (bool, error) {
	ctx, span := c.tracer.Start(ctx, "HasWorkflowDefinitionChanged")
	defer span.End()
	versions, err := c.GetWorkflowVersions(ctx, name)
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			return true, nil
		}
		return false, err
	}
	rdr := bytes.NewReader(b)
	wf, err := parser.Parse(ctx, &expression.ExprEngine{}, name, rdr)
	if err != nil {
		return false, c.clientErr(ctx, err)
	}

	wf, err = c.ResolveWorkflow(ctx, wf)
	if err != nil {
		return false, c.clientErr(ctx, err)
	}

	wf.Partition = partition
	hash, err := workflow.GetHash(wf)
	if err != nil {
		return false, c.clientErr(ctx, err)
	}
	return !bytes.Equal(versions[len(versions)-1].Sha256, hash), nil
}

// GetWorkflowVersions - returns a list of versions for a given workflow.
func (c *Client) GetWorkflowVersions(ctx context.Context, name string) ([]*model.WorkflowVersion, error) {
	partition := constants.DEFAULT
	return c.GetWorkflowVersionsForPartition(ctx, name, partition)
}

// GetWorkflowVersionsForPartition - returns a list of versions for a given workflow name and partition.
func (c *Client) GetWorkflowVersionsForPartition(ctx context.Context, name string, partition string) ([]*model.WorkflowVersion, error) {
	ctx, span := c.tracer.Start(ctx, "GetWorkflowVersions")
	defer span.End()
	req := &model.GetWorkflowVersionsRequest{
		Name:      name,
		Partition: partition,
	}
	res := &model.WorkflowVersion{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.WorkflowVersion, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIGetWorkflowVersions, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.WorkflowVersion) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// GetWorkflow - retrieves a workflow model given its ID
func (c *Client) GetWorkflow(ctx context.Context, id string) (*model.Workflow, error) {
	ctx, span := c.tracer.Start(ctx, "GetWorkflow")
	defer span.End()
	getWorkflowFn := func() (*model.Workflow, error) {
		req := &model.GetWorkflowRequest{
			Id: id,
		}
		res := &model.GetWorkflowResponse{}
		ctx = c.setNS(ctx, c.ns)
		if err := api2.Call(ctx, c.txCon, messages.APIGetWorkflow, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
			return nil, c.clientErr(ctx, err)
		}
		return res.Definition, nil
	}
	wf, err := cache.Cacheable(id, getWorkflowFn, c.cache)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve workflow: %w", err)
	}

	return wf, nil
}

// GetTaskSpecUsage returns a report outlining task spec usage in executable and executing workflows.
func (c *Client) GetTaskSpecUsage(ctx context.Context, id string) (*model.TaskSpecUsageReport, error) {
	ctx, span := c.tracer.Start(ctx, "GetTaskSpecUsage")
	defer span.End()
	req := &model.GetTaskSpecUsageRequest{
		Id: id,
	}
	res := &model.TaskSpecUsageReport{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetTaskSpecUsage, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res, nil
}

// CancelProcessInstance cancels a running Process Instance.
func (c *Client) CancelProcessInstance(ctx context.Context, processInstanceId string) error {
	ctx, span := c.tracer.Start(ctx, "CancelProcessInstance")
	defer span.End()
	return c.cancelProcessInstanceWithError(ctx, processInstanceId, nil)
}

func (c *Client) cancelProcessInstanceWithError(ctx context.Context, processInstanceID string, wfe *model.Error) error {
	res := &model.CancelProcessInstanceResponse{}
	req := &model.CancelProcessInstanceRequest{
		Id:    processInstanceID,
		State: model.CancellationState_errored,
		Error: wfe,
	}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APICancelProcessInstance, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// ListExecution gets a list of running executions by workflow name.
func (c *Client) ListExecution(ctx context.Context, name string) ([]*model.ListExecutionItem, error) {
	partition := constants.DEFAULT

	return c.ListExecutionWithPartition(ctx, name, partition)
}

// ListExecutionWithPartition gets a list of running executions by workflow name and partition.
func (c *Client) ListExecutionWithPartition(ctx context.Context, name string, partition string) ([]*model.ListExecutionItem, error) {
	ctx, span := c.tracer.Start(ctx, "ListExecution")
	defer span.End()
	req := &model.ListExecutionRequest{WorkflowName: name, Partition: partition}
	res := &model.ListExecutionItem{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.ListExecutionItem, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIListExecution, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.ListExecutionItem) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// LaunchProcess launches a new process within a workflow/BPMN definition. It returns the execution Id of the launched process and the workflow id of the
// BPMN definition containing the process
func (c *Client) LaunchProcess(ctx context.Context, launchParams LaunchParams) (executionId string, workflowId string, er error) {
	ctx, span := c.tracer.Start(ctx, "LaunchProcess")
	defer span.End()
	if launchParams.ProcessID == "" {
		return "", "", fmt.Errorf("process id is required")
	}

	if launchParams.Vars == nil {
		launchParams.Vars = model.NewVars()
	}

	ev, err := launchParams.Vars.Encode(ctx)
	if err != nil {
		er = fmt.Errorf("encode variables for launch workflow: %w", err)
		return
	}

	b, err := headerToBytes(launchParams.LaunchHeaders)
	if err != nil {
		return "", "", fmt.Errorf("encode headers as bytes: %w", err)
	}

	req := &model.LaunchWorkflowRequest{ProcessId: launchParams.ProcessID, Vars: ev, Headers: b, Partition: launchParams.Partition}
	res := &model.LaunchWorkflowResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APILaunchProcess, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		er = c.clientErr(ctx, err)
		return
	}
	executionId = res.ExecutionId
	workflowId = res.WorkflowId
	return
}

func headerToBytes(header LaunchHeaders) ([]byte, error) {
	if len(header) == 0 {
		return []byte{}, nil
	}
	b, err := msgpack.Marshal(header)
	if err != nil {
		return []byte{}, fmt.Errorf("encode headers: %w", err)
	}
	return b, nil
}

// ListExecutableProcesses gets a list of executable processes.
func (c *Client) ListExecutableProcesses(ctx context.Context) ([]*model.ListExecutableProcessesItem, error) {
	ctx, span := c.tracer.Start(ctx, "ListExecutableProcesses")
	defer span.End()
	req := &model.ListExecutableProcessesRequest{}
	res := &model.ListExecutableProcessesItem{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.ListExecutableProcessesItem, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIListExecutableProcess, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.ListExecutableProcessesItem) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// ListWorkflows gets a list of launchable workflow in SHAR.
func (c *Client) ListWorkflows(ctx context.Context) ([]*model.ListWorkflowResponse, error) {
	partition := constants.DEFAULT
	return c.ListWorkflowsForPartition(ctx, partition)
}

// ListWorkflowsForPartition gets a list of launchable workflow in SHAR for the given partition.
func (c *Client) ListWorkflowsForPartition(ctx context.Context, partition string) ([]*model.ListWorkflowResponse, error) {
	ctx, span := c.tracer.Start(ctx, "ListWorkflows")
	defer span.End()
	req := &model.ListWorkflowsRequest{Partition: partition}
	res := &model.ListWorkflowResponse{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.ListWorkflowResponse, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIListWorkflows, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.ListWorkflowResponse) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// ListExecutionProcesses lists the current process IDs for an Execution.
func (c *Client) ListExecutionProcesses(ctx context.Context, id string) (*model.ListExecutionProcessesResponse, error) {
	ctx, span := c.tracer.Start(ctx, "ListExecutionProcesses")
	defer span.End()
	req := &model.ListExecutionProcessesRequest{Id: id}
	res := &model.ListExecutionProcessesResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIListExecutionProcesses, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res, nil
}

// GetProcessInstanceStatus lists the current workflow states for a process instance.
func (c *Client) GetProcessInstanceStatus(ctx context.Context, id string) ([]*model.ProcessHistoryEntry, error) {
	ctx, span := c.tracer.Start(ctx, "GetProcessInstanceStatus")
	defer span.End()
	req := &model.GetProcessInstanceStatusRequest{Id: id}
	res := &model.ProcessHistoryEntry{}
	ctx = c.setNS(ctx, c.ns)

	result := make([]*model.ProcessHistoryEntry, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIGetProcessInstanceStatus, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.ProcessHistoryEntry) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// SendMessage sends a Workflow Message to a specific workflow instance
func (c *Client) SendMessage(ctx context.Context, messageName string, key any, mvars model.Vars) error {
	partition := constants.DEFAULT
	return c.SendMessageWithPartition(ctx, partition, messageName, key, mvars)
}

// SendMessageWithPartition sends a Workflow Message to a specific workflow instance for a partition
func (c *Client) SendMessageWithPartition(ctx context.Context, partition string, messageName string, key any, mvars model.Vars) error {
	ctx, span := c.tracer.Start(ctx, "SendMessage")
	defer span.End()
	skey := fmt.Sprintf("%+v", key)
	b, err := mvars.Encode(ctx)
	if err != nil {
		return fmt.Errorf("encode variables for send message: %w", err)
	}
	req := &model.SendMessageRequest{Partition: partition, Name: messageName, CorrelationKey: skey, Vars: b}
	res := &model.SendMessageResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APISendMessage, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

func (c *Client) clientErr(_ context.Context, err error) error {
	return fmt.Errorf("client error: %w", err)
}

// RegisterFatalErrorListener registers a fatal err callback fn
func (c *Client) RegisterFatalErrorListener(processId string, fatalErrListener task2.FatalErrorListenerFn) {
	c.fatalErrorListeners[processId] = fatalErrListener
}

// GetProcessHistory gets the history for a process.
func (c *Client) GetProcessHistory(ctx context.Context, processInstanceId string) ([]*model.ProcessHistoryEntry, error) {
	ctx, span := c.tracer.Start(ctx, "GetProcessHistory")
	defer span.End()
	req := &model.GetProcessHistoryRequest{Id: processInstanceId}
	res := &model.ProcessHistoryEntry{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.ProcessHistoryEntry, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIGetProcessHistory, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.ProcessHistoryEntry) error {
		result = append(result, val)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

// GetFatalErrors calls the api endpoint to retrieve FatalErrors given a key prefix of <workflowName>.<executionId>.<processInstanceId>
func (c *Client) GetFatalErrors(ctx context.Context, wfName string, workflowId string, executionId string, processInstanceId string) ([]*model.FatalError, error) {
	partition := constants.DEFAULT

	return c.GetFatalErrorsForPartition(ctx, wfName, workflowId, executionId, processInstanceId, partition)
}

// GetFatalErrorsForPartition calls the api endpoint to retrieve FatalErrors given a key prefix of <partition>.<workflowName>.<executionId>.<processInstanceId>
func (c *Client) GetFatalErrorsForPartition(ctx context.Context, wfName string, workflowId string, executionId string, processInstanceId string, partition string) ([]*model.FatalError, error) {
	ctx, span := c.tracer.Start(ctx, "GetFatalErrors")
	defer span.End()
	req := &model.GetFatalErrorRequest{WfName: wfName, WfId: workflowId, ExecutionId: executionId, ProcessInstanceId: processInstanceId, Partition: partition}
	res := &model.FatalError{}
	ctx = c.setNS(ctx, c.ns)
	result := make([]*model.FatalError, 0)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIGetFatalErrors, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(fatalErr *model.FatalError) error {
		result = append(result, fatalErr)
		return nil
	})
	if err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return result, nil
}

func (c *Client) clientLog(ctx context.Context, trackingID string, level slog.Level, message string, attrs map[string]string) error {
	k := common.KSuidTo128bit(trackingID)
	req := &model.LogRequest{
		Hostname:   c.host,
		ClientId:   c.id,
		TrackingId: k[:],
		Level:      int64(level),
		Time:       time.Now().UnixMicro(),
		Source:     model.LogSource_logSourceClient,
		Message:    message,
		Attributes: attrs,
	}
	res := &model.LogResponse{}
	ctx = c.setNS(ctx, c.ns)
	vals := make([]any, 0)
	for key, v := range attrs {
		vals = append(vals, slog.String(key, v))
	}
	c.logger.Log(ctx, level, message, vals...)
	if err := api2.Call(ctx, c.txCon, messages.APILog, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// GetJob returns a Job given a tracking ID
func (c *Client) GetJob(ctx context.Context, id string) (*model.WorkflowState, error) {
	ctx, span := c.tracer.Start(ctx, "GetJob")
	defer span.End()
	req := &model.GetJobRequest{JobId: id}
	res := &model.GetJobResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetJob, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.Job, nil
}

// GetServerVersion returns the current server version, erroring if it is not compatible.
func (c *Client) GetServerVersion(ctx context.Context) (*version.Version, error) {
	ctx, span := c.tracer.Start(ctx, "GetServerVersion")
	defer span.End()
	req := &model.GetVersionInfoRequest{
		ClientVersion:     c.version.String(),
		CompatibleVersion: c.ExpectedCompatibleServerVersion.String(),
	}
	res := &model.GetVersionInfoResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.con, messages.APIGetVersionInfo, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, fmt.Errorf("get version info: %w", err)
	}

	sv, err := version.NewVersion(res.ServerVersion)
	if err != nil {
		return nil, fmt.Errorf("get server version info: %w", err)
	}
	cv, err := version.NewVersion(res.MinCompatibleVersion)
	if err != nil {
		return nil, fmt.Errorf("get server version info: %w", err)
	}
	c.ExpectedServerVersion = sv

	if !res.Connect {
		return sv, fmt.Errorf("incompatible client version: client must be %s", cv.String())
	}

	ok, cv2 := upgrader.IsCompatible(cv)
	if !ok {
		return sv, fmt.Errorf("incompatible server version: %s server must be %s", sv.String(), cv2.String())
	}
	return sv, nil
}

// GetServerVersionInfo returns the current server version information.
func (c *Client) GetServerVersionInfo(ctx context.Context) (*model.GetVersionInfoResponse, error) {
	ctx, span := c.tracer.Start(ctx, "GetServerVersionInfo")
	defer span.End()
	req := &model.GetVersionInfoRequest{
		ClientVersion:     c.version.String(),
		CompatibleVersion: c.ExpectedCompatibleServerVersion.String(),
	}
	res := &model.GetVersionInfoResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.con, messages.APIGetVersionInfo, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, fmt.Errorf("get server version info: %w", err)
	}
	return res, nil
}
func (c *Client) registerServiceTask(ctx context.Context, spec *model.TaskSpec) (string, error) {
	req := &model.RegisterTaskRequest{
		Spec: spec,
	}
	res := &model.RegisterTaskResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIRegisterTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return "", c.clientErr(ctx, err)
	}
	return res.Uid, nil
}

// GetTaskSpecByUID gets a versioned task spec by its UID
func (c *Client) GetTaskSpecByUID(ctx context.Context, uid string) (*model.TaskSpec, error) {
	ctx, span := c.tracer.Start(ctx, "GetTaskSpecByUID")
	defer span.End()
	req := &model.GetTaskSpecRequest{
		Uid: uid,
	}
	res := &model.GetTaskSpecResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetTaskSpec, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.Spec, nil
}

// ListTaskSpecs lists active and optionally deprecated task specs.
func (c *Client) ListTaskSpecs(ctx context.Context, includeDeprecated bool) ([]*model.TaskSpec, error) {
	ctx, span := c.tracer.Start(ctx, "ListTaskSpecs")
	defer span.End()
	req := &model.ListTaskSpecUIDsRequest{
		IncludeDeprecated: includeDeprecated,
	}
	res := &model.ListTaskSpecUIDsResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIListTaskSpecUIDs, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}

	ret := make([]*model.TaskSpec, 0, len(res.Uid))

	for _, i := range res.Uid {
		ts, err := c.GetTaskSpecByUID(ctx, i)
		if err != nil {
			return nil, fmt.Errorf("list task specs: get task spec '%s': %w", i, err)
		}
		ret = append(ret, ts)
	}
	return ret, nil
}

// ResolveWorkflow - returns a list of versions for a given workflow.
func (c *Client) ResolveWorkflow(ctx context.Context, workflow *model.Workflow) (*model.Workflow, error) {
	ctx, span := c.tracer.Start(ctx, "ResolveWorkflow")
	defer span.End()
	if workflow.Partition == "" {
		workflow.Partition = constants.DEFAULT
	}
	req := &model.ResolveWorkflowRequest{
		Workflow: workflow,
	}
	res := &model.ResolveWorkflowResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIResolveWorkflow, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.Workflow, nil
}

// GetTaskUIDFromSpec returns a UID (string) based on a deterministic algorithm from a TaskSpec.
func (c *Client) GetTaskUIDFromSpec(spec *model.TaskSpec) (string, error) {
	uid, err := task.CreateUID(spec)
	if err != nil {
		return "", fmt.Errorf("create uid: %w", err)
	}
	return uid, nil
}

func (c *Client) heartbeat(ctx context.Context) error {
	req := &model.HeartbeatRequest{
		Host: c.host,
		Id:   c.id,
		Time: time.Now().UnixMilli(),
	}
	res := &model.HeartbeatResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIHeartbeat, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

func (c *Client) startHeart(ctx context.Context) error {
	go func() {
		for {
			select {
			case <-c.closer:
				return
			default:

			}
			if err := c.heartbeat(ctx); err != nil {
				c.logger.DebugContext(ctx, "heartbeat", "error", err)
			}
			time.Sleep(HeartBeatInterval)
		}
	}()
	return nil
}

// Shutdown stops message processing and waits for processing messages gracefully.
func (c *Client) Shutdown() {
	c.shutdownOnce.Do(func() {
		close(c.closer)
		for {
			if c.processing.Load() == 0 {
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
	})
}

func (c *Client) listenTerm(ctx context.Context) {
	if !testing.Testing() && !c.noOSSig {
		signal.Notify(c.sig, syscall.SIGTERM, syscall.SIGINT)
		go func() {
			for {
				select {
				case <-c.closer:
					return
				case <-c.sig:
					c.Shutdown()
					os.Exit(0)
				}
			}
		}()
	}
}

func (c *Client) getCompensationVariables(ctx context.Context, processInstanceId string, trackingId string) (*model.ClientVars, *model.ClientVars, error) {
	req1 := &model.GetCompensationInputVariablesRequest{
		ProcessInstanceId: processInstanceId,
		TrackingId:        trackingId,
	}
	res1 := &model.GetCompensationInputVariablesResponse{}

	req2 := &model.GetCompensationOutputVariablesRequest{
		ProcessInstanceId: processInstanceId,
		TrackingId:        trackingId,
	}
	res2 := &model.GetCompensationOutputVariablesResponse{}

	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetCompensationInputVariables, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req1, res1); err != nil {
		return nil, nil, c.clientErr(ctx, err)
	}
	if err := api2.Call(ctx, c.txCon, messages.APIGetCompensationOutputVariables, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req2, res2); err != nil {
		return nil, nil, c.clientErr(ctx, err)
	}
	in := model.NewVars()
	if err := in.Decode(ctx, res1.Vars); err != nil {
		return nil, nil, c.clientErr(ctx, err)
	}
	out := model.NewVars()
	if err := out.Decode(ctx, res2.Vars); err != nil {
		return nil, nil, c.clientErr(ctx, err)
	}
	return in, out, nil
}

func (c *Client) retryNotifier(ctx context.Context, msg jetstream.Msg) (context.Context, error) {
	md, err := msg.Metadata()
	if err != nil {
		return nil, fmt.Errorf("retryNotifier get metadata: %w", err)
	}

	if strings.Contains(msg.Subject(), messages.StateJobExecute) && md.NumDelivered > 1 {
		state := &model.WorkflowState{}
		if err := proto.Unmarshal(msg.Data(), state); err != nil {
			return nil, fmt.Errorf("retry notifier: %w", err)
		}
		// get the workflow this task belongs to
		wf, err := c.GetWorkflow(ctx, state.WorkflowId)
		if err != nil {
			if errors.Is(err, errors2.ErrWorkflowNotFound) {
				slog.ErrorContext(ctx, "retry notification get workflow", "error", err)
			}
			return nil, fmt.Errorf("get workflow: %w", err)
		}
		elem := common.SeekElement(wf, state.ElementId)

		// and extract the retry behaviour
		retryBehaviour := elem.RetryBehaviour

		newSubj := strings.Replace(msg.Subject(), ".Job.Execute.", ".Job.Retry.", 1)
		newMsg := nats.NewMsg(newSubj)
		newMsg.Header.Add("RetryCount", strconv.FormatUint(md.NumDelivered, 10))
		newMsg.Header.Add("RetryMax", strconv.Itoa(int(retryBehaviour.Number)))
		newMsg.Data = msg.Data()
		if err := c.con.PublishMsg(newMsg); err != nil {
			return nil, fmt.Errorf("publish retry notification: %w", err)
		}
	}
	return ctx, nil
}

// GetProcessInstanceHeaders retrieves the headers attached to a specific process instance. It takes a context and
// the ID of the process instance as input. It returns a map of string headers (LaunchHeaders) and an error.
// The LaunchHeaders type represents a map of string headers that can be attached to a process when it is launched,
func (c *Client) GetProcessInstanceHeaders(ctx context.Context, processInstanceID string) (LaunchHeaders, error) {
	ctx, span := c.tracer.Start(ctx, "GetProcessInstanceHeaders")
	defer span.End()
	req := &model.GetProcessHeadersRequest{
		ProcessInstanceID: processInstanceID,
	}
	res := &model.GetProcessHeadersResponse{}
	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIGetProcessInstanceHeaders, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.Headers, nil
}

// Retry will attempt re-execution of the fatally errored service task with elementId in the processInstanceId
func (c *Client) Retry(ctx context.Context, processInstanceId string, elementId string, vars []byte) error {
	ctx, span := c.tracer.Start(ctx, "Retry")
	defer span.End()
	return c.RetryFromPriorElement(ctx, processInstanceId, elementId, vars, "")
}

// RetryFromPriorElement will attempt re-execution of the fatally errored service task with elementId in the processInstanceId from the priorElementId
func (c *Client) RetryFromPriorElement(ctx context.Context, processInstanceId string, elementId string, vars []byte, priorElementId string) error {
	ctx, span := c.tracer.Start(ctx, "RetryFromPriorElement")
	defer span.End()
	req := &model.RetryActivityRequest{
		ProcessInstanceId: processInstanceId,
		ElementId:         elementId,
		Vars:              vars,
		PriorElementId:    priorElementId,
	}
	res := &model.RetryActivityResponse{}

	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIRetry, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// EnableWorkflowExecution will enable the workflow with the name to be executed
func (c *Client) EnableWorkflowExecution(ctx context.Context, workflowName string) error {
	partition := constants.DEFAULT
	return c.EnableWorkflowExecutionWithPartition(ctx, workflowName, partition)
}

// EnableWorkflowExecutionWithPartition will enable the workflow with the name and partition to be executed
func (c *Client) EnableWorkflowExecutionWithPartition(ctx context.Context, workflowName string, partition string) error {
	ctx, span := c.tracer.Start(ctx, "EnableWorkflowExecution")
	defer span.End()
	req := &model.EnableWorkflowRequest{WorkflowName: workflowName, Partition: partition}
	res := &model.EnableWorkflowResponse{}

	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIEnableWorkflow, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// DisableWorkflowExecution will stop the workflow with the name from being executed
func (c *Client) DisableWorkflowExecution(ctx context.Context, workflowName string) error {
	partition := constants.DEFAULT

	return c.DisableWorkflowExecutionWithPartition(ctx, workflowName, partition)
}

// DisableWorkflowExecutionWithPartition will stop the workflow with the name and partition from being executed
func (c *Client) DisableWorkflowExecutionWithPartition(ctx context.Context, workflowName string, partition string) error {
	ctx, span := c.tracer.Start(ctx, "DisableWorkflowExecution")
	defer span.End()
	req := &model.DisableWorkflowRequest{WorkflowName: workflowName, Partition: partition}
	res := &model.DisableWorkflowResponse{}

	ctx = c.setNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIDisableWorkflow, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// PauseServiceTask pauses a service task ided by uid
func (c *Client) PauseServiceTask(ctx context.Context, uid string) error {
	req := &model.PauseServiceTaskRequest{Uid: uid}
	res := &model.PauseServiceTaskResponse{}

	ctx = subj.SetNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIPauseServiceTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// ResumeServiceTask resumes a service task ided by uid
func (c *Client) ResumeServiceTask(ctx context.Context, uid string) error {
	req := &model.ResumeServiceTaskRequest{Uid: uid}
	res := &model.ResumeServiceTaskResponse{}

	ctx = subj.SetNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIResumeServiceTask, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return c.clientErr(ctx, err)
	}
	return nil
}

// PruneWorkflowVersions deletes inactive workflow versions
func (c *Client) PruneWorkflowVersions(ctx context.Context, workflowName string) ([]string, error) {
	partition := constants.DEFAULT
	return c.PruneWorkflowVersionsForPartition(ctx, workflowName, partition)
}

// PruneWorkflowVersionsForPartition deletes inactive workflow versions for a particular partition
func (c *Client) PruneWorkflowVersionsForPartition(ctx context.Context, workflowName string, partition string) ([]string, error) {
	ctx, span := c.tracer.Start(ctx, "PruneWorkflowVersions")
	defer span.End()
	req := &model.PruneWorkflowVersionsRequest{WorkflowName: workflowName, Partition: partition}
	res := &model.PruneWorkflowVersionsResponse{}
	ctx = subj.SetNS(ctx, c.ns)
	if err := api2.Call(ctx, c.txCon, messages.APIPruneWorkflowVersions, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return nil, c.clientErr(ctx, err)
	}
	return res.WorkflowVersion, nil
}

func (c *Client) namespaceProxy(ctx context.Context, msg jetstream.Msg) (context.Context, error) {
	msgNS := msg.Headers().Get(header.SharNamespace)
	if msgNS != c.ns {
		ctx = context.WithValue(ctx, internal.ProxiedForNamespace, msgNS)
	}
	return ctx, nil
}

func (c *Client) setNS(ctx context.Context, n string) context.Context {
	if v := ctx.Value(internal.ProxiedForNamespace); v != nil {
		return subj.SetNS(ctx, v.(string))
	}
	return subj.SetNS(ctx, n)
}

func (c *Client) getConsumer(ctx context.Context, spec *model.TaskSpec) (string, string, error) {
	req := &model.EnsureTaskSubjectRequest{Task: spec, Zone: constants.DEFAULT}
	res := &model.EnsureTaskSubjectResponse{}
	if err := api2.Call(ctx, c.txCon, messages.APIEnsureTaskSubject, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res); err != nil {
		return "", "", fmt.Errorf("get consumer name: %w", err)
	}
	return res.Durable, res.Subject, nil
}

// ListNamespaces retrieves a list of all available namespaces from the server and returns them as a slice of strings.
func (c *Client) ListNamespaces(ctx context.Context) ([]string, error) {
	req := &model.ListNamespacesRequest{}
	res := &model.Namespace{}
	result := make([]string, 0)
	ctx = c.setNS(ctx, c.ns)
	err := api2.CallReturnStream(ctx, c.txCon, messages.APIListNamespaces, c.ExpectedCompatibleServerVersion, c.SendMiddleware, req, res, func(val *model.Namespace) error {
		result = append(result, val.Name)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	return result, nil
}
