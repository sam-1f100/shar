package integration_support

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/client"
	task2 "gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/client/taskutil"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	ns "gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/common/watch"
	"go.opentelemetry.io/otel/codes"

	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	model2 "gitlab.com/shar-workflow/shar/internal/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/telemetry/config"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/common/authn"
	"gitlab.com/shar-workflow/shar/common/authz"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
	server2 "gitlab.com/shar-workflow/shar/telemetry/server"
	zensvr "gitlab.com/shar-workflow/shar/zen-shar/server"
	"google.golang.org/protobuf/proto"
)

const (
	// NATS_SERVER_IMAGE_URL_ENV_VAR_NAME is the name of the env var containing the nats image URL
	NATS_SERVER_IMAGE_URL_ENV_VAR_NAME = "NATS_SERVER_IMAGE_URL"
	// SHAR_SERVER_IMAGE_URL_ENV_VAR_NAME is the name of the env var containing the shar server image URL
	SHAR_SERVER_IMAGE_URL_ENV_VAR_NAME = "SHAR_SERVER_IMAGE_URL"
	// NATS_PERSIST_ENV_VAR_NAME is the name of the env var containing the flag determining whether nats data is persisted between tests
	NATS_PERSIST_ENV_VAR_NAME = "NATS_PERSIST"
)

// DefaultWait is the minimum time to wait for a test area to complete.
const DefaultWait = 40 * time.Second

var errDirtyKV = errors.New("KV contains values when expected empty")

// Integration - the integration test support framework.
type Integration struct {
	testNatsServer                zensvr.Server
	testSharServer                zensvr.Server
	FinalVars                     model.Vars
	Mx                            sync.Mutex
	Cooldown                      time.Duration
	testTelemetry                 *server2.Server
	WithTrace                     bool
	traceSub                      *tracer.OpenTrace
	NatsURL                       string // NatsURL is the default testing URL for the NATS host.
	TestRunnable                  func() (bool, string)
	testableUnitName              string
	setupContainerServersFailedFn func(string)
	telemtryFailedHandlerFn       func(error)
	authZFn                       authz.APIFunc
	authNFn                       authn.Check
}

// NewIntegrationT is used to construct an instance of Integration support used from the context of a test
func NewIntegrationT(t *testing.T, authZFn authz.APIFunc, authNFn authn.Check, trace bool, testRunnableFn func() (bool, string), spanExporter server2.Exporter) *Integration {
	ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-integration")
	if err := global_telemetry.Setup(ctx, "shar-integration"); err != nil {
		panic(err)
	}
	i := &Integration{}

	i.authZFn = authZFn
	i.authNFn = authNFn
	i.WithTrace = trace
	i.TestRunnable = testRunnableFn

	i.testableUnitName = t.Name()
	i.setupContainerServersFailedFn = func(failureMessage string) {
		t.Skip(failureMessage)
	}

	i.telemtryFailedHandlerFn = func(err error) {
		require.NoError(t, err)
	}

	return i
}

// NewIntegration is used to construct an instance of Integration support used from the context of a package
func NewIntegration(trace bool, packageName string, spanExporter server2.Exporter) *Integration {
	ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-integration")

	if err := global_telemetry.Setup(ctx, "shar-integration"); err != nil {
		panic(err)
	}

	slog.SetDefault(global_telemetry.DefaultLogger(ctx, true))

	slog.DebugContext(ctx, "Starting integration tests", "package", packageName)
	i := &Integration{}

	i.WithTrace = trace

	i.testableUnitName = packageName
	i.setupContainerServersFailedFn = func(failureMessage string) {
		panic("unable to start containerised integration test support: " + failureMessage)
	}

	i.telemtryFailedHandlerFn = func(err error) {
		if err != nil {
			panic("unable to initialise telemetry: " + err.Error())
		}
	}

	return i
}

// NewIntegrationWithAuth is used to construct an instance of Integration support used from the context of a package
func NewIntegrationWithAuth(trace bool, packageName string, authZFn authz.APIFunc, authNFn authn.Check, spanExporter server2.Exporter) *Integration {
	i := NewIntegration(trace, packageName, spanExporter)
	i.authZFn = authZFn
	i.authNFn = authNFn
	return i
}

// Setup - sets up the test NATS and SHAR servers.
func (s *Integration) Setup() {
	if s.TestRunnable != nil {
		runnable, skipReason := s.TestRunnable()
		if !runnable {
			s.setupContainerServersFailedFn(fmt.Sprintf("test skipped reason: %s", skipReason))
		}
	}

	if IsSharContainerised() && !IsNatsContainerised() {
		s.setupContainerServersFailedFn("invalid shar/nats server container/in process combination")
		// the combo of in container shar/in process nats will lead to problems as
		// in container shar will persist nats data to disk - an issue if subsequent tests
		// try to run against a nats instance that has previously written state to disk
		// This might cause issues as data from different tests might interfere with each other
	}

	if IsNatsPersist() && !IsNatsContainerised() {
		s.setupContainerServersFailedFn("NATS_PERSIST only usable with containerised nats")
	}
	s.FinalVars = model2.NewServerVars()

	zensvrOptions := []zensvr.ZenSharOptionApplyFn{
		zensvr.WithNoSplash(),
		zensvr.WithSharServerImageUrl(os.Getenv(SHAR_SERVER_IMAGE_URL_ENV_VAR_NAME)),
		zensvr.WithNatsServerImageUrl(os.Getenv(NATS_SERVER_IMAGE_URL_ENV_VAR_NAME)),
		zensvr.WithNoRecovery(),
	}

	if IsNatsPersist() {
		natsStateDirForTest := s.natsStateDirForTestableUnit(s.testableUnitName)
		zensvrOptions = append(zensvrOptions, zensvr.WithNatsPersistHostPath(natsStateDirForTest))
	}

	// zensvrOptions = append(zensvrOptions,zensvr.WithSharServerTelemetry("console"))
	ss, nmSpc, err := zensvr.GetServers(20, s.authZFn, s.authNFn, zensvrOptions...)
	//conn, err := nats.Connect(ns.GetEndPoint())
	//if err != nil {
	//	panic(err)
	//}
	//sharHandler := common.NewSharHandler(common.HandlerOptions{Level: level}, &common.NatsLogPublisher{
	//	conn: conn,
	//})

	s.NatsURL = fmt.Sprintf("nats://%s", nmSpc.GetEndPoint())

	if err != nil {
		panic(err)
	}
	if s.WithTrace {
		s.traceSub = tracer.Trace(s.NatsURL)
	}

	ctx := context.Background()
	n, err := nats.Connect(s.NatsURL)
	s.telemtryFailedHandlerFn(err)
	js, err := jetstream.New(n)
	s.telemtryFailedHandlerFn(err)
	cfg, err := config.GetEnvironment()
	s.telemtryFailedHandlerFn(err)
	cfg.NatsURL = s.NatsURL
	cfg.SplashEnabled = false

	s.testTelemetry = server2.New(ctx, n, js, jetstream.MemoryStorage, cfg)
	err = s.testTelemetry.Listen()
	s.telemtryFailedHandlerFn(err)

	s.testSharServer = ss
	s.testNatsServer = nmSpc

	fmt.Printf("Starting test support for %s\n", s.testableUnitName)
	fmt.Printf("\033[1;36m%s\033[0m", "> Setup completed\n")
}

func (s *Integration) natsStateDirForTestableUnit(name string) string {
	natsPersistHostRootForTest := fmt.Sprintf("%snats-store/%s/", os.Getenv("TMPDIR"), name)
	slog.Info(fmt.Sprintf("### natsPersistHostRootForTest is %s ", natsPersistHostRootForTest))

	// dir name is the dir creation time epoch millis, sorted asc, if it exists
	dataDirectories, err := os.ReadDir(natsPersistHostRootForTest)
	if err != nil {
		if os.IsNotExist(err) {
			dataDirectories = make([]os.DirEntry, 0)
		} else {
			panic(err)
		}
	}

	now := time.Now()
	oneHourAgo := now.Add(-(time.Second * 3600))
	windowStartEpochMillis := oneHourAgo.UnixMilli()
	var latestDir int64
	var keepLatest bool

	if len(dataDirectories) > 0 {
		latestCreationTimeEpochMillis, err := strconv.ParseInt(dataDirectories[len(dataDirectories)-1].Name(), 10, 64)
		if err != nil {
			panic(err)
		}
		if latestCreationTimeEpochMillis > windowStartEpochMillis {
			latestDir = latestCreationTimeEpochMillis
			keepLatest = true
		}
	}

	if latestDir == 0 { // there are no prior data dirs, need to create one
		latestDir = now.UnixMilli()
	}

	natsStateDirForTest := fmt.Sprintf("%s%d/", natsPersistHostRootForTest, latestDir)
	if err := os.MkdirAll(filepath.Dir(natsStateDirForTest), 0o777); err != nil {
		panic(fmt.Errorf("failed creating nats state dir: %w", err))
	}

	purgeOld(natsPersistHostRootForTest, dataDirectories, keepLatest)
	return natsStateDirForTest
}

func purgeOld(natsPersistHostRootForTest string, dataDirectories []os.DirEntry, keepLatest bool) {
	for i, dataDir := range dataDirectories {
		isLatest := i == (len(dataDirectories) - 1)
		if !isLatest || isLatest && !keepLatest {
			err := os.RemoveAll(fmt.Sprintf("%s%s", natsPersistHostRootForTest, dataDir.Name()))
			if err != nil {
				slog.Error(fmt.Sprintf("error while deleting data dir %s%s", natsPersistHostRootForTest, dataDir.Name()))
			}
		}
	}
}

// AssertCleanKV - ensures SHAR has cleans up after itself, and there are no records left in the KV.
func (s *Integration) AssertCleanKV(namespce string, t *testing.T, cooldown time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	var err error
	go func(ctx context.Context, cancel context.CancelFunc) {
		for {
			if ctx.Err() != nil {
				cancel()
				return
			}
			err = s.checkCleanKVFor(ctx, namespce, t)
			if err == nil {
				cancel()
				close(errs)
				return
			}
			if errors.Is(err, errDirtyKV) {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			errs <- err
			cancel()
			return
		}
	}(ctx, cancel)

	select {
	case err2 := <-errs:
		cancel()
		assert.NoError(t, err2, "KV not clean")
		return
	case <-time.After(cooldown):
		cancel()
		if err != nil {
			assert.NoErrorf(t, err, "KV not clean")
		}
		return
	}
}

func (s *Integration) checkCleanKVFor(ctx context.Context, namespace string, t *testing.T) error {
	js, err := s.GetJetstream()
	require.NoError(t, err)

	for n := range js.KeyValueStores(ctx).Status() {

		name := n.Bucket()
		if !strings.HasPrefix(name, namespace) {
			continue
		}

		kvs, err := js.KeyValue(ctx, name)
		require.NoError(t, err)
		keys, err := kvs.Keys(ctx)
		if err != nil && errors.Is(err, jetstream.ErrNoKeysFound) {
			continue
		}
		require.NoError(t, err)
		switch name {
		case ns.PrefixWith(namespace, messages.KvDefinition),
			ns.PrefixWith(namespace, messages.KvJob),
			ns.PrefixWith(namespace, messages.KvInstance),
			ns.PrefixWith(namespace, messages.KvProcessInstance),
			ns.PrefixWith(namespace, messages.KvVersion),
			ns.PrefixWith(namespace, messages.KvClientTaskID),
			ns.PrefixWith(namespace, "WORKFLOW_MSGID"),
			ns.PrefixWith(namespace, "WORKFLOW_MSGNAME"),
			ns.PrefixWith(namespace, messages.KvOwnerName),
			ns.PrefixWith(namespace, messages.KvOwnerID),
			ns.PrefixWith(namespace, messages.KvUserTask),
			ns.PrefixWith(namespace, messages.KvMessageTypes),
			ns.PrefixWith(namespace, messages.KvTaskSpec),
			ns.PrefixWith(namespace, messages.KvTaskSpecVersions),
			ns.PrefixWith(namespace, messages.KvProcess),
			ns.PrefixWith(namespace, messages.KvClients),
			ns.PrefixWith(namespace, messages.KvDepends):
			// noop
		default:
			if len(keys) > 0 {
				/*
					sc := spew.ConfigState{
						Indent:                  "\t",
						MaxDepth:                2,
						DisableMethods:          true,
						DisablePointerMethods:   true,
						DisablePointerAddresses: true,
						DisableCapacities:       true,
						ContinueOnMethod:        false,
						SortKeys:                false,
						SpewKeys:                true,
					}

					for _, i := range keys {
						p, err := kvs.Get(ctx, i)
						if err == nil {
							str := &model.WorkflowState{}
							err := proto.Unmarshal(p.Value(), str)
							if err == nil {
								fmt.Println("k=" + i)
								fmt.Println(kvs.Bucket())
								sc.Dump(str)
							} else {
								str := &model.MessageInstance{}
								err := proto.Unmarshal(p.Value(), str)
								if err == nil {
									fmt.Println(kvs.Bucket())
									sc.Dump(str)
								}
							}
						}
					}
				*/
				return fmt.Errorf("%d unexpected keys found in %s: %w", len(keys), name, errDirtyKV)
			}
		}
	}

	b, err := js.KeyValue(ctx, ns.PrefixWith(namespace, "WORKFLOW_USERTASK"))
	if err != nil && errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("checkCleanKV failed to get usertasks: %w", err)
	}

	keys, err := b.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		return fmt.Errorf("checkCleanKV failed to get user task keys: %w", err)
	}

	for _, k := range keys {
		bts, err := b.Get(ctx, k)
		if err != nil {
			return fmt.Errorf("checkCleanKV failed to get user task value: %w", err)
		}
		msg := &model.UserTasks{}
		err = proto.Unmarshal(bts.Value(), msg)
		if err != nil {
			return fmt.Errorf("checkCleanKV failed to unmarshal user task: %w", err)
		}
		if len(msg.Id) > 0 {
			return fmt.Errorf("unexpected UserTask %s found in WORKFLOW_USERTASK: %w", msg.Id, errDirtyKV)
		}
	}

	return nil
}

// Teardown - resposible for shutting down the integration test framework.
func (s *Integration) Teardown() {
	ctx := context.Background()
	slog.DebugContext(ctx, "Tearing down test")
	if s.WithTrace {
		s.traceSub.Close()
	}
	fmt.Println("TEARDOWN")
	if s.testTelemetry != nil {
		if err := s.testTelemetry.Shutdown(context.Background()); err != nil {
			fmt.Printf("failed to shutdown test telemetry processor: %v\n", err)
		}
	}
	s.testSharServer.Shutdown()
	s.testNatsServer.Shutdown()
	fmt.Println("NATS shut down")
	fmt.Printf("\033[1;36m%s\033[0m", "> Teardown completed\n")
	fmt.Printf("\n")
	if err := global_telemetry.Shutdown(ctx); err != nil {
		panic(fmt.Errorf("shutdown global telemetry processor: %w", err))
	}
}

// GetJetstream - fetches the test framework jetstream server for making test calls.
//
//goland:noinspection GoUnnecessarilyExportedIdentifiers
func (s *Integration) GetJetstream() (jetstream.JetStream, error) { //nolint:ireturn
	con, err := s.GetNats()
	if err != nil {
		return nil, fmt.Errorf("get NATS: %w", err)
	}
	js, err := jetstream.New(con)
	if err != nil {
		return nil, fmt.Errorf("obtain JetStream connection: %w", err)
	}
	return js, nil
}

// GetNats - fetches the test framework NATS server for making test calls.
//
//goland:noinspection GoUnnecessarilyExportedIdentifiers
func (s *Integration) GetNats() (*nats.Conn, error) {
	con, err := nats.Connect(s.NatsURL)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	return con, nil
}

// WaitForChan waits for a chan T with a duration timeout and runs the provided assertion functions.
func WaitForChan[T any](t *testing.T, c chan T, d time.Duration, assertions ...func(ele T)) {
	select {
	case ele := <-c:
		for _, a := range assertions {
			a(ele)
		}
		return
	case <-time.After(d):
		assert.Fail(t, "timed out waiting for completion")
		return
	}
}

// WaitForExpectedCompletions will wait up to timeout for expectedCompletions on the completion channel
func WaitForExpectedCompletions(t *testing.T, expectedCompletions int, completion chan struct{}, timeout time.Duration) {
	var c int
	for {
		select {
		case <-completion:
			c = c + 1
			if c == expectedCompletions {
				return
			} else {
				continue
			}
		case <-time.After(timeout):
			assert.Fail(t, fmt.Sprintf("###timed out waiting for completion. Expected %d, got %d", expectedCompletions, c))
			return
		}
	}
}

// IsSharContainerised determines whether tests are running against containerised shar server
func IsSharContainerised() bool {
	return os.Getenv(SHAR_SERVER_IMAGE_URL_ENV_VAR_NAME) != ""
}

// IsNatsContainerised determines whether tests are running against containerised nats server
func IsNatsContainerised() bool {
	return os.Getenv(NATS_SERVER_IMAGE_URL_ENV_VAR_NAME) != ""
}

// IsNatsPersist determines whether tests are persist nats data between executions
func IsNatsPersist() bool {
	return os.Getenv(NATS_PERSIST_ENV_VAR_NAME) == "true"
}

// GetPackageName retrieves the name of a package a particular struct is declared in
func GetPackageName(packageNameStruct any) string {
	fullPackageName := reflect.TypeOf(packageNameStruct).PkgPath()
	packageNameSegments := strings.Split(fullPackageName, "/")
	packageName := packageNameSegments[len(packageNameSegments)-1]
	return packageName
}

// RegisterTaskYamlFile is used by integration tests to register a service task and function from a YAML file.
// It first loads and registers the task using taskutil.LoadTaskFromYamlFile,
// and then registers the task function using taskutil.RegisterTaskFunctionFromYamlFile.
// It is not recommended to call the functions in succession in real world scenarios as it will cause a task version race condition.
// Instead, call taskutil.LoadTaskFromYamlFile from an external application, and use taskutil.RegisterTaskFunctionFromYamlFile
// inside the service task to register the function
func RegisterTaskYamlFile(ctx context.Context, cl *client.Client, filename string, fn task2.ServiceFn) (string, error) {
	if _, err := taskutil.LoadTaskFromYamlFile(ctx, cl, filename); err != nil {
		return "", fmt.Errorf("load task from yaml file: %w", err)
	}

	svcTaskUid, err := taskutil.RegisterTaskFunctionFromYamlFile(ctx, cl, filename, fn)
	if err != nil {
		return "", fmt.Errorf("register task function from yaml file: %w", err)
	}
	return svcTaskUid, nil
}

// ExpectedMessage desribes a subject to listen to, the proto message type to deser into and a ch signalling a message has arrived
type ExpectedMessage struct {
	T             *testing.T
	NatsUrl       string
	Subject       string
	CreateModelFn func() proto.Message
	MsgReceived   chan struct{}
}

// ListenForMsg subscribes to the subject and proto message described by expectedMessage
func ListenForMsg(expectedMessage ExpectedMessage) {
	natsConnection, err := nats.Connect(expectedMessage.NatsUrl)
	require.NoError(expectedMessage.T, err)

	_, err = natsConnection.Subscribe(expectedMessage.Subject, func(msg *nats.Msg) {
		t := expectedMessage.CreateModelFn()
		err2 := proto.Unmarshal(msg.Data, t)
		require.NoError(expectedMessage.T, err2)
		expectedMessage.MsgReceived <- struct{}{}
	})
	require.NoError(expectedMessage.T, err)
}

// TestContext provides a container for a trace.Span used to manage tracing within a testing context.
type TestContext struct {
	Span trace.Span
	t    *testing.T
}

// End terminates the current trace span associated with the TestContext, applying the provided options.
func (tc *TestContext) End(options ...trace.SpanEndOption) {
	if tc.t.Failed() {
		tc.Span.SetStatus(codes.Error, "test failed")
	}
	tc.Span.End(options...)
}

// CreateContext initializes a context and a trace span with testing attributes for integration tests.
func (s *Integration) CreateContext(ctx context.Context, t *testing.T) (context.Context, *TestContext) {
	n := t.Name()
	ctx = context.WithValue(ctx, ctxkey.Service, "shar-integration")
	newCtx, span := global_telemetry.Get(ctx).TracerProvider.Tracer("").
		Start(
			ctx,
			"Integration Test",
			trace.WithAttributes(
				attribute.KeyValue{
					Key:   "test-name",
					Value: attribute.StringValue(n),
				},
			),
			trace.WithSpanKind(trace.SpanKindClient),
		)
	return newCtx, &TestContext{Span: span, t: t}
}

// Wiretap waits for a specific message type to be received
type Wiretap struct {
	con *nats.Conn
	wt  chan *model.WorkflowState
	sub *nats.Subscription
	t   *testing.T
}

// Close shuts down a wiretap
func (w *Wiretap) Close() {
	err := w.sub.Unsubscribe()
	if err != nil {
		slog.Error(fmt.Sprintf("failed to unsubscribe wiretap: %v", err))
	}
	w.con.Close()
}

// AwaitReceived waits for a message on the wiretap,
func (w *Wiretap) AwaitReceived(duration time.Duration) *model.WorkflowState {
	var state *model.WorkflowState
	select {
	case <-time.After(duration):
		assert.Fail(w.t, "timed out waiting for completion")
		break
	case state = <-w.wt:
		assert.NotNil(w.t, state)
	}
	return state
}

// Wiretap creates a new message capture
func (s *Integration) Wiretap(t *testing.T, ns string, sharSubject string) *Wiretap {
	c, err := nats.Connect(s.NatsURL)
	assert.NoError(t, err)
	tap := make(chan *model.WorkflowState, 1)
	wt := &Wiretap{con: c, wt: tap, t: t}
	go func() {
		for {
			sub, err := c.Subscribe("WORKFLOW."+ns+sharSubject, func(msg *nats.Msg) {
				var state model.WorkflowState
				err := proto.Unmarshal(msg.Data, &state)
				if err != nil {
					t.Errorf("failed to unmarshal message: %v", err)
				}
				wt.wt <- &state
			})
			if err != nil {
				t.Errorf("failed to subscribe to %s: %v", ns, err)
			}
			wt.sub = sub
		}
	}()
	return wt
}

// AssertExpectedKVKey waits for timeout for the existence of the expected key in the given kv and namespace.
func (s *Integration) AssertExpectedKVKey(namespace string, kvName string, key string, timeout time.Duration, t *testing.T) {
	jetStream, err := s.GetJetstream()
	require.NoError(t, err)
	ctx := context.Background()
	timeOutChannel := time.After(timeout)
	startTime := time.Now()

	for {
		kv, err := jetStream.KeyValue(ctx, ns.PrefixWith(namespace, kvName))

		if errors.Is(err, jetstream.ErrBucketNotFound) {
			time.Sleep(500 * time.Millisecond)
			now := time.Now()
			require.WithinDuration(t, startTime, now, timeout)
			continue
		}

		watch, err := kv.Watch(ctx, key)
		require.NoError(t, err)

		select {
		case <-timeOutChannel:
			assert.Fail(t, "failed to get "+kvName+" update channel")
			return
		case kvEnt := <-watch.Updates():
			if kvEnt != nil {
				return
			}
		}
	}
}

// ExecutionWatch contains the context and jetstream for watching execution complete events.
type ExecutionWatch struct {
	consumeContext jetstream.ConsumeContext
	js             jetstream.JetStream
}

// Close shuts down the execution watch.
func (w *ExecutionWatch) Close(t *testing.T, durableName string) {
	ctx := context.Background()
	err := watch.RemoveCompletionListener(ctx, w.js, "WORKFLOW", durableName, w.consumeContext)
	require.NoError(t, err, "failed to remove execution complete watch")
}

// RegisterExecutionComplete registers a callback for execution complete events.
func (s *Integration) RegisterExecutionComplete(ctx context.Context, t *testing.T, fn func(state *model.WorkflowState, vars model.Vars) error, opts ...watch.CompletionOption) *ExecutionWatch {
	return s.registerCompletionListener(ctx, t, fn, opts, watch.AddOrUpdateExecutionComplete)
}

// RegisterProcessComplete registers a callback for process complete events.
func (s *Integration) RegisterProcessComplete(ctx context.Context, t *testing.T, fn func(state *model.WorkflowState, vars model.Vars) error, opts ...watch.CompletionOption) *ExecutionWatch {
	return s.registerCompletionListener(ctx, t, fn, opts, watch.AddOrUpdateProcessComplete)
}

func (s *Integration) registerCompletionListener(ctx context.Context, t *testing.T, fn func(state *model.WorkflowState, vars model.Vars) error, opts []watch.CompletionOption, registerCompletionListenerFn func(ctx context.Context, js jetstream.JetStream, fn func(state *model.WorkflowState, vars model.Vars) error, opts ...watch.CompletionOption) (jetstream.ConsumeContext, error)) *ExecutionWatch {
	js, err := s.GetJetstream()
	opts = append(opts, watch.WithMemoryStorage())
	require.NoError(t, err, "failed to get jetstream")
	consumeContext, err := registerCompletionListenerFn(ctx, js, fn, opts...)
	require.NoError(t, err, "failed to add completion listener")
	return &ExecutionWatch{consumeContext: consumeContext, js: js}
}

// RegisterTask registers the given task spec and fn with the client
func RegisterTask(ctx context.Context, t *testing.T, cl *client.Client, taskSpecFile string, taskFn func(ctx context.Context, client task2.JobClient, vars model.Vars) (model.Vars, error)) {
	_, err := RegisterTaskYamlFile(ctx, cl, taskSpecFile, taskFn)
	require.NoError(t, err)
}

// LoadWorkflow loads the given bpmn file into shar
func LoadWorkflow(ctx context.Context, t *testing.T, cl *client.Client, testWorkflowFile string, partition string, workflowName string) {
	wfBytes, err := os.ReadFile(testWorkflowFile)
	require.NoError(t, err)
	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: workflowName, Partition: partition, WorkflowBPMN: wfBytes})
	require.NoError(t, err)
}
