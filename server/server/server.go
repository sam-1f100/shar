package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hashicorp/go-version"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/segmentio/ksuid"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/internal/server/workflow"
	"gitlab.com/shar-workflow/shar/internal/store"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/server/option"
	natz "gitlab.com/shar-workflow/shar/server/services/natz"

	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	version2 "gitlab.com/shar-workflow/shar/common/version"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/api"
	"gitlab.com/shar-workflow/shar/server/health"
	gogrpc "google.golang.org/grpc"
	grpcHealth "google.golang.org/grpc/health/grpc_health_v1"
)

// Server is the shar server type responsible for hosting the SHAR API.
type Server struct {
	sig            chan os.Signal
	healthService  *health.Checker
	grpcServer     *gogrpc.Server
	endpoints      *api.Endpoints
	engine         *workflow.Engine
	serverOptions  *option.ServerOptions
	natsService    *natz.NatsService
	closeHeartBeat chan struct{}
	closeWg        sync.WaitGroup
}

// New creates a new SHAR server.
// Leave the exporter nil if telemetry is not required
func New(natsConnConfig *natz.NatsConnConfiguration, options ...option.Option) (*Server, error) {
	ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-server")
	if err := global_telemetry.Setup(ctx, "shar-server"); err != nil {
		panic(err)
	}
	currentVer, err := version.NewVersion(version2.Version)
	if err != nil {
		panic(err)
	}

	defaultServerOptions := &option.ServerOptions{
		SharVersion:             currentVer,
		PanicRecovery:           true,
		AllowOrphanServiceTasks: true,
		HealthServiceEnabled:    true,
		Concurrency:             6,
		ShowSplash:              true,
		ApiAuthorizer:           noopAuthZ,
		ApiAuthenticator:        noopAuthN,
		HistoryStore:            option.NatsKV,
	}

	for _, i := range options {
		i.Configure(defaultServerOptions)
	}

	natsService, err := natz.NewNatsService(natsConnConfig)
	if err != nil {
		return nil, fmt.Errorf("create natsService: %w", err)
	}

	exprEngine := &expression.ExprEngine{}
	taskOperations := workflow.NewTaskOperations(natsService)
	wfOperations, err := workflow.NewWorkflowOperations(natsService, taskOperations, exprEngine)
	if err != nil {
		return nil, fmt.Errorf("create wfOperations: %w", err)
	}
	// Get history operations store.
	historyOperations, err := getRuntimeStores(ctx, defaultServerOptions, natsService, natsConnConfig.StorageType)
	if err != nil {
		return nil, fmt.Errorf("connect history operations store: %w", err)
	}
	operations, err := workflow.NewOperations(natsService, natsConnConfig, exprEngine, historyOperations, wfOperations, taskOperations, global_telemetry.Get(ctx).TracerProvider)
	if err != nil {
		return nil, fmt.Errorf("create workflow Operations: %w", err)
	}

	engine, err := workflow.NewEngine(natsService, operations, historyOperations, wfOperations, defaultServerOptions)
	if err != nil {
		slog.Error("create workflow engine", slog.String("error", err.Error()))
		return nil, fmt.Errorf("create workflow engine: %w", err)
	}

	listener := api.NewListener(natsConnConfig, global_telemetry.Get(ctx).TracerProvider, defaultServerOptions)

	auth := api.NewSharAuth(defaultServerOptions.ApiAuthorizer, defaultServerOptions.ApiAuthenticator, operations, wfOperations)
	endpoints := api.NewEndpoints(operations, historyOperations, wfOperations, auth, listener)

	if err != nil {
		return nil, fmt.Errorf("create api: %w", err)
	}

	s := &Server{
		sig:            make(chan os.Signal, 10),
		healthService:  health.New(),
		serverOptions:  defaultServerOptions,
		endpoints:      endpoints,
		engine:         engine,
		natsService:    natsService,
		closeHeartBeat: make(chan struct{}),
	}

	if s.serverOptions.ShowSplash {
		s.details()
	}

	return s, nil
}

func getRuntimeStores(ctx context.Context, config *option.ServerOptions, natsService *natz.NatsService, storage jetstream.StorageType) (store.WorkflowHistoryOperations, error) { // nolint: ireturn
	var historyStore store.WorkflowHistoryOperations
	switch config.HistoryStore {
	case option.NatsKV:
		historyStore = store.NewNatsHistory(natsService, storage)
	case option.Postgres:
		conn, err := pgxpool.New(ctx, config.HistoryStoreConnection)
		if err != nil {
			return nil, fmt.Errorf("connect to history store: %w", err)
		}
		historyStore = store.NewPGHistory(natsService, conn)
	default:
		panic("unknown history store")
	}

	return historyStore, nil
}

// The following variables are set by -ldflags at build time.
var (
	VersionTag string
	CommitHash string
	BuildDate  string
)

// Listen starts the GRPC server for both serving requests, and the GRPC health endpoint.
func (s *Server) Listen() error {
	// Capture errors and cancel signals
	errs := make(chan error)

	// Capture SIGTERM and SIGINT
	signal.Notify(s.sig, syscall.SIGTERM, syscall.SIGINT)

	if s.serverOptions.HealthServiceEnabled {
		// Create health server and expose on GRPC
		lis, err := net.Listen("tcp", fmt.Sprintf(":%d", s.serverOptions.GrpcPort))
		if err != nil {
			slog.Error("listen", "error", err, slog.Int64("grpcPort", int64(s.serverOptions.GrpcPort)))
			panic(err)
		}

		s.grpcServer = gogrpc.NewServer()
		if err := registerServer(s.grpcServer, s.healthService); err != nil {
			slog.Error("register grpc health server", "error", err, slog.Int64("grpcPort", int64(s.serverOptions.GrpcPort)))
			panic(err)
		}

		// Start health server
		go func() {
			if err := s.grpcServer.Serve(lis); err != nil {
				errs <- err
			}
			close(errs)
		}()
		slog.Debug("shar grpc health started")
	} else {
		// Create private health server
		s.healthService.SetStatus(grpcHealth.HealthCheckResponse_NOT_SERVING)
	}

	ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-server")

	if err := s.engine.Start(ctx); err != nil {
		panic(fmt.Errorf("start SHAR engine: %w", err))
	}

	if err := s.endpoints.StartListening(); err != nil {
		panic(fmt.Errorf("start SHAR api: %w", err))
	}

	if err := s.startHeartbeat(ctx); err != nil {
		panic(fmt.Errorf("start SHAR heartbeat: %w", err))
	}

	// Announce we can serve
	if s.serverOptions.HealthServiceEnabled {
		s.healthService.SetStatus(grpcHealth.HealthCheckResponse_SERVING)
	}
	slog.InfoContext(ctx, "SHAR server started", "version", version2.Version)
	// Log or exit
	select {
	case err := <-errs:
		if err != nil {
			slog.Error("fatal error", "error", err)
			panic("fatal error")
		}
	case <-s.sig:
		s.Shutdown()
	}
	return nil
}

// Shutdown gracefully shuts down the GRPC server, and requests that
func (s *Server) Shutdown() {
	s.healthService.SetStatus(grpcHealth.HealthCheckResponse_NOT_SERVING)

	s.engine.Shutdown()
	s.endpoints.Listener.Shutdown()

	if s.serverOptions.HealthServiceEnabled {
		s.grpcServer.GracefulStop()
		slog.Debug("shar grpc health stopped")
	}
	s.closeHeartBeat <- struct{}{}
	s.closeWg.Wait()

}

// GetEndPoint will return the URL of the GRPC health endpoint for the shar server
func (s *Server) GetEndPoint() string {
	return "TODO" // can we discover the grpc endpoint listen address??
}

// ConnectNats establishes a connection to the NATS server using the given URL.
// It also creates a separate transactional NATS connection.
// It checks the NATS server version and obtains the JetStream account information.
// It returns the NATS connection configuration that includes the NATS connection,
// transactional NATS connection, and the storage type for JetStream.
//
// Parameters:
// - natsURL: The URL of the NATS server.
// - ephemeral: A flag indicating whether to use ephemeral storage for JetStream.
//
// Returns:
// - NatsConnConfiguration: The NATS connection configuration.
// - error: An error if the connection or account retrieval fails.
func ConnectNats(jetstreamDomain string, natsUrl string, natsConnOptions []nats.Option, ephemeralStorage bool) (*natz.NatsConnConfiguration, error) {
	// TODO why do we need a separate txConn?
	conn, err := nats.Connect(natsUrl, natsConnOptions...)
	if err != nil {
		slog.Error("connect to NATS", slog.String("error", err.Error()), slog.String("url", natsUrl))
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	txConn, err := nats.Connect(natsUrl, natsConnOptions...)
	if err != nil {
		slog.Error("connect to NATS", slog.String("error", err.Error()), slog.String("url", natsUrl))
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	ctx := context.Background()
	if err := common.CheckVersion(ctx, txConn); err != nil {
		return nil, fmt.Errorf("check NATS version: %w", err)
	}
	if js, err := conn.JetStream(); err != nil {
		return nil, fmt.Errorf("connect to JetStream: %w", err)
	} else {
		if _, err := js.AccountInfo(); err != nil {
			return nil, fmt.Errorf("get NATS account information: %w", err)
		}
	}
	st := jetstream.FileStorage
	if ephemeralStorage {
		st = jetstream.MemoryStorage
	}
	return &natz.NatsConnConfiguration{
		Conn:            conn,
		TxConn:          txConn,
		StorageType:     st,
		JetStreamDomain: jetstreamDomain,
	}, nil
}

// Ready returns true if the SHAR server is servicing API calls.
func (s *Server) Ready() bool {
	if s.healthService != nil {
		return s.healthService.GetStatus() == grpcHealth.HealthCheckResponse_SERVING
	} else {
		return false
	}
}

func registerServer(s *gogrpc.Server, hs *health.Checker) error {
	hs.SetStatus(grpcHealth.HealthCheckResponse_NOT_SERVING)
	grpcHealth.RegisterHealthServer(s, hs)
	return nil
}

func noopAuthN(_ context.Context, _ *model.ApiAuthenticationRequest) (*model.ApiAuthenticationResponse, error) {
	return &model.ApiAuthenticationResponse{
		User:          "anonymous",
		Authenticated: true,
	}, nil
}

func noopAuthZ(_ context.Context, _ *model.ApiAuthorizationRequest) (*model.ApiAuthorizationResponse, error) {
	return &model.ApiAuthorizationResponse{
		Authorized: true,
	}, nil
}

// details prints the details to stdout of the current SHAR server.
func (s *Server) details() {
	// Show some details about the newly configured server:
	fmt.Printf(`
	███████╗██╗  ██╗ █████╗ ██████╗
	██╔════╝██║  ██║██╔══██╗██╔══██╗
	███████╗███████║███████║██████╔╝
	╚════██║██╔══██║██╔══██║██╔══██╗
	███████║██║  ██║██║  ██║██║  ██║
	╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝╚═╝  ╚═╝
	` + "\n")

	t := table.NewWriter()
	t.SetStyle(table.StyleLight)
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"SHAR SERVER CONFIGURATION", "VALUE"})
	t.Style().Options.SeparateRows = true
	t.AppendRows([]table.Row{
		{"Version                ", version2.Version},
		{"Build Time             ", BuildDate},
		{"Commit SHA             ", CommitHash},
		{"Nats URL               ", s.serverOptions.NatsUrl},
		{"Nats Client Version    ", version2.NatsVersion},
		{"Concurrency            ", s.serverOptions.Concurrency},
		{"Panic Recovery         ", s.serverOptions.PanicRecovery},
		{"AllowOrphanServiceTasks", s.serverOptions.AllowOrphanServiceTasks},
		{"Grpc Port              ", s.serverOptions.GrpcPort},
	}, table.RowConfig{AutoMerge: false})
	t.AppendSeparator()
	t.Render()
}

func (s *Server) startHeartbeat(ctx context.Context) error {
	liveSharInstancesKV, err := s.natsService.Js.KeyValue(ctx, namespace.PrefixWith(constants.DEFAULT, messages.KvLiveSharServerInstances))
	if err != nil {
		return fmt.Errorf("get live shar instances: %w", err)
	}

	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("get hostname for heartbeat: %w", err)
	}

	instanceKey := fmt.Sprintf("%s-%s", hostname, ksuid.New().String())
	s.populateEntry(liveSharInstancesKV, ctx, instanceKey)

	go func() {
		s.closeWg.Add(1)
		defer s.closeWg.Done()
		for {
			select {
			case <-time.After(25 * time.Second):
				s.populateEntry(liveSharInstancesKV, ctx, instanceKey)
			case <-s.closeHeartBeat:
				err = liveSharInstancesKV.Delete(ctx, instanceKey)
				if err != nil {
					slog.Error("heartbeat cleanup failed", slog.String("error", err.Error()))
				}
				return
			}
		}
	}()
	return nil
}

func (s *Server) populateEntry(liveSharInstancesKV jetstream.KeyValue, ctx context.Context, instanceKey string) {
	_, err := liveSharInstancesKV.Put(ctx, instanceKey, []byte{})
	if err != nil {
		slog.Error("heartbeat failed", slog.String("error", err.Error()))
	}
}
