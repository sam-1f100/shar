package commands

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"gitlab.com/shar-workflow/shar/common/ctxkey"
	global_telemetry "gitlab.com/shar-workflow/shar/internal/common/global-telemetry"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/services/natz"
	show_nats_config "gitlab.com/shar-workflow/shar/telemetry/commands/show-nats-config"
	"gitlab.com/shar-workflow/shar/telemetry/config"
	"gitlab.com/shar-workflow/shar/telemetry/flags"
	"gitlab.com/shar-workflow/shar/telemetry/server"
)

// RootCmd represents the base command when called without any subcommands
var RootCmd = &cobra.Command{
	Use:   "shar-telemetry",
	Short: "SHAR Telemetry Server",
	Long:  ``,
	Run: func(cmd *cobra.Command, args []string) {
		ctx := context.WithValue(context.Background(), ctxkey.Service, "shar-telemetry")
		if err := global_telemetry.Setup(ctx, "shar-telemetry"); err != nil {
			panic(fmt.Errorf("setup telemetry: %w", err))
		}
		log := global_telemetry.DefaultLogger(ctx, true)

		// Get the configuration
		cfg, err := config.GetEnvironment()
		if err != nil {
			panic(err)
		}

		if flags.Value.NatsConfig != "" {
			b, err := os.ReadFile(flags.Value.NatsConfig)
			if err != nil {
				log.Error("read nats configuration file", slog.String("error", err.Error()))
				os.Exit(1)
			}
			natz.NatsConfig = string(b)
		}

		// Connect to nats
		nc, err := nats.Connect(cfg.NatsURL)
		if err != nil {
			panic(err)
		}

		// Get JetStream
		var js jetstream.JetStream
		if cfg.JetStreamDomain == "" {
			js2, err := jetstream.New(nc)
			if err != nil {
				panic(err)
			}
			js = js2
		} else {
			js2, err := jetstream.NewWithDomain(nc, cfg.JetStreamDomain)
			if err != nil {
				panic(err)
			}
			js = js2
		}

		if len(os.Args) > 1 && os.Args[1] == "--remove" {
			// Attempt both in case one failed last time, and deal with errors after
			err1 := js.DeleteConsumer(ctx, "WORKFLOW_TELEMETRY", "Tracing")
			err2 := js.DeleteKeyValue(ctx, messages.KvTelemetry)
			if err1 != nil {
				panic(err1)
			}
			if err2 != nil {
				panic(err2)
			}
			return
		}

		if err != nil {
			panic(err)
		}

		// Start the server
		svr := server.New(ctx, nc, js, jetstream.FileStorage, cfg)
		if err := svr.Listen(); err != nil {
			panic(err)
		}

		log.Info("STARTED TELEMETRY")

		// Capture SIGTERM and SIGINT
		sigChan := make(chan os.Signal, 3)
		signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)
		<-sigChan
	},
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
	},
}

// Execute adds all child commands to the root command and sets flag appropriately.
// This is called by main.main(). It only needs to happen once to the RootCmd.
func Execute() {
	RootCmd.AddCommand(show_nats_config.RootCmd)
	RootCmd.Flags().StringVar(&flags.Value.NatsConfig, flags.NatsConfig, "", "provides a path to a nats configuration file.  The current config file can be obtained using 'show-nats-config'")
	err := RootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

func init() {
	/*
		RootCmd.AddCommand(bpmn.Cmd)
		RootCmd.AddCommand(execution.Cmd)
		RootCmd.AddCommand(workflow.Cmd)
		RootCmd.AddCommand(message.Cmd)
		RootCmd.AddCommand(usertask.Cmd)
		RootCmd.AddCommand(servicetask.Cmd)
		RootCmd.PersistentFlags().StringVarP(&flag.Value.Server, flag.Server, flag.ServerShort, nats.DefaultURL, "sets the address of a NATS server")
		RootCmd.PersistentFlags().StringVarP(&flag.Value.LogLevel, flag.LogLevel, flag.LogLevelShort, "error", "sets the logging level for the CLI")
		RootCmd.PersistentFlags().BoolVarP(&flag.Value.Json, flag.JsonOutput, flag.JsonOutputShort, false, "sets the CLI output to json")
		var lev slog.Level
		var addSource bool
		switch flag.Value.LogLevel {
		case "debug":
			lev = slog.LevelDebug
			addSource = true
		case "info":
			lev = slog.LevelInfo
		case "warn":
			lev = slog.LevelWarn
		default:
			lev = slog.LevelError
		}
		if flag.Value.Json {
			output.Current = &output.Text{}
		} else {
			output.Current = &output.Json{}
		}
		logx.SetDefault(lev, addSource, "shar-cli")

	*/
}
