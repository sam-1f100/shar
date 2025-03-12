package commands

import (
	"context"
	"fmt"
	"github.com/goccy/go-yaml"
	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/rerouter/config"
	"gitlab.com/shar-workflow/shar/rerouter/server"
	"gitlab.com/shar-workflow/shar/server/errors"
	sharserver "gitlab.com/shar-workflow/shar/server/server"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// RootCmd represents the base command when called without any subcommands
var RootCmd = &cobra.Command{
	Use:   "rerouter",
	Short: "SHAR Routing Server",
	Long:  ``,
	// Uncomment the following line if your bare application
	// has an action associated with it:
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Println(os.Getwd())
		cfg, err := config.GetEnvironment()
		if err != nil {
			log.Fatal(err)
		}
		var lev slog.Level
		switch cfg.LogLevel {
		case "debug":
			lev = slog.LevelDebug
		case "info":
			lev = slog.LevelInfo
		case "warn":
			lev = slog.LevelWarn
		case "trace":
			lev = errors.TraceLevel
		case "verbose":
			lev = errors.VerboseLevel
		default:
			lev = slog.LevelError
		}

		slog.SetLogLoggerLevel(lev)
		fmt.Println(os.Getwd())
		b, err := os.ReadFile(cfg.Config)
		if os.IsNotExist(err) {
			panic("cannot open " + cfg.Config)
		} else if err != nil {
			panic(err)
		}

		tf := &server.TransformConfig{}
		if err := yaml.Unmarshal(b, tf); err != nil {
			panic(err)
		}

		nc, err := sharserver.ConnectNats(cfg.JetStreamDomain, cfg.NatsURL, []nats.Option{nats.MaxReconnects(cfg.NatsMaxReconnects)}, false)
		if err != nil {
			panic(fmt.Errorf("connect nats: %w", err))
		}

		ctx := context.Background()

		svr, err := server.New(ctx, nc, tf)
		if err != nil {
			panic(fmt.Errorf("create server: %w", err))
		}
		defer svr.Stop()
		sigChan := make(chan os.Signal,1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan
	},
	PersistentPreRun: func(cmd *cobra.Command, args []string) {

	},
}

// Execute adds all child commands to the root command and sets flag appropriately.
// This is called by main.main(). It only needs to happen once to the RootCmd.
func Execute() {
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
