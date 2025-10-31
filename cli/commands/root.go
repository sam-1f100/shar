package commands

import (
	"context"
	"fmt"
	"os"
	"runtime"

	"github.com/caarlos0/env/v6"
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/cli/commands/bpmn"
	"gitlab.com/shar-workflow/shar/cli/commands/execution"
	"gitlab.com/shar-workflow/shar/cli/commands/message"
	processinstance "gitlab.com/shar-workflow/shar/cli/commands/process-instance"
	"gitlab.com/shar-workflow/shar/cli/commands/servicetask"
	"gitlab.com/shar-workflow/shar/cli/commands/stream"
	"gitlab.com/shar-workflow/shar/cli/commands/workflow"
	"gitlab.com/shar-workflow/shar/cli/flag"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/cli/util"
	"gitlab.com/shar-workflow/shar/common/version"
)

// RootCmd represents the base command when called without any subcommands
var RootCmd = &cobra.Command{
	Use:   "shar",
	Short: "SHAR command line application " + version.Version,
	Long:  ``,
	// Uncomment the following line if your bare application
	// has an action associated with it:
	Run: func(cmd *cobra.Command, args []string) {

	},
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
		if flag.Value.Json {
			output.Current = &output.Json{}
		} else {
			output.Current = &output.Text{}
		}
		output.Current.SetCmd(cmd)

		cfg := &config{}
		if err := env.Parse(cfg); err != nil {
			panic(fmt.Sprintf("parse environment variables: %s", err.Error()))
		}

		server := &flag.Value.Server
		if cfg.NatsURL != "" {
			*server = cfg.NatsURL
		}

		vs := &flag.Value.Version
		if vs != nil && *vs {
			ctx := context.Background()
			shar := util.GetClient()

			conErr := shar.Dial(ctx, flag.Value.Server)
			type VersionInfo struct {
				Version           string `json:"version,omitempty"`
				CompatibleVersion string `json:"compatible-version,omitempty"`
				NatsServer        string `json:"tested-against-nats-server,omitempty"`
				NatsClient        string `json:"tested-against-nats-client,omitempty"`
				Go                string `json:"compiled-with,omitempty"`
				Error             string `json:"error,omitempty"`
			}

			vinfo, err := shar.GetServerVersionInfo(ctx)
			if err == nil {
				v := &struct {
					Client VersionInfo `json:"client"`
					Server VersionInfo `json:"server"`
				}{
					Client: VersionInfo{
						Version:    version.Version,
						NatsServer: version.NatsServerVersion,
						NatsClient: version.NatsGoVersion,
						Go:         runtime.Version(),
					},
					Server: VersionInfo{
						Version:           vinfo.ServerVersion,
						CompatibleVersion: vinfo.MinCompatibleVersion,
						NatsServer:        vinfo.NatsServerVersion,
						NatsClient:        vinfo.NatsClientVersion,
						Go:                vinfo.GoVersion,
					},
				}
				output.Current.Output(v)
			} else {
				var e string
				if conErr != nil {
					e = conErr.Error()
				} else {
					e = err.Error()
				}
				v := &struct {
					Client VersionInfo `json:"client"`
					Server VersionInfo `json:"server"`
				}{
					Client: VersionInfo{
						Version:    version.Version,
						NatsServer: version.NatsServerVersion,
						NatsClient: version.NatsGoVersion,
						Go:         runtime.Version(),
					},
					Server: VersionInfo{
						Error: e,
					},
				}
				output.Current.Output(v)
			}
		} else {
			if err := cmd.Help(); err != nil {
				panic(err)
			}
		}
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

const natsDefaultURL = "nats://127.0.0.1:4222"

type config struct {
	NatsURL string `env:"NATS_URL"`
}

func init() {
	RootCmd.AddCommand(bpmn.Cmd)
	RootCmd.AddCommand(execution.Cmd)
	RootCmd.AddCommand(workflow.Cmd)
	RootCmd.AddCommand(message.Cmd)
	/*RootCmd.AddCommand(usertask.Cmd)*/
	RootCmd.AddCommand(servicetask.Cmd)
	RootCmd.AddCommand(processinstance.Cmd)
	RootCmd.AddCommand(stream.Cmd)
	RootCmd.PersistentFlags().StringVarP(&flag.Value.Server, flag.Server, flag.ServerShort, natsDefaultURL, "sets the address of a NATS server")
	RootCmd.PersistentFlags().StringVarP(&flag.Value.LogLevel, flag.LogLevel, flag.LogLevelShort, "error", "sets the logging level for the CLI")
	RootCmd.PersistentFlags().StringVarP(&flag.Value.Namespace, flag.Namespace, flag.NamespaceShort, "default", "sets the SHAR namespace for CLI operations")
	RootCmd.PersistentFlags().BoolVarP(&flag.Value.Json, flag.JsonOutput, flag.JsonOutputShort, true, "sets the CLI output to json")
	RootCmd.PersistentFlags().BoolVar(&flag.Value.Version, flag.Version, false, "gets version information for the CLI and the server if reachable")

	RootCmd.SetOut(output.Stream)

}
