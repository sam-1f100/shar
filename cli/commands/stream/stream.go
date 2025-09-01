package stream

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
	"github.com/vmihailenco/msgpack/v5"
	"gitlab.com/shar-workflow/shar/cli/flag"
	"gitlab.com/shar-workflow/shar/cli/output"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/internal/common/natsobject"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
)

var sig = make(chan os.Signal, 1)

// Cmd represents the base command when called without any subcommands
var Cmd = &cobra.Command{
	Use:   "stream",
	Short: "stream messages of the given type",
	Long:  ``,
	// Uncomment the following line if your bare application
	// has an action associated with it:
	// Run: func(cmd *cobra.Command, args []string) { },
	RunE: run,
}

func run(cmd *cobra.Command, args []string) error {
	// Capture SIGTERM and SIGINT
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)

	ctx := context.Background()
	closer := make(chan struct{})

	handlerDependencies := common.HandlerDependencies{
		Js:     initJetStream(),
		Closer: closer,
		Logger: slog.Default(),
	}

	messageSpec := common.MessageSpec{
		MessageDescription: "shar WorkflowState message stream",
		FilterSubject:      fmt.Sprintf("%s.%s.State.>", natsobject.WORKFLOW_STREAM, flag.Value.Namespace),
		MaxConcurrency:     1,

		ConsumerCfgOptions: []common.ConsumerCfgOption{common.ListenFromPriorTime(flag.Value.Ago)},
		HandleMsgFn: func(ctx context.Context, msg jetstream.Msg) error {
			state := &model.WorkflowState{}
			if err := proto.Unmarshal(msg.Data(), state); err != nil {
				return fmt.Errorf("unmarshaling workflow state: %w", err)
			}

			filterFields := flag.Value.FilterFields

			if !filterFields.Enabled() ||
				(filterFields.Enabled() && ((state.ProcessId != "" && state.ProcessId == filterFields.ProcessId) ||
					(state.ProcessInstanceId != "" && state.ProcessInstanceId == filterFields.ProcessInstanceId) ||
					(state.ExecutionId != "" && state.ExecutionId == filterFields.ExecutionId) ||
					(state.WorkflowId != "" && state.WorkflowId == filterFields.WorkflowId) ||
					(state.ElementId != "" && state.ElementId == filterFields.ElementId) ||
					//(filterFields.UnixTimeNano != 0 && state.UnixTimeNano > filterFields.UnixTimeNano) ||
					(state.ElementType != "" && state.ElementType == filterFields.ElementType))) {

				vars := make(map[string]any)
				if err := msgpack.Unmarshal(state.Vars, &vars); err != nil {
					slog.Error("decode vars", "err", err)
				}

				output.Current.OutputMsg(map[string]any{
					"Subject":                msg.Subject(),
					"Payload":                state,
					"Vars":                   vars,
					"WorkflowStateTimestamp": format(state.UnixTimeNano),
				})
			}

			return nil
		},
	}

	if err := common.Handle(ctx, handlerDependencies, messageSpec); err != nil {
		panic(err)
	}

	<-sig
	close(closer)

	slog.Info("closing shar stream")

	return nil
}

func format(timestampNano int64) string {
	t := time.Unix(0, timestampNano)
	return t.Format(time.RFC3339)
}

func initJetStream() jetstream.JetStream { //nolint:ireturn

	natsConn, err := nats.Connect(flag.Value.Server)
	if err != nil {
		panic(err)
	}

	jetStream, err := jetstream.New(natsConn)
	if err != nil {
		panic(err)
	}

	return jetStream
}

// Execute adds all child commands to the root command and sets flag appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	err := Cmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

func init() {
	f := flag.FilterFields{}
	filterFieldType := reflect.TypeOf(f)

	var validFieldNames = make([]string, 0, filterFieldType.NumField())
	for i := 0; i < filterFieldType.NumField(); i++ {
		field := filterFieldType.Field(i)
		validFieldNames = append(validFieldNames, field.Name)
	}

	usage := fmt.Sprintf("a comma separate list of field/value pairs in the format 'fieldName1=value1,fieldName2=value2'. Valid field names are ['%s']", strings.Join(validFieldNames, "','"))
	Cmd.PersistentFlags().VarP(&flag.Value.FilterFields, flag.Filter, flag.FilterShort, usage)
	Cmd.PersistentFlags().DurationVarP(&flag.Value.Ago, "ago", "a", time.Minute*30, "specify how long ago to start streaming from")
}
