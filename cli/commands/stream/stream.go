package stream

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/vm"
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

	jetStream, natsConn := initJetStreamNatsConn()

	var sub *nats.Subscription
	var err error
	if flag.Value.EnabledStreamTypes.APIEnabled() {
		sub, err = streamApiRequests(natsConn)
		if err != nil {
			panic(err)
		}
	}

	if flag.Value.EnabledStreamTypes.StateEnabled() {

		handlerDependencies := common.HandlerDependencies{
			Js:     jetStream,
			Closer: closer,
			Logger: slog.Default(),
		}

		programCache := map[string]*vm.Program{}

		messageSpec := common.MessageSpec{
			MessageDescription: "shar WorkflowState message stream",
			FilterSubject:      fmt.Sprintf("%s.%s.State.>", natsobject.WORKFLOW_STREAM, flag.Value.Namespace),
			MaxConcurrency:     1,

			ConsumerCfgOptions: []common.ConsumerCfgOption{common.ListenFromPriorTime(flag.Value.Ago)},
			HandleMsgFn: func(ctx context.Context, msg jetstream.Msg) error {

				//TODO we probably want to be storing the protoreflect fullname in the header so we
				//can dynamically de-serialise the msg into the struct we want
				//on the publish side, set this as the "Type" header
				//wfStateFullName := state.ProtoReflect().Descriptor().FullName()

				//wfStateFullName := "shar.WorkflowState" //get this out of header
				//slog.Info("%%%", "wfStateFullName", wfStateFullName)
				//messageType, err2 := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(wfStateFullName))
				//if err2 != nil {
				//	return fmt.Errorf("looking up msg type: %w", err2)
				//}
				//state := messageType.New().Interface()
				state := &model.WorkflowState{}

				if err := proto.Unmarshal(msg.Data(), state); err != nil {
					return fmt.Errorf("unmarshaling workflow state: %w", err)
				}

				filterMatches, err := matches(state, flag.Value.Filter, programCache)
				if err != nil {
					return fmt.Errorf("filtering: %w", err)
				}

				if filterMatches {
					//TODO - might want to separate anything type specific to a function
					// with signature func fieldsFor(payload proto.Message) map[string]any
					// we can define the fieldsFor funcs in a map keyed by the Type header
					// this function would just print out the Subject and payload by default

					//wfState, ok := state.(*model.WorkflowState)
					//if !ok {
					//	slog.Info("workflow state is not a workflow state")
					//}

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
	}

	<-sig
	if sub != nil {
		err := sub.Drain()
		if err != nil {
			slog.Error("draining subscription", "err", err)
		}
	}

	close(closer)

	slog.Info("closing shar stream")

	return nil
}

func streamApiRequests(conn *nats.Conn) (*nats.Subscription, error) {
	sub, err := conn.Subscribe("WORKFLOW.Api.>", func(msg *nats.Msg) {
		//TODO add ability to de-serialise based on Type header here

		output.Current.OutputMsg(map[string]any{
			"Subject": msg.Subject,
		})
	})

	if err != nil {
		return nil, fmt.Errorf("subscribing to API subjects: %w", err)
	}

	return sub, nil
}

type pascalCasingPatcher struct {
}

func (pcp pascalCasingPatcher) Visit(node *ast.Node) {
	//PascalCase fields that are referenced. foo becomes Foo
	if n, ok := (*node).(*ast.IdentifierNode); ok {
		pascalPatchedIdentifier := &ast.IdentifierNode{Value: strings.ToUpper(n.Value[:1]) + n.Value[1:]}
		ast.Patch(node, pascalPatchedIdentifier)
	}

	//and any fields part of a . separated path traversing into a model.
	//foo.bar.foobar becomes Foo.Bar.Foobar
	if mn, ok := (*node).(*ast.MemberNode); ok {
		if pSn, isStringNode := mn.Property.(*ast.StringNode); isStringNode {
			pSn.Value = strings.ToUpper(pSn.Value[:1]) + pSn.Value[1:]
			mn.Property = pSn
			ast.Patch(node, mn)
		}
	}
}

func compileProgram(filterExpression string, payload proto.Message, programCache map[string]*vm.Program) (*vm.Program, error) {
	protoMsgFullName := string(payload.ProtoReflect().Descriptor().FullName())
	program, ok := programCache[protoMsgFullName]
	if !ok {
		p, err := expr.Compile(filterExpression, expr.Env(payload), expr.Patch(pascalCasingPatcher{}))
		if err != nil {
			return nil, fmt.Errorf("compile filter expression %s: %w", filterExpression, err)
		}
		programCache[protoMsgFullName] = p

		return p, nil
	} else {
		return program, nil
	}
}

func matches(payload proto.Message, filter string, cache map[string]*vm.Program) (bool, error) {
	if filter == "" || payload == nil {
		return true, nil
	}

	program, err := compileProgram(filter, payload, cache)
	if err != nil {
		return false, fmt.Errorf("get filter expression program %s: %w", filter, err)
	}

	result, err := expr.Run(program, payload)
	if err != nil {
		return false, fmt.Errorf("run filter expression %s: %w", filter, err)
	}

	b, ok := result.(bool)
	if !ok {
		return false, fmt.Errorf("cast filter expression result to bool %s: %w", result, err)
	}

	return b, nil
}

func format(timestampNano int64) string {
	t := time.Unix(0, timestampNano)
	return t.Format(time.RFC3339)
}

func initJetStreamNatsConn() (jetstream.JetStream, *nats.Conn) { //nolint:ireturn

	natsConn, err := nats.Connect(flag.Value.Server)
	if err != nil {
		panic(err)
	}

	jetStream, err := jetstream.New(natsConn)
	if err != nil {
		panic(err)
	}

	return jetStream, natsConn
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
	usage := `an expr expression to filter against fields in a message. If a message has fields called foo nested.bar, a valid expression could be foo == "fooVal" && nested.bar == "barVal"`
	Cmd.PersistentFlags().StringVarP(&flag.Value.Filter, flag.Filter, flag.FilterShort, "", usage)
	Cmd.PersistentFlags().DurationVarP(&flag.Value.Ago, "ago", "a", time.Minute*30, "specify how long ago to start streaming from")

	enabledTypes := &flag.Value.EnabledStreamTypes
	_ = enabledTypes.Set(flag.STATE)
	Cmd.PersistentFlags().VarP(enabledTypes, "type", "t", "specify additional streams to listen on as a comma separated list. Valid values are '"+strings.Join([]string{flag.STATE, flag.API, flag.SYSTEM}, "', '")+"'")
}
