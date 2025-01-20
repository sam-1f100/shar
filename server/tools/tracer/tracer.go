package tracer

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/nats-io/nats.go"
	"gitlab.com/shar-workflow/shar/common"
	model2 "gitlab.com/shar-workflow/shar/internal/model"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"regexp"
	"strings"
)

// OpenTrace represents a running trace.
type OpenTrace struct {
	sub *nats.Subscription
}

// Close closes a trace and the underlying connection.
func (o *OpenTrace) Close() {
	err := o.sub.Drain()
	if err != nil {
		panic(err)
	}
}

// Trace sets a consumer onto the workflow messages and outputs them to the console
func Trace(natsURL string) *OpenTrace {
	ctx := context.Background()
	nc, _ := nats.Connect(natsURL)
	r, _ := regexp.Compile(`^WORKFLOW\.[0-9a-zA-Z]+\.State\..*$`)

	sub, err := nc.Subscribe("WORKFLOW.>", func(msg *nats.Msg) {
		subject := msg.Subject
		if r.MatchString(subject) {
			d := &model.WorkflowState{}
			err := proto.Unmarshal(msg.Data, d)
			if err != nil {
				panic(err)
			}
			dc := model2.NewServerVars()
			var vrs string
			if err := dc.Decode(ctx, d.Vars); err != nil {
				vrs = "[error]"
			} else {
				vrs = "["
				for k, v := range dc.Vals {
					vrs = vrs + "\"" + k + "\": " + fmt.Sprintf("%+v", v) + ", "
				}
				vrs = vrs + "]"
			}
			fmt.Println(subject, d.State, last4(d.ExecutionId), "T:"+last4(common.TrackingID(d.Id).ID()), "P:"+last4(common.TrackingID(d.Id).ParentID()), d.ElementType, d.ElementId, vrs)

			//TODO Log the state here for traversal subjects!!!
			if strings.Contains(subject, "Traversal.Execute") {
				wfStateJs, err := json.Marshal(d)
				if err != nil {
					panic(err)
				}
				slog.Info("###", "wfStateJs", wfStateJs)
			}

		} else {
			fmt.Println(subject)
		}
	})
	if err != nil {
		panic(err)
	}
	return &OpenTrace{sub: sub}
}

func last4(s string) string {
	if len(s) < 4 {
		return ""
	}
	return s[len(s)-4:]
}
