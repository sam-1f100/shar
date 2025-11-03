package server

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/prototransform"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
)

// TransformConfig represents a configuration for managing message transformations and model mappings.
type TransformConfig struct {
	Models     map[string]string `yaml:"models"`
	Transforms []Transform       `yaml:"transforms"`
}

// ProtoTransform represents a transformation configuration for proto messages with specified input, output, and field mappings.
type ProtoTransform struct {
	Input  string            `yaml:"input"`
	Output string            `yaml:"output"`
	Fields map[string]string `yaml:"fields"`
}

// Transform represents a configuration for modifying messages, including their subject and content, based on specific rules.
type Transform struct {
	Name                  string          `yaml:"name"`   // Name is the name of the transform configuration, as specified in the YAML file.
	Input                 []string        `yaml:"input"`  // Input defines the list of input subjects for the transform, as specified in the YAML configuration.
	Output                TransformOutput `yaml:"output"` // Output defines the configuration for the transformed output, including the subject and optional ProtoTransform details.
	parts                 []domainTransform
	buffer                [][2]int
	newSubject            []rune
	subject               bool
	useSharProcessHeaders bool
	structure             bool
	//mapped                bool
	server         *Server
	protoTransform *prototransform.Transformer
}

// TransformOutput represents the configuration for the output of a transformation, including subject and proto options.
type TransformOutput struct {
	Subject        string          `yaml:"subject"`         // Subject defines the output subject for the transformed message as specified in the YAML configuration.
	ProtoTransform *ProtoTransform `yaml:"proto_transform"` // ProtoTransform defines the configuration for transforming proto messages, including input, output, and field mappings.
}

type domainTransform struct {
	Type        TransformType // TransformType represents the type of transformation applied to a domainTransform.
	IntParam    int64
	StringParam []rune // StringParam represents a slice of runes used to store string-related transformation parameters.
}

// TransformType defines an integer type representing various transformation types.
type TransformType int

const (
	// OriginalSubject represents the default unmodified subject in a transformation process.
	OriginalSubject TransformType = iota
	// Constant represents a transform type used for including constant string values within a subject transformation process.
	Constant
	// Namespace represents a transform type used for namespace-based transformations within a subject.
	Namespace
	// ProcessInstanceHeader represents a transform type for including process instance headers within a subject transformation.
	ProcessInstanceHeader
)

func (tc *TransformConfig) initialize(s *Server) error {
	for k, v := range tc.Models {
		b, err := os.ReadFile(v)
		if err != nil {
			return fmt.Errorf("failed to read proto model file %s: %w", v, err)
		}
		s.Models[k] = b
	}
	for k, t := range tc.Transforms {
		ret := make([]domainTransform, 0, 32)
		ft := [32][2]int{}
		lft := -1
		nft := 0
		for i := range t.Output.Subject {
			if t.Output.Subject[i] == '.' {
				ft[nft] = [2]int{lft + 1, i} //nolint
				lft = i
				nft++
			}
		}
		ft[nft] = [2]int{lft + 1, len(t.Output.Subject)}

		for i := 0; i <= nft; i++ {
			str := t.Output.Subject[ft[i][0]:ft[i][1]]
			if strings.HasPrefix(str, "{{") {
				j := 0
				for ; j < len(str); j++ {
					if str[j] == ':' {
						break
					}
				}
				cmd := str[2:j]
				start := j + 1
				for ; j < len(str); j++ {
					if str[j] == '}' {
						break
					}
				}
				switch cmd {
				case "subj":
					tc.Transforms[k].subject = true
					pos, err := strconv.ParseInt(str[start:j], 10, 64)
					if err != nil {
						panic(err)
					}
					ret = append(ret, domainTransform{Type: OriginalSubject, IntParam: pos})
				case "ns":
					ret = append(ret, domainTransform{Type: Namespace})
				case "phdr":
					tc.Transforms[k].useSharProcessHeaders = true
					ret = append(ret, domainTransform{Type: ProcessInstanceHeader, StringParam: []rune(str[start:j])})
				}
			} else {
				ret = append(ret, domainTransform{Type: Constant, StringParam: []rune(str)})
			}
		}
		tc.Transforms[k].buffer = make([][2]int, 32)
		tc.Transforms[k].parts = ret
		tc.Transforms[k].newSubject = make([]rune, 0, 256)
		tc.Transforms[k].server = s
		if tr := &tc.Transforms[k]; tr.Output.ProtoTransform != nil {
			models := make(map[string][]byte)
			inMessage := tr.Output.ProtoTransform.Input
			outMessage := tr.Output.ProtoTransform.Output
			tr.structure = true
			if pos := strings.Index(tr.Output.ProtoTransform.Input, "."); pos > -1 {
				//inMessage = tr.Output.ProtoTransform.Input[pos+1:]
				ns := tr.Output.ProtoTransform.Input[:pos]
				rawModel := s.Models[ns]
				if rawModel == nil {
					if ns != "shar" {
						return fmt.Errorf("model %s not found", ns)
					}
				} else {
					models[ns] = rawModel
				}
			}
			if pos := strings.Index(tr.Output.ProtoTransform.Output, "."); pos > -1 {
				//outMessage = tr.Output.ProtoTransform.Output[pos+1:]
				ns := tr.Output.ProtoTransform.Output[:pos]
				rawModel := s.Models[ns]
				if rawModel == nil {
					if ns != "shar" {
						return fmt.Errorf("model %s not found", ns)
					}
				} else {
					models[ns] = rawModel
				}
			}
			//arr := make([][]byte, 0, 32)
			//for _, i := range models {
			//	arr = append(arr, i)
			//}
			//key := inMessage + "-" + outMessage
			//fields := make(map[string]map[string]string)
			//fields[key] = tr.Output.ProtoTransform.Fields
			mappings := &prototransform.TransformMappings{
				TransformMappings: []prototransform.TransformMapping{
					{
						FromMessageName: inMessage,
						ToMessageName:   outMessage,
						FieldMappings:   nil,
					},
				},
			}
			for key, value := range tr.Output.ProtoTransform.Fields {
				mappings.TransformMappings[0].FieldMappings = append(mappings.TransformMappings[0].FieldMappings,
					prototransform.FieldMapping{
						FromFieldName: key,
						ToFieldName:   value,
					},
				)
			}
			m := make([][]byte, 0, len(models))
			for v := range maps.Values(s.Models) {
				m = append(m, v)
			}
			pt, err := prototransform.NewTransformer(mappings, m...)
			if err != nil {
				return fmt.Errorf("create proto transform: %w", err)
			}
			tr.protoTransform = &pt
		}
	}
	return nil
}

// Execute processes a jetstream message, transforming its subject and optionally its data, returning a new nats.Msg.
func (t *Transform) Execute(ctx context.Context, msg jetstream.Msg) *nats.Msg {
	sr := []rune(msg.Subject())
	l := len(sr)
	ldt := -1
	ndt := 0
	if t.subject {
		for i := range sr {
			if sr[i] == '.' {
				t.buffer[ndt] = [2]int{ldt + 1, i}
				ldt = i
				ndt++
			}
		}
		t.buffer[ndt] = [2]int{ldt + 1, l}
	}
	var piHeaders map[string]string
	if t.useSharProcessHeaders {
		state := &model.WorkflowState{}
		if err := proto.Unmarshal(msg.Data(), state); err != nil {
			slog.Error("unmarshalling state", "error", err)
			return nil
		}
		piHeaders = t.server.GetProcessInstanceHeaders(ctx, state.ExecutionId)
	}

	newSubject := t.newSubject
	clear(newSubject)
	var fail bool
	for pos, i := range t.parts {
		var part []rune
		switch i.Type {
		case Constant:
			part = i.StringParam
		case OriginalSubject:
			if i.IntParam < int64(len(t.buffer)) {
				part = sr[t.buffer[i.IntParam][0]:t.buffer[i.IntParam][1]]
			}
		case ProcessInstanceHeader:
			part = []rune(piHeaders[string(i.StringParam)])
		default:
			slog.Error("unknown transform type", slog.Int("pos", pos), slog.String("input", msg.Subject()))
		}
		if len(part) == 0 {
			slog.Error("creating subject part", slog.String("output", t.Output.Subject), slog.Int("pos", pos), slog.String("input", msg.Subject()))
			fail = true
		}
		part = append(part, '.')
		newSubject = append(newSubject, part...)
	}
	if fail {
		return nil
	}
	msgSubj := string(newSubject[:len(newSubject)-1])
	data := msg.Data()
	if t.structure {
		//for from, to := range t.Output.ProtoTransform.
		str, err := t.protoTransform.TransformProtoBytes(ctx, t.Output.ProtoTransform.Input, msg.Data(), t.Output.ProtoTransform.Output)
		if err != nil {
			slog.Error("transformer", "error", err)
			return nil
		}
		data, err = proto.Marshal(str)
		if err != nil {
			slog.Error("marshal proto", "error", err)
		}
	}
	return &nats.Msg{
		Subject: msgSubj,
		Reply:   msg.Reply(),
		Header:  msg.Headers(),
		Data:    data,
	}
}
