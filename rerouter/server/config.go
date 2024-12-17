package server

import (
	"context"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/model"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"strconv"
	"strings"
)

type TransformConfig struct {
	Transforms []Transform `yaml:"transforms"`
}

type TransformOutput struct {
	Subject string `yaml:"subject"`
}

type TransformMapping struct {
	ProtoSource string            `yaml:"proto-source"`
	TargetName  string            `yaml:"target-name"`
	Fields      map[string]string `yaml:"fields"`
}

type Transform struct {
	Name                  string           `yaml:"name"`
	Input                 []string         `yaml:"input"`
	Output                TransformOutput  `yaml:"output"`
	Mapping               TransformMapping `yaml:"mapping"`
	parts                 []domainTransform
	buffer                [][2]int
	newSubject            []rune
	subject               bool
	useSharProcessHeaders bool
	structure             bool
	mapped                bool
	server                *Server
}

type domainTransform struct {
	Type        TransformType
	IntParam    int64
	StringParam []rune
}
type TransformType int

const (
	OriginalSubject TransformType = iota
	Constant
	Namespace
	ProcessInstanceHeader
)

func (tc *TransformConfig) initialize(s *Server) {
	for k, t := range tc.Transforms {
		ret := make([]domainTransform, 0, 32)
		ft := [32][2]int{}
		lft := -1
		nft := 0
		for i := range t.Output.Subject {
			if t.Output.Subject[i] == '.' {
				ft[nft] = [2]int{lft + 1, i}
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
	}
}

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
	return &nats.Msg{
		Subject: msgSubj,
		Reply:   msg.Reply(),
		Header:  msg.Headers(),
		Data:    msg.Data(),
	}
}
