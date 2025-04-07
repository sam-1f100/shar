package main

import (
	"fmt"
	"github.com/yoheimuta/go-protoparser"
	"github.com/yoheimuta/go-protoparser/parser"
	"os"
	"strings"
)

var protoScalarTypes = map[string]struct{}{"double": {},
	"float":    {},
	"int32":    {},
	"int64":    {},
	"uint32":   {},
	"uint64":   {},
	"sint32":   {},
	"sint64":   {},
	"fixed32":  {},
	"fixed64":  {},
	"sfixed32": {},
	"sfixed64": {},
	"bool":     {},
	"string":   {},
	"bytes":    {},
}

type protoElements struct {
	all      map[string]markdownTableRenderer
	messages map[string]message
	enums    map[string]enum
}

type markdownTableRenderer interface {
	render(f *os.File, protoElems *protoElements) error
	getReferencedUserDefinedTypes() []string
}

type service struct {
	name               string
	rpcs               []rpc
	referencedElements []string
}

func (svc service) render(f *os.File, _ *protoElements) error {
	if _, err := fmt.Fprintln(f, "###", svc.name); err != nil {
		return fmt.Errorf("writing svc name: %w", err)
	}
	if _, err := fmt.Fprintln(f); err != nil {
		return fmt.Errorf("writing blank line: %w", err)
	}
	if _, err := fmt.Fprintln(f, "| name | request | response | description |"); err != nil {
		return fmt.Errorf("writing headings: %w", err)
	}
	if _, err := fmt.Fprintln(f, "|------|---------|----------|------------ |"); err != nil {
		return fmt.Errorf("writing separator: %w", err)
	}

	for _, rpc := range svc.rpcs {
		if _, err := fmt.Fprintln(f, "|", rpc.name, "|", rpc.request, "|", rpc.response, "|", rpc.description, "|"); err != nil {
			return fmt.Errorf("writing row: %w", err)
		}
	}

	return nil
}

func (svc service) getReferencedUserDefinedTypes() []string {
	return svc.referencedElements
}

type rpc struct {
	name        string
	request     string
	response    string
	description string
}

type enum struct {
	members                       []enumMember
	Description                   string
	referencedUserDefinedElements []string
}

func (e enum) render(f *os.File, _ *protoElements) error {
	if _, err := fmt.Fprintln(f, "###", e.Description, "(Enum)"); err != nil {
		return fmt.Errorf("writing title: %w", err)
	}
	if _, err := fmt.Fprintln(f); err != nil {
		return fmt.Errorf("writing blank line: %w", err)
	}
	if _, err := fmt.Fprintln(f, "| name | value | description |"); err != nil {
		return fmt.Errorf("writing headings: %w", err)
	}
	if _, err := fmt.Fprintln(f, "|------|------|-------------|"); err != nil {
		return fmt.Errorf("writing separator: %w", err)
	}

	for _, em := range e.members {
		desc := em.description
		if strings.Contains(desc, "valid-value:") {
			sp := strings.SplitN(desc, "valid-value:", 2)
			desc = strings.TrimSpace(sp[0])
		}
		if _, err := fmt.Fprintln(f, "|", em.name, "|", em.value, "|", desc, "|"); err != nil {
			return fmt.Errorf("writing row: %w", err)
		}
	}

	return nil
}

func (e enum) getReferencedUserDefinedTypes() []string {
	return nil
}

type enumMember struct {
	name        string
	value       string
	description string
}

type message struct {
	members                       []messageMember
	Description                   string
	referencedUserDefinedElements []string
}

func (m message) render(f *os.File, protoElems *protoElements) error {
	if _, err := fmt.Fprintln(f, "###", m.Description); err != nil {
		return fmt.Errorf("writing title: %w", err)
	}
	if _, err := fmt.Fprintln(f); err != nil {
		return fmt.Errorf("writing blank line: %w", err)
	}

	if _, err := fmt.Fprintln(f, "| name | type | description | validation |"); err != nil {
		return fmt.Errorf("writing titles: %w", err)
	}
	if _, err := fmt.Fprintln(f, "|------|------|-------------|------------|"); err != nil {
		return fmt.Errorf("writing table title separator: %w", err)
	}

	for _, member := range m.members {
		var validation = " "
		if _, ok := protoElems.messages[member.usesType]; ok {
			validation = " - "
		}
		if _, ok := protoElems.enums[member.usesType]; ok {
			validation = " enum "
		}
		desc := member.description
		if strings.Contains(desc, "valid-value:") {
			sp := strings.SplitN(desc, "valid-value:", 2)
			desc = strings.TrimSpace(sp[0])
			validation = strings.TrimSpace(sp[1])
		}
		if _, err := fmt.Fprintln(f, "|", member.name, "|", member.typ, "|", desc, "|", validation, "|"); err != nil {
			return fmt.Errorf("writing row: %w", err)
		}
	}
	return nil
}

func (m message) getReferencedUserDefinedTypes() []string {
	return m.referencedUserDefinedElements
}

type messageMember struct {
	name        string
	typ         string
	usesType    string
	description string
}

func main() {
	protoElems, err := parseProto()
	if err != nil {
		panic(err)
	}
	// now output the messages as markdown
	err = outputDocs(protoElems, "TaskSpec", "model/taskspec.md")
	err = outputDocs(protoElems, "Shar", "model/service-api.md")
	if err != nil {
		panic(err)
	}
}

func outputDocs(protoElems *protoElements, startAt string, filename string) error {
	wri, err := os.OpenFile(filename, os.O_TRUNC+os.O_CREATE+os.O_WRONLY, 0777)
	if err != nil {
		panic(fmt.Errorf("failed to open for write, err %v\n", err))
	}
	defer func() {
		if err := wri.Close(); err != nil {
			panic(err)
		}
	}()
	done := map[string]struct{}{}
	return output(protoElems, startAt, done, wri)
}

func parseProto() (*protoElements, error) {
	protoFile, err := os.Open("./proto/shar-workflow/models.proto")
	if err != nil {
		return nil, fmt.Errorf("failed to open, err %v\n", err)
	}
	defer func() {
		if err := protoFile.Close(); err != nil {
			panic(err)
		}
	}()

	parsedProto, err := protoparser.Parse(protoFile)
	if err != nil {
		return nil, fmt.Errorf("parsing proto parse: %w", err)
	}
	messages := map[string]message{}
	enums := map[string]enum{}
	all := map[string]markdownTableRenderer{}

	for _, el := range parsedProto.ProtoBody {
		switch protoElementKind := el.(type) {
		case *parser.Enum:
			et := enum{
				members:     make([]enumMember, 0),
				Description: protoElementKind.EnumName,
			}
			for _, eb := range protoElementKind.EnumBody {
				switch fld := eb.(type) {
				case *parser.EnumField:
					en := enumMember{
						name:  fld.Ident,
						value: fld.Number,
					}
					if fld.InlineComment != nil {
						if strings.Contains(fld.InlineComment.Raw, "//") {
							en.description = strings.SplitAfterN(fld.InlineComment.Raw, " ", 2)[1]
						}
					}
					et.members = append(et.members, en)
				}
			}
			enums[protoElementKind.EnumName] = et
			all[protoElementKind.EnumName] = et
		case *parser.Message:
			mt := message{
				members:     []messageMember{},
				Description: protoElementKind.MessageName,
			}
			for _, messageElement := range protoElementKind.MessageBody {
				switch messageElementType := messageElement.(type) {
				case *parser.Field:
					if protoElementKind.MessageName == "RetryStrategy" {
						fmt.Println("strategy")
					}
					mb := messageMember{
						name:     messageElementType.FieldName,
						typ:      messageElementType.Type,
						usesType: messageElementType.Type,
					}
					if messageElementType.InlineComment != nil {
						if strings.Contains(messageElementType.InlineComment.Raw, "//") {
							mb.description = strings.SplitAfterN(messageElementType.InlineComment.Raw, " ", 2)[1]
						}
					}
					if isUserDefinedType(messageElementType.Type) {
						mt.referencedUserDefinedElements = append(mt.referencedUserDefinedElements, messageElementType.Type)
					}
					mt.members = append(mt.members, mb)
				case *parser.MapField:
					mb := messageMember{
						name:     messageElementType.MapName,
						typ:      "map[" + messageElementType.KeyType + "]" + messageElementType.Type,
						usesType: messageElementType.Type,
					}
					if messageElementType.InlineComment != nil {
						if strings.Contains(messageElementType.InlineComment.Raw, "//") {
							mb.description = strings.SplitAfterN(messageElementType.InlineComment.Raw, " ", 2)[1]
						}
					}
					if isUserDefinedType(messageElementType.Type) {
						mt.referencedUserDefinedElements = append(mt.referencedUserDefinedElements, messageElementType.Type)
					}
					mt.members = append(mt.members, mb)
				}
			}
			messages[protoElementKind.MessageName] = mt
			all[protoElementKind.MessageName] = mt
		case *parser.Service:
			svc := service{
				name:               protoElementKind.ServiceName,
				rpcs:               make([]rpc, 0),
				referencedElements: make([]string, 0),
			}
			for _, serviceBodyEntry := range protoElementKind.ServiceBody {
				switch rpcEndpoint := serviceBodyEntry.(type) {
				case *parser.RPC:
					rpcEp := rpc{
						name: rpcEndpoint.RPCName,
					}
					var inlineComment string
					if rpcEndpoint.InlineComment != nil {
						if strings.Contains(rpcEndpoint.InlineComment.Raw, "//") {
							inlineComment = strings.SplitAfterN(rpcEndpoint.InlineComment.Raw, "//", 2)[1]
						}
					}
					rpcEp.description = inlineComment

					if rpcEndpoint.RPCRequest != nil {
						rpcEp.request = rpcEndpoint.RPCRequest.MessageType
						svc.referencedElements = append(svc.referencedElements, rpcEndpoint.RPCRequest.MessageType)
					}
					if rpcEndpoint.RPCResponse != nil {
						rpcEp.response = rpcEndpoint.RPCResponse.MessageType
						svc.referencedElements = append(svc.referencedElements, rpcEndpoint.RPCResponse.MessageType)
					}

					svc.rpcs = append(svc.rpcs, rpcEp)
				}
			}
			all[protoElementKind.ServiceName] = svc
		}
	}

	return &protoElements{
		all:      all,
		messages: messages,
		enums:    enums,
	}, nil
}

func isUserDefinedType(protoElementName string) bool {
	_, isProtoScalarType := protoScalarTypes[protoElementName]
	return !isProtoScalarType
}

func output(protoElems *protoElements, s string, done map[string]struct{}, f *os.File) error {
	if _, ok := done[s]; ok {
		return nil
	}
	element := protoElems.all[s]

	if err := element.render(f, protoElems); err != nil {
		return fmt.Errorf("writing table: %w", err)
	}

	done[s] = struct{}{}

	for _, referencedElement := range element.getReferencedUserDefinedTypes() {
		if _, ok := done[referencedElement]; ok {
			continue
		}
		if err := output(protoElems, referencedElement, done, f); err != nil {
			return fmt.Errorf("recursing into type %s: %w", referencedElement, err)
		}
	}
	return nil
}
