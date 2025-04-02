package main

import (
	"fmt"
	"github.com/yoheimuta/go-protoparser"
	"github.com/yoheimuta/go-protoparser/parser"
	"os"
	"strings"
)

type protoElements struct {
	messages map[string]model
	enums    map[string]enum
}

// TODO genericise, can we have a common enum|modelParent???
// maybe call them element and elementChildren???
// or can we do something interesting by extending the golang type???
// its just a container that has a list of members
// if we can do this, we can remove nearly all of the code duplication below
type enum struct {
	members     []enumMember
	Description string
}

func (e enum) renderTableHeading(f *os.File) error {
	if _, err := fmt.Fprintln(f, "###", e.Description, "(Enum)"); err != nil {
		return fmt.Errorf("writing enum title: %w", err)
	}
	if _, err := fmt.Fprintln(f); err != nil {
		return fmt.Errorf("writing enum blank line: %w", err)
	}
	if _, err := fmt.Fprintln(f, "| name | value | description |"); err != nil {
		return fmt.Errorf("writing enum headings: %w", err)
	}
	if _, err := fmt.Fprintln(f, "|------|------|-------------|"); err != nil {
		return fmt.Errorf("writing enum separator: %w", err)
	}
	return nil
}

type enumMember struct {
	name        string
	value       string
	description string
}

func (em enumMember) renderTableRow(f *os.File, _ *protoElements, _ map[string]struct{}, _ map[string]struct{}) error {
	desc := em.description
	if strings.Contains(desc, "valid-value:") {
		sp := strings.SplitN(desc, "valid-value:", 2)
		desc = strings.TrimSpace(sp[0])
	}
	if _, err := fmt.Fprintln(f, "|", em.name, "|", em.value, "|", desc, "|"); err != nil {
		return fmt.Errorf("writing enum row: %w", err)
	}
	return nil
}

type model struct {
	members     []modelMember
	Description string
}

func (m model) renderTableHeading(f *os.File) error {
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
	return nil
}

type modelMember struct {
	name        string
	typ         string
	usesType    string
	description string
}

func (member modelMember) renderTableRow(f *os.File, protoElems *protoElements, referencedMessages map[string]struct{}, referencedEnums map[string]struct{}) error {
	var validation = " "
	if _, ok := protoElems.messages[member.usesType]; ok {
		validation = " - "
		referencedMessages[member.usesType] = struct{}{}
	}
	if _, ok := protoElems.enums[member.usesType]; ok {
		validation = " enum "
		referencedEnums[member.usesType] = struct{}{}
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

	return nil
}

type markdownTableHeading interface {
	renderTableHeading(f *os.File) error
}
type markdownTableRow interface {
	renderTableRow(f *os.File, elems *protoElements) error
}

func main() {
	protoElems, err := parseProto()
	if err != nil {
		panic(err)
	}
	// now output the messages as markdown
	err = outputDocs(protoElems, "TaskSpec", "model/taskspec.md")
	// TODO can we add something here to output services so we can get docs for the API???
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
	messages := map[string]model{}
	enums := map[string]enum{}

	//TODO can I accumulate a map of the different element types in the proto body
	//and use this as a lookup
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
		case *parser.Message:
			mt := model{
				members:     []modelMember{},
				Description: protoElementKind.MessageName,
			}
			for _, messageElement := range protoElementKind.MessageBody {
				switch messageElementType := messageElement.(type) {
				case *parser.Field:
					if protoElementKind.MessageName == "RetryStrategy" {
						fmt.Println("strategy")
					}
					mb := modelMember{
						name:     messageElementType.FieldName,
						typ:      messageElementType.Type,
						usesType: messageElementType.Type,
					}
					if messageElementType.InlineComment != nil {
						if strings.Contains(messageElementType.InlineComment.Raw, "//") {
							mb.description = strings.SplitAfterN(messageElementType.InlineComment.Raw, " ", 2)[1]
						}
					}
					mt.members = append(mt.members, mb)
				case *parser.MapField:
					mb := modelMember{
						name:     messageElementType.MapName,
						typ:      "map[" + messageElementType.KeyType + "]" + messageElementType.Type,
						usesType: messageElementType.Type,
					}
					if messageElementType.InlineComment != nil {
						if strings.Contains(messageElementType.InlineComment.Raw, "//") {
							mb.description = strings.SplitAfterN(messageElementType.InlineComment.Raw, " ", 2)[1]
						}
					}
					mt.members = append(mt.members, mb)
				}
			}
			messages[protoElementKind.MessageName] = mt
		}
	}

	return &protoElements{
		messages: messages,
		enums:    enums,
	}, nil
}

func output(protoElems *protoElements, s string, done map[string]struct{}, f *os.File) error {
	referencedMessages := make(map[string]struct{})
	referencedEnums := make(map[string]struct{})
	if _, ok := done[s]; ok {
		return nil
	}
	//TODO can we traverse the graph defined in msg to construct a flat list of proto elements to
	//output?
	//This would
	//  stop this output function from doing two things
	//  if this output function is purely responsible for acting on output,
	//  it could perhaps then be generalised and replace eoutput
	msg := protoElems.messages[s]

	if err := msg.renderTableHeading(f); err != nil {
		return fmt.Errorf("writing table heading: %w", err)
	}

	for _, member := range msg.members {
		if err := member.renderTableRow(f, protoElems, referencedMessages, referencedEnums); err != nil {
			return fmt.Errorf("writing row:%w", err)
		}
	}
	done[s] = struct{}{}
	for k := range referencedMessages {
		if _, ok := done[k]; ok {
			continue
		}
		if err := output(protoElems, k, done, f); err != nil {
			return fmt.Errorf("recursing into type %s: %w", k, err)
		}
	}
	for k := range referencedEnums {
		if _, ok := done[k]; ok {
			continue
		}
		if err := eoutput(protoElems, k, done, f); err != nil {
			return fmt.Errorf("recursing into enum %s: %w", k, err)
		}
	}
	return nil
}

func eoutput(elems *protoElements, s string, done map[string]struct{}, f *os.File) error {
	if _, ok := done[s]; ok {
		return nil
	}
	enm := elems.enums[s]
	if err := enm.renderTableHeading(f); err != nil {
		return fmt.Errorf("writing table heading: %w", err)
	}

	for _, member := range enm.members {
		if err := member.renderTableRow(f, elems, nil, nil); err != nil {
			return fmt.Errorf("writing table row: %w", err)
		}
	}
	done[s] = struct{}{}
	return nil
}
