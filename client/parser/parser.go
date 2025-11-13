package parser

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/antchfx/xmlquery"
	"github.com/antchfx/xpath"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/linter"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/model"
	errors2 "gitlab.com/shar-workflow/shar/server/errors"
	"golang.org/x/exp/slices"

	"github.com/relvacode/iso8601"
)

//goland:noinspection HttpUrlsUsage
const bpmnNS = "http://www.omg.org/spec/BPMN/20100524/MODEL"

// Parse parses BPMN, and turns it into a SHAR state machine
func Parse(ctx context.Context, defaultEngine expression.Engine, name string, rdr io.Reader) (*model.Workflow, error) {
	raw, err := io.ReadAll(rdr)
	if err != nil {
		return nil, fmt.Errorf("read bytes: %w", err)
	}
	msgs := make(map[string]string)
	errs := make(map[string]string)
	bpmnDoc, err := xmlquery.Parse(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("parse xml: %w", err)
	}

	///TODO: Align namespace for the parse (the aliases are used in the XML navigation instead of the namespaces)

	prXmls, err := selectElements(bpmnDoc, "//bpmn:process")
	if err != nil {
		return nil, fmt.Errorf("select elements: %w", err)
	}
	wf := &model.Workflow{
		Name:             name,
		Process:          make(map[string]*model.Process, len(prXmls)),
		MessageReceivers: make(map[string]*model.MessageReceivers),
	}
	if collaboration, err := selectElements(bpmnDoc, "//bpmn:collaboration"); err != nil {
		return nil, fmt.Errorf("select elements: %w", err)
	} else if len(collaboration) > 0 {
		if err := parseCollaboration(wf, collaboration[0]); err != nil {
			return nil, fmt.Errorf("parse collaboration: %w", err)
		}
	} else {
		wf.Collaboration = &model.Collaboration{}
	}
	for _, prXML := range prXmls {
		pr := &model.Process{
			Elements: make([]*model.Element, 0),
		}
		msgXML, err := selectElements(bpmnDoc, "//bpmn:message")
		if err != nil {
			return nil, fmt.Errorf("select message elements: %w", err)
		}
		errXML, err := selectElements(bpmnDoc, "//bpmn:error")
		if err != nil {
			return nil, fmt.Errorf("select error elements: %w", err)
		}
		if err := parseProcess(bpmnDoc, wf, prXML, pr, msgXML, errXML, msgs, errs); err != nil {
			return nil, fmt.Errorf("parse process: %w", err)
		}
		wf.Process[pr.Id] = pr
	}

	elementsById := common.ElementTable(wf)
	for _, e := range elementsById {
		err = element.AttachLinkElementOutbounds(e, elementsById)
		if err != nil {
			return nil, fmt.Errorf("attach link elements: %w", err)
		}
	}

	if err := tagWorkflow(wf); err != nil {
		return nil, fmt.Errorf("an error occured parsing the workflow: %w", err)
	}

	if msgs, err := linter.Lint(wf, true); err != nil {
		for _, i := range msgs {
			fmt.Fprintf(os.Stderr, "%v: %s", i.Type, i.Text)
		}
		return nil, fmt.Errorf("linting found issues: %w", err)
	}

	if err := validModel(ctx, wf); err != nil {
		return nil, fmt.Errorf("model is invalid: %w", err)
	}
	for _, process := range wf.Process {
		elesById := make(map[string]*model.Element)
		common.IndexProcessElements(process.Elements, elesById)

		err = processElements(elesById)
		if err != nil {
			return nil, fmt.Errorf("populate element gateway relationships: %w", err)
		}
	}
	compressed, err := compress(raw)
	if err != nil {
		return nil, fmt.Errorf("compress bpmn source: %w", err)
	}
	wf.GzipSource = compressed
	wf.Name = name

	if err := staticAnalyze(ctx, &expression.ExprEngine{}, wf); err != nil {
		return nil, fmt.Errorf("static analysis failed: %w", err)
	}

	return wf, nil
}

type elementContext struct {
	withinGateways                  map[string]string
	convergentGatewayElementOutputs map[string]map[string]string
}

func (ec elementContext) deepCopy() elementContext {
	cpy := elementContext{withinGateways: make(map[string]string), convergentGatewayElementOutputs: ec.convergentGatewayElementOutputs}

	//if we don't do this, future context changes/deletes will incorrectly
	//remove gateway entries for the other branches of a divergent gateway
	for convergentGatewayElementId, v := range ec.withinGateways {
		cpy.withinGateways[convergentGatewayElementId] = v
	}

	return cpy
}

type elementHandler func(ele *model.Element, ec elementContext) (elementContext, error)

func gatewayElementHandler(ele *model.Element, ec elementContext) (elementContext, error) {
	if ele.Type == element.Gateway {
		if ele.Gateway.Direction == model.GatewayDirection_divergent {
			convergentGatewayElementId := ele.Gateway.ReciprocalId
			ec.withinGateways[convergentGatewayElementId] = ""
			ec.convergentGatewayElementOutputs[convergentGatewayElementId] = make(map[string]string)
		}
		if ele.Gateway.Direction == model.GatewayDirection_convergent {
			delete(ec.withinGateways, ele.Id)

			//populate output transforms into convergent gateway here
			if ele.OutputTransform == nil {
				ele.OutputTransform = make(map[string]string)
			}
			elementOutputs := ec.convergentGatewayElementOutputs[ele.Id]
			for elementOutputName, expr := range elementOutputs {
				ele.OutputTransform[elementOutputName] = expr
			}
		}
	} else {
		ele.WithinGateways = ec.withinGateways
		if len(ec.withinGateways) > 0 {
			//collect outputs of elements within gateways
			for convergentGatewayId := range ec.withinGateways {
				var gatewayElementOutputs map[string]string
				var ok bool
				if gatewayElementOutputs, ok = ec.convergentGatewayElementOutputs[convergentGatewayId]; !ok {
					gatewayElementOutputs = make(map[string]string)
					ec.convergentGatewayElementOutputs[convergentGatewayId] = gatewayElementOutputs
				}
				for outputVarName, expr := range ele.OutputTransform {
					gatewayElementOutputs[outputVarName] = expr
				}
			}
		}
	}

	return ec, nil
}

type visitedElement struct {
	id          string
	elementType string
}

func processElements(elesById map[string]*model.Element) error {
	startEvents := findStartEvent(elesById)

	geh := gatewayElementHandler
	ec := elementContext{withinGateways: make(map[string]string), convergentGatewayElementOutputs: make(map[string]map[string]string)}
	visitedElements := make(map[string]visitedElement)
	for _, startEvent := range startEvents {
		err := traverse(startEvent, elesById, visitedElements, ec, geh)
		if err != nil {
			return fmt.Errorf("traversing process elements: %w", err)
		}
	}

	return nil
}

func traverse(ele *model.Element, elesById map[string]*model.Element, visitedElements map[string]visitedElement, ec elementContext, elementHandler elementHandler) error {
	if ele.Type == element.EndEvent || ele.Type == element.CompensateEndEvent || ele.Type == element.ErrorEndEvent {
		return nil
	}
	if visited, alreadyVisited := visitedElements[ele.Id]; alreadyVisited && visited.elementType != element.Gateway { //handle cycles
		return nil
	} else {
		visitedElements[ele.Id] = visitedElement{id: ele.Id, elementType: ele.Type}
	}

	ec, err := elementHandler(ele, ec)
	if err != nil {
		return fmt.Errorf("handling element '%s': err: %w", ele.Type, err)
	}

	for _, target := range ele.Outbound.Target {
		eleId := target.Target
		nextElement := elesById[eleId]

		newElementContext := ec.deepCopy()
		err := traverse(nextElement, elesById, visitedElements, newElementContext, elementHandler)
		if err != nil {
			return fmt.Errorf("traversing elements in process: %w", err)
		}
	}

	return nil
}

func findStartEvent(elesById map[string]*model.Element) []*model.Element {
	var startElements []*model.Element
	for _, el := range elesById {
		if el.Type == element.StartEvent || el.Type == element.TimedStartEvent {
			startElements = append(startElements, el)
		}
	}
	return startElements
}

func parseCollaboration(wf *model.Workflow, collaboration *xmlquery.Node) error {
	c := &model.Collaboration{}
	collabs, err := selectElements(collaboration, "bpmn:participant")
	if err != nil {
		return fmt.Errorf("selecting participants: %w", err)
	}
	for _, i := range collabs {
		c.Participant = append(c.Participant,
			&model.Participant{
				Id:        i.SelectElement("@id").InnerText(),
				ProcessId: i.SelectElement("@processRef").InnerText(),
			},
		)
	}
	messageFlows, err := selectElements(collaboration, "bpmn:messageFlow")
	if err != nil {
		return fmt.Errorf("selecting message flows: %w", err)
	}
	for _, i := range messageFlows {
		c.MessageFlow = append(c.MessageFlow,
			&model.MessageFlow{
				Id:        i.SelectElement("@id").InnerText(),
				Sender:    i.SelectElement("@sourceRef").InnerText(),
				Recipient: i.SelectElement("@targetRef").InnerText(),
			},
		)
	}
	wf.Collaboration = c
	return nil
}

func parseProcess(bpmnDoc *xmlquery.Node, wf *model.Workflow, prXML *xmlquery.Node, pr *model.Process, msgXML []*xmlquery.Node, errXML []*xmlquery.Node, msgs map[string]string, errs map[string]string) error {
	pr.Id = prXML.SelectAttr("id")
	if msgXML != nil {
		if err := parseMessages(bpmnDoc, wf, msgXML, msgs); err != nil {
			return fmt.Errorf("parse messages: %w", err)
		}
	}
	pr.Executable = prXML.SelectAttr("isExecutable") == "true"
	for _, processElement := range prXML.SelectElements("*") {
		if err := parseElements(bpmnDoc, wf, pr, processElement, msgs, errs); err != nil {
			return fmt.Errorf("failed to parse elements: %w", err)
		}
	}

	if errXML != nil {
		parseErrors(bpmnDoc, wf, errXML, errs)
	}
	boundaryEvents, err := selectElements(prXML, "./bpmn:boundaryEvent")
	if err != nil {
		return fmt.Errorf("selecting boundary events: %w", err)
	}
	for _, boundaryEvent := range boundaryEvents {
		els := make(map[string]*model.Element)
		common.IndexProcessElements(pr.Elements, els)
		if err := parseBoundaryEvent(bpmnDoc, boundaryEvent, pr, els); err != nil {
			return fmt.Errorf("parsing boundary events: %w", err)
		}
	}
	return nil
}

func findAllElementsWithinGateways(elesById map[string]*model.Element) map[string]map[string]struct{} {
	convergentGatewayBranchElementIds := make(map[string]map[string]struct{})

	divergentConvergentGateways := make(map[string]string)
	for _, ele := range elesById {
		if ele.Type == element.Gateway && ele.Gateway.Direction == model.GatewayDirection_convergent {
			convergentGatewayId := ele.Id
			divergentGatewayId := ele.Gateway.ReciprocalId
			divergentConvergentGateways[divergentGatewayId] = convergentGatewayId
		}
	}

	for divergentGatewayId, convergentGatewayId := range divergentConvergentGateways {
		divergentGateway := elesById[divergentGatewayId]

		gatewayElementIdsOnAllBranches := make(map[string]struct{})
		findGatewayBranchElements(divergentGateway, convergentGatewayId, gatewayElementIdsOnAllBranches, elesById)

		convergentGatewayBranchElementIds[convergentGatewayId] = gatewayElementIdsOnAllBranches
	}

	return convergentGatewayBranchElementIds
}

func findGatewayBranchElements(el *model.Element, convergentGatewayId string, gatewayBranchElementIds map[string]struct{}, elesById map[string]*model.Element) {
	for _, target := range el.Outbound.Target {
		targetEle := elesById[target.Target]
		gatewayBranchElementIds[targetEle.Id] = struct{}{}

		if targetEle.Id == convergentGatewayId {
			return
		} else {
			findGatewayBranchElements(targetEle, convergentGatewayId, gatewayBranchElementIds, elesById)
		}
	}
}

func findElementIdsWithType(eleIds []string, typ string, elements []*model.Element) []string {
	idx := slices.IndexFunc(elements, func(e *model.Element) bool {
		return e.Type == typ
	})
	if idx == -1 {
		return eleIds
	}
	eleIds = append(eleIds, elements[idx].Id)
	return findElementIdsWithType(eleIds, typ, elements[idx+1:])
}

func parseMessages(doc *xmlquery.Node, wf *model.Workflow, msgNodes []*xmlquery.Node, msgs map[string]string) error {
	m := make([]*model.Element, len(msgNodes))
	for i, x := range msgNodes {
		m[i] = &model.Element{
			Id:   x.SelectElement("@id").InnerText(),
			Name: x.SelectElement("@name").InnerText(),
		}
		msgs[m[i].Id] = m[i].Name
		if err := parseZeebeExtensions(doc, m[i], x); err != nil {
			return fmt.Errorf("parsing zebee extensions: %w", err)
		}
	}
	wf.Messages = m
	return nil
}

func parseErrors(_ *xmlquery.Node, wf *model.Workflow, errNodes []*xmlquery.Node, errs map[string]string) {
	m := make([]*model.Error, len(errNodes))
	for i, x := range errNodes {
		m[i] = &model.Error{
			Id:   x.SelectElement("@id").InnerText(),
			Name: x.SelectElement("@name").InnerText(),
			Code: x.SelectElement("@errorCode").InnerText(),
		}
		errs[m[i].Id] = m[i].Name
	}
	wf.Errors = m
}

func parseElements(doc *xmlquery.Node, wf *model.Workflow, pr *model.Process, processElement *xmlquery.Node, msgs map[string]string, errs map[string]string) error {
	if processElement.NamespaceURI == bpmnNS {
		el := &model.Element{
			Type: processElement.Data,
		}

		switch processElement.Data {
		// These are handled specially
		case "sequenceFlow", "incoming", "outgoing", "extensionElements", "boundaryEvent", "documentation", "association":
			return nil
		// Intermediate catch events need special processing
		case "intermediateThrowEvent":
			if err := parseIntermediateThrowEvent(processElement, el); err != nil {
				return fmt.Errorf("parse intermediate throw event: %w", err)
			}
		case "startEvent":
			if err := parseStartEvent(processElement, el, msgs, errs, pr.Id, wf); err != nil {
				return fmt.Errorf("parse start event: %w", err)
			}
		case "endEvent":
			if err := parseEndEvent(doc, processElement, el); err != nil {
				return fmt.Errorf("parse end event: %w", err)
			}
		case "exclusiveGateway":
			el.Type = element.Gateway
			el.Gateway = &model.GatewaySpec{Type: model.GatewayType_exclusive}
		case "parallelGateway":
			el.Type = element.Gateway
			el.Gateway = &model.GatewaySpec{Type: model.GatewayType_parallel}
		case "inclusiveGateway":
			el.Type = element.Gateway
			el.Gateway = &model.GatewaySpec{Type: model.GatewayType_inclusive}
		}

		parseCoreValues(processElement, el)
		if err := parseFlowInOut(doc, processElement, el); err != nil {
			return fmt.Errorf("parse flow in/out: %w", err)
		}
		if err := parseDocumentation(processElement, el); err != nil {
			return fmt.Errorf("parse documentation: %w", err)
		}
		if err := parseElementErrors(doc, processElement, el); err != nil {
			return fmt.Errorf("parse element errors: %w", err)
		}
		if err := parseZeebeExtensions(doc, el, processElement); err != nil {
			return fmt.Errorf("parse zebee extensions: %w", err)
		}
		if err := parseSubprocess(doc, wf, pr, el, processElement, msgs, errs); err != nil {
			return fmt.Errorf("parse sub-processes: %w", err)
		}
		if err := parseSubscription(wf, el, processElement, msgs, errs); err != nil {
			return fmt.Errorf("parse subscription: %w", err)
		}
		pr.Elements = append(pr.Elements, el)
	}
	return nil
}

func parseEndEvent(doc *xmlquery.Node, i *xmlquery.Node, el *model.Element) error {
	el.Type = element.EndEvent
	if compRef, err := selectElement(i, "//bpmn:compensateEventDefinition/@id"); err != nil {
		return fmt.Errorf("parse compensation event definition: %w", err)
	} else if compRef != nil {
		el.Type = element.CompensateEndEvent
	}
	if errRef, err := selectElement(i, "//bpmn:errorEventDefinition/@id"); err != nil {
		return fmt.Errorf("parse error event definition: %w", err)
	} else if errRef != nil {
		el.Type = element.ErrorEndEvent
		if err := parseElementErrors(doc, i, el); err != nil {
			return fmt.Errorf("parse element errors: %w", err)
		}
	}
	return nil
}

func parseIntermediateThrowEvent(i *xmlquery.Node, el *model.Element) error {
	if i.Data == "intermediateThrowEvent" {
		if def, err := selectElement(i, "bpmn:linkEventDefinition/@name"); err != nil {
			return fmt.Errorf("parse link event definition: %w", err)
		} else if def != nil {
			el.Type = element.LinkIntermediateThrowEvent
			el.Execute = def.InnerText()
		}
		if def, err := selectElement(i, "bpmn:messageEventDefinition"); err != nil {
			return fmt.Errorf("parse message event definition: %w", err)
		} else if def != nil {
			el.Type = element.MessageIntermediateThrowEvent
		}
	}
	return nil
}

func parseStartEvent(n *xmlquery.Node, el *model.Element, msgs map[string]string, errs map[string]string, processId string, wf *model.Workflow) error {
	if def, err := selectElement(n, "bpmn:timerEventDefinition"); err != nil {
		return fmt.Errorf("parse timer event definition: %w", err)
	} else if def != nil {
		timeCycle, err := selectElement(def, "bpmn:timeCycle/text()")
		if err != nil {
			return fmt.Errorf("parse time cycle: %w", err)
		}
		timeDate, err := selectElement(def, "bpmn:timeDate/text()")
		if err != nil {
			return fmt.Errorf("parse time date: %w", err)
		}
		if timeCycle == nil && timeDate == nil {
			return fmt.Errorf("parse start event: %w", errors2.ErrBadTimerEventDefinition)
		}
		var t *model.WorkflowTimerDefinition
		if timeDate != nil {
			tval, err := iso8601.ParseString(timeDate.Data)
			if err != nil {
				return fmt.Errorf("parse ISO8601 duration: %w", err)
			}
			t = &model.WorkflowTimerDefinition{
				Type:  model.WorkflowTimerType_fixed,
				Value: tval.UnixNano(),
			}
		} else {
			parts := strings.Split(timeCycle.Data, "/")
			if len(timeCycle.Data) == 0 || len(parts) > 2 || timeCycle.Data[0] != 'R' || !strings.Contains(timeCycle.Data, "/") {
				return fmt.Errorf("time cycle was malformed: %w", errors2.ErrBadTimeCycle)
			}

			repeat, err := strconv.Atoi(parts[0][1:])
			if err != nil {
				return fmt.Errorf("parse time cycle repeat: %w", errors2.ErrBadTimeCycle)
			}
			dur, err := ParseISO8601(parts[1])
			if err != nil {
				return fmt.Errorf("parse ISO 8601 failed: %w", err)
			}
			t = &model.WorkflowTimerDefinition{
				Type:       model.WorkflowTimerType_duration,
				Value:      dur.timeDuration().Nanoseconds(),
				Repeat:     int64(repeat),
				DropEvents: false,
			}
		}
		el.Timer = t
		el.Type = element.TimedStartEvent
	}
	if def, err := selectElement(n, "bpmn:messageEventDefinition"); err != nil {
		return fmt.Errorf("parse message event definition: %w", err)
	} else if def != nil {
		messageName := msgs[def.SelectAttr("messageRef")]
		el.Msg = messageName
		el.Type = element.StartEvent
		addReceiverForMessage(wf.MessageReceivers, wf.Name, messageName, &model.MessageReceiver{Id: n.SelectAttr("id"), ProcessIdToStart: processId})
	}
	if def, err := selectElement(n, "bpmn:errorEventDefinition"); err != nil {
		return fmt.Errorf("parse error event definition: %w", err)
	} else if def != nil {
		el.Type = element.ErrorStartEvent
	}
	return nil
}

func parseElementErrors(doc *xmlquery.Node, i *xmlquery.Node, el *model.Element) error {
	if errorRef, err := selectElement(i, "//bpmn:errorEventDefinition/@errorRef"); err != nil {
		return fmt.Errorf("selecting error event definition: %w", err)
	} else if errorRef != nil {
		tg := doc.SelectElement("//*[@id=\"" + errorRef.InnerText() + "\"]")
		el.Error = &model.Error{
			Id:   tg.SelectAttr("id"),
			Code: tg.SelectAttr("errorCode"),
			Name: tg.SelectAttr("name"),
		}
	}
	return nil
}

func parseBoundaryEvent(bpmnDoc *xmlquery.Node, boundaryEvent *xmlquery.Node, pr *model.Process, els map[string]*model.Element) error {
	attach := boundaryEvent.SelectAttr("attachedToRef")
	var el *model.Element
	for _, i := range pr.Elements {
		if i.Id == attach {
			el = i
			break
		}
	}
	if err := parseCompensationEventData(
		bpmnDoc, boundaryEvent, el, "//bpmn:compensateEventDefinition/@id",
		func(ref *xmlquery.Node, attach *model.Element, target string) any {
			attach.CompensateWith = &target
			els[target].IsForCompensation = true
			return nil
		},
	); err != nil {
		return fmt.Errorf("processing error event definition: %w", err)
	}
	if err := parseBoundaryEventData(
		bpmnDoc, boundaryEvent, el, "//bpmn:errorEventDefinition/@errorRef",
		func(ref *xmlquery.Node, attach *model.Element, target string) any {
			ev, err := selectElement(boundaryEvent, "//bpmn:errorEventDefinition/@id")
			if err != nil {
				return fmt.Errorf("selecting error event definition: %w", err)
			}
			newCatchErr := &model.CatchError{
				Id:      ev.InnerText(),
				ErrorId: ref.InnerText(),
				Target:  target,
			}
			attach.Errors = append(el.Errors, newCatchErr)
			return newCatchErr
		},
	); err != nil {
		return fmt.Errorf("processing error event definition: %w", err)
	}
	if err := parseBoundaryEventData(
		bpmnDoc, boundaryEvent, el, "//bpmn:timerEventDefinition",
		func(ref *xmlquery.Node, attach *model.Element, target string) any {
			dur, err := selectElement(boundaryEvent, "//bpmn:timeDuration")
			if err != nil {
				return fmt.Errorf("selecting time duration: %w", err)
			}
			durationExpr := dur.InnerText()
			be, err := selectElement(boundaryEvent, "//bpmn:timerEventDefinition/@id")
			if err != nil {
				return fmt.Errorf("selecting timer event definition: %w", err)
			}
			newTimer := &model.Timer{
				Id:       be.InnerText(),
				Duration: durationExpr,
				Target:   target,
			}
			el.BoundaryTimer = append(el.BoundaryTimer, newTimer)
			return newTimer
		},
	); err != nil {
		return fmt.Errorf("processing error event definition: %w", err)
	}
	return nil
}

func parseBoundaryEventData(doc *xmlquery.Node, node *xmlquery.Node, attachRef *model.Element, selector string, fn func(*xmlquery.Node, *model.Element, string) any) error {
	if ref, err := selectElement(node, selector); err != nil {
		return fmt.Errorf("selecting boundary event definition: %w", err)
	} else if ref != nil {
		allFlow, err := selectElements(node, "..//bpmn:sequenceFlow")
		if err != nil {
			return fmt.Errorf("selecting sequence flows: %w", err)
		}
		outgoing, err := selectElement(node, "//bpmn:outgoing")
		if err != nil {
			return fmt.Errorf("selecting outgoing: %w", err)
		}
		flowID := outgoing.InnerText()
		var target string
		for _, v := range allFlow {
			if v.SelectAttr("id") == flowID {
				target = v.SelectAttr("targetRef")
			}
		}
		newNode := fn(ref, attachRef, target)
		if err := parseZeebeExtensions(doc, newNode, node); err != nil {
			return fmt.Errorf("parsing zebee extensions: %w", err)
		}
	}
	return nil
}

func parseCompensationEventData(bpmnDoc *xmlquery.Node, node *xmlquery.Node, attachRef *model.Element, selector string, fn func(*xmlquery.Node, *model.Element, string) any) error {
	if ref, err := selectElement(node, selector); err != nil {
		return fmt.Errorf("selecting compensation event definition: %w", err)
	} else if ref != nil {
		eventId := node.SelectAttr("id")
		associations, err := selectElements(bpmnDoc, "//bpmn:association")
		if err != nil {
			return fmt.Errorf("selecting associations: %w", err)
		}
		var target string
		for _, v := range associations {
			if v.SelectAttr("sourceRef") == eventId {
				target = v.SelectAttr("targetRef")
				newNode := fn(node, attachRef, target)
				if err := parseZeebeExtensions(bpmnDoc, newNode, node); err != nil {
					return fmt.Errorf("parsing zebee extensions: %w", err)
				}
			}
		}
	}
	return nil
}
func parseSubscription(wf *model.Workflow, el *model.Element, i *xmlquery.Node, msgs map[string]string, _ map[string]string) error {
	if i.Data == "intermediateCatchEvent" {
		if x, err := selectElement(i, "bpmn:messageEventDefinition/@messageRef"); err != nil {
			return fmt.Errorf("selecting message event definition: %w", err)
		} else if x != nil {
			ref := x.InnerText()
			el.Type = element.MessageIntermediateCatchEvent
			messageName := msgs[ref]
			el.Msg = messageName

			addReceiverForMessage(wf.MessageReceivers, wf.Name, messageName, &model.MessageReceiver{Id: el.Id})

			c, err := getCorrelation(wf.Messages, el.Msg)
			if err != nil {
				return fmt.Errorf("get subscription correlation: %w", err)
			}
			el.Execute = c
			return nil
		}
		if x, err := selectElement(i, "bpmn:timerEventDefinition/bpmn:timeDuration"); err != nil {
			return fmt.Errorf("selecting time duration: %w", err)
		} else if x != nil {
			ref := x.InnerText()
			el.Type = element.TimerIntermediateCatchEvent
			dur, err := parseDuration(ref)
			if err != nil {
				return fmt.Errorf("parse duration: %w", err)
			}
			el.Execute = dur
			return nil
		}
		if x, err := selectElement(i, "bpmn:linkEventDefinition/@name"); err != nil {
			return fmt.Errorf("selecting link event definition: %w", err)
		} else if x != nil {
			name := x.InnerText()
			el.Type = element.LinkIntermediateCatchEvent
			el.Execute = name
			return nil
		}
	}
	return nil
}

func addReceiverForMessage(messageReceivers map[string]*model.MessageReceivers, workflowName string, messageName string, messageReceiver *model.MessageReceiver) {
	receiversForMessage, ok := messageReceivers[messageName]
	if !ok {
		messageReceivers[messageName] = &model.MessageReceivers{AssociatedWorkflowName: workflowName, MessageReceiver: []*model.MessageReceiver{messageReceiver}}
	} else {
		receiversForMessage.MessageReceiver = append(receiversForMessage.MessageReceiver, messageReceiver)
	}
}

func parseDuration(ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if len(ref) == 0 {
		return "", fmt.Errorf("empty Duration found")
	}
	d, err := ParseISO8601(ref)
	if err != nil {
		if ref[1] == '=' {
			return ref, nil
		}
		return "", err
	}
	return strconv.Itoa(int(d.timeDuration().Nanoseconds())), nil
}

func getCorrelation(messages []*model.Element, msg string) (string, error) {
	for _, v := range messages {
		if v.Name == msg {
			return v.Execute, nil
		}
	}
	return "", fmt.Errorf("find message %s: %w", msg, errors2.ErrCorrelationFail)
}

func parseSubprocess(doc *xmlquery.Node, wf *model.Workflow, pr *model.Process, el *model.Element, i *xmlquery.Node, msgs map[string]string, errs map[string]string) error {
	if i.Data == "subProcess" {
		sp := &model.Process{
			Executable: false,
			SubProcess: true,
			Elements:   make([]*model.Element, 0),
		}
		if err := parseProcess(doc, wf, i, sp, nil, nil, msgs, errs); err != nil {
			return fmt.Errorf("parse process: %w", err)
		}
		sp.Id = pr.Id + "__" + sp.Id
		wf.Process[sp.Id] = sp
		el.Execute = sp.Id
	}
	return nil
}

func parseDocumentation(i *xmlquery.Node, el *model.Element) error {
	if e, err := selectElement(i, "bpmn:documentation"); err != nil {
		return fmt.Errorf("select documentation: %w", err)
	} else if e != nil {
		el.Documentation = e.InnerText()
	}
	return nil
}

func parseConditions(i *xmlquery.Node) ([]string, error) {
	cd, err := selectElements(i, "bpmn:conditionExpression")
	if err != nil {
		return nil, fmt.Errorf("select condition expresions: %w", err)
	}
	if len(cd) == 0 {
		return nil, nil
	}
	cds := make([]string, 0, len(cd))

	// Condition
	for _, j := range cd {
		cds = append(cds, j.InnerText())
	}
	return cds, nil
}

func parseCoreValues(i *xmlquery.Node, el *model.Element) {
	if e := i.SelectElement("@id"); e != nil {
		el.Id = e.InnerText()
	}
	if e := i.SelectElement("@name"); e != nil {
		el.Name = e.InnerText()
	}
}

func parseFlowInOut(doc *xmlquery.Node, i *xmlquery.Node, el *model.Element) error {
	targets := &model.Targets{DefaultTarget: int64(-1)}
	var def string
	if i.Data == "exclusiveGateway" {
		def = i.SelectAttr(constants.DEFAULT)
	}
	c2, err := selectElements(i, "bpmn:outgoing")
	if err != nil {
		return fmt.Errorf("select outgoing elements")
	}
	elo := make([]*model.Target, 0, len(c2))
	for ord, c := range c2 {
		sf, err := selectElement(doc, "//bpmn:sequenceFlow[@id=\""+c.InnerText()+"\"]")
		if err != nil {
			return fmt.Errorf("select sequence flow: %w", err)
		}
		tg := doc.SelectElement("//*[@id=\"" + sf.SelectElement("@targetRef").InnerText() + "\"]")
		conditions, err := parseConditions(sf)
		if err != nil {
			return fmt.Errorf("parse conditions: %w", err)
		}
		target := &model.Target{
			Id:         sf.SelectElement("@id").InnerText(),
			Target:     tg.SelectElement("@id").InnerText(),
			Conditions: conditions,
		}
		elo = append(elo, target)
		if def == target.Id {
			targets.DefaultTarget = int64(ord)
		}
	}
	if len(elo) > 0 {
		targets.Target = elo
		el.Outbound = targets
	}
	return nil
}

func compress(data []byte) ([]byte, error) {
	rdr := bytes.NewReader(data)
	compressed := &bytes.Buffer{}
	archiver := gzip.NewWriter(compressed)
	if _, err := io.Copy(archiver, rdr); err != nil {
		return nil, fmt.Errorf("fasiled to compress source: %w", err)
	}
	if err := archiver.Close(); err != nil {
		return nil, fmt.Errorf("fasiled to complete source compression: %w", err)
	}
	return compressed.Bytes(), nil
}

var nsMap = map[string]string{
	"bpmn":  "http://www.omg.org/spec/BPMN/20100524/MODEL",
	"zeebe": "http://camunda.org/schema/zeebe/1.0",
}

func selectElements(doc *xmlquery.Node, query string) ([]*xmlquery.Node, error) {
	expr, err := xpath.CompileWithNS(query, nsMap)
	if err != nil {
		return nil, fmt.Errorf("compile xpath: %w", err)
	}
	return xmlquery.QuerySelectorAll(doc, expr), nil
}

func selectElement(doc *xmlquery.Node, query string) (*xmlquery.Node, error) {
	expr, err := xpath.CompileWithNS(query, nsMap)
	if err != nil {
		return nil, fmt.Errorf("compile xpath: %w", err)
	}
	return xmlquery.QuerySelector(doc, expr), nil
}
