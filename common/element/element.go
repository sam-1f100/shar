package element

import (
	"context"
	"errors"
	"fmt"

	"gitlab.com/shar-workflow/shar/model"
)

const (
	// CallActivity - the name of the sub process launch element type.
	CallActivity = "callActivity"
	// EndEvent - the name of the process end event element type.
	EndEvent = "endEvent"
	// CompensateEndEvent - the name of the process compensate end event element type.
	CompensateEndEvent = "compensateEndEvent"
	// ErrorEndEvent - the name of the process compensate end event element type.
	ErrorEndEvent = "errorEndEvent"
	// Gateway - the name of the decision or merge element type.
	Gateway = "Gateway"
	// LinkIntermediateCatchEvent - the name of the link receiver element type.
	LinkIntermediateCatchEvent = "intermediateLinkCatchEvent"
	// LinkIntermediateThrowEvent - the name of the link sender element type.
	LinkIntermediateThrowEvent = "intermediateLinkThrowEvent"
	// ManualTask - the name of the manual task element type.
	ManualTask = "manualTask"
	// MessageIntermediateCatchEvent - the name of the message receiver element type.
	MessageIntermediateCatchEvent = "messageIntermediateCatchEvent"
	// MessageIntermediateThrowEvent - the name of the message sender element type.
	MessageIntermediateThrowEvent = "intermediateMessageThrowEvent"
	// ServiceTask - the name of the service task element type.
	ServiceTask = "serviceTask"
	// StartEvent - the name of the start event element type.
	StartEvent = "startEvent"
	// ErrorStartEvent - the name of the error triggered start event type.
	ErrorStartEvent = "errorStartEvent"
	// TimedStartEvent - the name of the time triggered start event type.
	TimedStartEvent = "timedStartEvent"
	// TimerIntermediateCatchEvent - the name of the timer triggered element type.
	TimerIntermediateCatchEvent = "timerIntermediateCatchEvent"
	// UserTask - the name of the user task element type.
	UserTask = "userTask"
	// SubProcess - the name of the subprocess element type.
	SubProcess = "subProcess"
)

// AttachLinkElementOutbounds for link throw events, attach the outbound flows
func AttachLinkElementOutbounds(el *model.Element, els map[string]*model.Element) error {
	if el.Type == LinkIntermediateThrowEvent {
		var target *model.Element
		for _, elTest := range els {
			if elTest.Type == LinkIntermediateCatchEvent && elTest.Execute == el.Execute {
				target = elTest
				break
			}
		}
		if target == nil {
			return fmt.Errorf("attaching link throw event outbound: %w", errors.New("corresponding catch not found"))
		}
		el.Outbound = &model.Targets{Target: []*model.Target{{Target: target.Id}}}
	}
	return nil
}

// CalculateStartPoints returns the start elements for execution.
func CalculateStartPoints(ctx context.Context, pr *model.Process) ([]*model.Element, error) {
	var els []*model.Element
	switch {
	case pr.SubProcess:
		startEls, err := GetExecutableStartElements(ctx, pr)
		if err != nil {
			return nil, fmt.Errorf("get executable start elements for subprocess: %w", err)
		}
		if len(els) > 0 {
			els = startEls
			break
		}
		calcStartEls, err := GetCalculatedStartElements(ctx, pr)
		if err != nil {
			return nil, fmt.Errorf("get calculated start elements: %w", err)
		}
		els = calcStartEls

	default:
		startEls, err := GetExecutableStartElements(ctx, pr)
		if err != nil {
			return nil, fmt.Errorf("get executable start elements: %w", err)
		}
		els = startEls
	}
	return els, nil
}

// GetCalculatedStartElements returns the inferred start elements for execution.
func GetCalculatedStartElements(ctx context.Context, pr *model.Process) ([]*model.Element, error) {
	outgoing := make(map[string]struct{})
	els := make([]*model.Element, 0)
	for _, i := range pr.Elements {
		if i.Outbound != nil {
			for _, j := range i.Outbound.Target {
				outgoing[j.Target] = struct{}{}
			}
		}
	}
	for _, i := range pr.Elements {
		if _, ok := outgoing[i.Id]; !ok {
			els = append(els, i)
		}
	}
	return els, nil
}

// GetExecutableStartElements returns the start elements for execution.
func GetExecutableStartElements(ctx context.Context, pr *model.Process) ([]*model.Element, error) {
	els := make([]*model.Element, 0)
	for _, el := range pr.Elements {
		if IsStartElement(el.Type) {
			els = append(els, el)
		}
	}
	return els, nil
}

// IsStartElement returns true if the element type is a start event
func IsStartElement(t string) bool {
	return t == StartEvent || t == ErrorStartEvent
}
