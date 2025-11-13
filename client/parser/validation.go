package parser

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"

	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/element"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/common/linter"
	"gitlab.com/shar-workflow/shar/model"
	errors2 "gitlab.com/shar-workflow/shar/server/errors"
	"golang.org/x/exp/slices"
)

func validModel(ctx context.Context, workflow *model.Workflow) error {
	eng := &expression.ExprEngine{}
	idCache := make(map[string]struct{})
	// Iterate the processes
	for _, process := range workflow.Process {
		if _, ok := idCache[process.Id]; ok {
			return fmt.Errorf("duplicate process id: %s", process.Id)
		}
		idCache[process.Id] = struct{}{}
		// Check the name
		if err := validName(process.Id); err != nil {
			return fmt.Errorf("invalid process name: %w", err)
		}
		// Iterate through the elements
		for _, ele := range process.Elements {
			if ele.Id == "" {
				return fmt.Errorf("model validation failed: %w", &valError{Err: errors2.ErrMissingID, Context: ele.Name})
			}
			switch ele.Type {
			case element.ServiceTask:
				if err := validServiceTask(ele); err != nil {
					return fmt.Errorf("invalid service task: %w", err)
				}
			case element.Gateway:
				if ele.Gateway.Direction == model.GatewayDirection_convergent && ele.Gateway.ReciprocalId == "" {
					return fmt.Errorf("gateway %s(%s) has no opening gateway: %w", ele.Name, ele.Id, linter.ErrMissingOpeningGateway)
				}
			}
		}
		if err := checkVariables(ctx, eng, process); err != nil {
			return fmt.Errorf("invalid variable definition: %w", err)
		}
	}
	for _, i := range workflow.Messages {
		if err := validName(i.Name); err != nil {
			return fmt.Errorf("invalid message name: %w", err)
		}
	}

	if err := validateExpressions(ctx, workflow); err != nil {
		return fmt.Errorf("validate expressions: %w", err)
	}

	return nil
}

type outbound interface {
	GetTarget() string
}

func findElementsReferencingUndefinedVars(ctx context.Context, eng expression.Engine, eleId string, eles map[string]*model.Element, elesReferencingUndefinedVars map[string]map[string]struct{}, branchContexts map[string]branchContext, branchId string) error {
	ele := eles[eleId]

	if ele.Type == "endEvent" {
		return nil
	}

	bContext := branchContexts[branchId]
	outputVars := bContext.branchOutputVars
	if ele.OutputTransform != nil {
		for outputVar := range ele.OutputTransform {
			outputVars[outputVar] = struct{}{}
		}
		branchContexts[branchId] = bContext
	}
	if ele.Type == element.Gateway && ele.Gateway.Direction == model.GatewayDirection_convergent && ele.Gateway.Type == model.GatewayType_parallel {
		convergentGatewayElementIds := findAllElementsWithinGateways(eles)
		for _, gatewayElementIds := range convergentGatewayElementIds {
			for eId := range gatewayElementIds {
				eleOnGatewayBranch := eles[eId]
				if eleOnGatewayBranch.OutputTransform != nil {
					for varName := range eleOnGatewayBranch.OutputTransform {
						outputVars[varName] = struct{}{}
					}
				}
			}
		}
	}

	var outbounds []outbound
	if len(ele.Errors) > 0 {
		for _, catchError := range ele.Errors {
			for outputVar := range catchError.OutputTransform {
				outputVars[outputVar] = struct{}{}
			}
			outbounds = append(outbounds, catchError)
		}
	}

	if ele.InputTransform != nil {
		for _, inputVarExpr := range ele.InputTransform {
			if err2 := checkUndefinedVarReference(ctx, eng, eleId, inputVarExpr, outputVars, elesReferencingUndefinedVars); err2 != nil {
				return err2
			}
		}
	}

	if ele.Outbound != nil {
		for _, target := range ele.Outbound.Target {
			if target.Conditions != nil {
				for _, conditionExpr := range target.Conditions {
					if err2 := checkUndefinedVarReference(ctx, eng, eleId, conditionExpr, outputVars, elesReferencingUndefinedVars); err2 != nil {
						return err2
					}
				}
			}
			outbounds = append(outbounds, target)
		}
	}

	var isNewBranch bool
	if len(outbounds) > 1 {
		isNewBranch = true
	}

	for idx, outbound := range outbounds {
		var newBranchId string

		bCon := branchContexts[branchId]
		bCon.visited[eleId] = struct{}{}
		if isNewBranch {
			parentOutputVars := make(map[string]struct{})
			parentVisited := make(map[string]struct{})
			maps.Copy(parentOutputVars, bCon.branchOutputVars)
			maps.Copy(parentVisited, bCon.visited)

			newBranchContext := branchContext{
				branchOutputVars: parentOutputVars,
				visited:          parentVisited,
			}

			newBranchId = branchId + "-" + strconv.Itoa(idx)
			branchContexts[newBranchId] = newBranchContext
		} else {
			newBranchId = branchId
		}
		if _, alreadyVisited := bCon.visited[outbound.GetTarget()]; !alreadyVisited {
			e := findElementsReferencingUndefinedVars(ctx, eng, outbound.GetTarget(), eles, elesReferencingUndefinedVars, branchContexts, newBranchId)
			if e != nil {
				return e
			}
		}

	}
	return nil
}

func checkUndefinedVarReference(ctx context.Context, eng expression.Engine, eleId string, expr string, outputVars map[string]struct{}, elesReferencingUndefinedVars map[string]map[string]struct{}) error {
	vars, err := expression.GetVariables(ctx, eng, expr)
	if err != nil {
		return fmt.Errorf("invalid input variable expression: %w", err)
	}
	for _, vr := range vars {
		if _, exists := outputVars[vr.Name]; !exists {
			undefinedVars, exists := elesReferencingUndefinedVars[eleId]
			if !exists {
				undefinedVars = make(map[string]struct{})
			}
			undefinedVars[vr.Name] = struct{}{}
			elesReferencingUndefinedVars[eleId] = undefinedVars
		}
	}
	return nil
}

type branchContext struct {
	branchOutputVars map[string]struct{}
	visited          map[string]struct{}
}

func checkVariables(ctx context.Context, eng expression.Engine, process *model.Process) error {
	elesById := make(map[string]*model.Element)
	common.IndexProcessElements(process.Elements, elesById)
	startElementIds := make([]string, 0)
	startElementIds = findElementIdsWithType(startElementIds, element.StartEvent, process.Elements)

	branchContexts := make(map[string]branchContext)
	elementsReferencingUndefinedVars := make(map[string]map[string]struct{})
	for idx, startElementId := range startElementIds {
		branchId := strconv.Itoa(idx)
		branchOutputVars := make(map[string]struct{})
		alreadyVisited := make(map[string]struct{})
		bContext := branchContext{
			branchOutputVars: branchOutputVars,
			visited:          alreadyVisited,
		}
		branchContexts[branchId] = bContext
		err := findElementsReferencingUndefinedVars(ctx, eng, startElementId, elesById, elementsReferencingUndefinedVars, branchContexts, branchId)
		if err != nil {
			return fmt.Errorf("error when findElementsReferencingUndefinedVars: %w", err)
		}
	}

	if len(elementsReferencingUndefinedVars) > 0 {
		errMessage := buildErrorMessage(elementsReferencingUndefinedVars)
		return fmt.Errorf("elements referencing potentially undefined variables: %s, %w", errMessage, errors2.ErrUndefinedVariable)
	}

	return nil
}

func buildErrorMessage(elementsReferencingUndefinedVars map[string]map[string]struct{}) string {
	errElements := make([]string, len(elementsReferencingUndefinedVars))
	for eleId, varNames := range elementsReferencingUndefinedVars {
		eleVarNames := make([]string, 0, len(varNames))
		for varName := range varNames {
			eleVarNames = append(eleVarNames, varName)
		}
		errElement := eleId + ":[" + strings.Join(eleVarNames, ",") + "]"
		errElements = append(errElements, errElement)
	}
	errMessage := strings.Join(errElements, "; ")
	return errMessage
}

type valError struct {
	Err     error
	Context string
}

func (e valError) Error() string {
	return fmt.Sprintf("%s: %s\n", e.Err.Error(), e.Context)
}

//goland:noinspection GoUnnecessarilyExportedIdentifiers
func (e valError) Unwrap() error {
	return e.Err
}

func validServiceTask(j *model.Element) error {
	if j.Execute == "" {
		return fmt.Errorf("service task validation failed: %w", &valError{Err: errors2.ErrMissingServiceTaskDefinition, Context: j.Id})
	}
	return nil
}

var validKeyRe = regexp.MustCompile(`\A[-/_=\.a-zA-Z0-9]+\z`)

// is a NATS compatible name
func validName(name string) error {
	if len(name) == 0 || name[0] == '.' || name[len(name)-1] == '.' {
		return fmt.Errorf("'%s' contains invalid characters when used with SHAR", name)
	}
	if !validKeyRe.MatchString(name) {
		return fmt.Errorf("'%s' contains invalid characters when used with SHAR", name)
	}
	return nil
}

// Navigable is a helper object for static analysis.
type Navigable struct {
	Incoming map[string][]*model.Element
	Outgoing map[string][]*model.Element
	Start    []*model.Element
}

// NewNavigable creates a Navigable object from a workflow to assist in static analysis.
func NewNavigable(ctx context.Context, eles *model.Workflow) (*Navigable, error) {
	r := &Navigable{
		Incoming: make(map[string][]*model.Element),
		Outgoing: make(map[string][]*model.Element),
		Start:    make([]*model.Element, 0),
	}
	els := make(map[string]*model.Element)
	for _, pr := range eles.Process {
		common.IndexProcessElements(pr.Elements, els)
		procSP, err := element.CalculateStartPoints(pr)
		if err != nil {
			return nil, fmt.Errorf("calculating start points: %w", err)
		}
		r.Start = append(r.Start, procSP...)
	}

	for _, pr := range eles.Process {
		for _, ele := range pr.Elements {
			if ele.Outbound == nil {
				// Ignore end elements as they don't have any outgoing connections'
				continue
			}
			for _, target := range ele.Outbound.Target {
				targetId := els[target.Target].Id
				if _, ok := r.Incoming[targetId]; !ok {
					r.Incoming[targetId] = make([]*model.Element, 0)
				}
				r.Incoming[targetId] = append(r.Incoming[targetId], els[ele.Id])
				if _, ok := r.Outgoing[ele.Id]; !ok {
					r.Outgoing[ele.Id] = make([]*model.Element, 0)
				}
				r.Outgoing[ele.Id] = append(r.Outgoing[ele.Id], els[targetId])
			}
		}
	}
	return r, nil
}

func staticAnalyze(ctx context.Context, eng expression.Engine, wf *model.Workflow) error {

	nav, err := NewNavigable(ctx, wf)
	if err != nil {
		return fmt.Errorf("creating navigable: %w", err)
	}

	// Establish the variables available to each element through all paths
	varMap := make(map[string][][]string)
	for _, st := range nav.Start {
		walkElementVariables(ctx, nav, st, varMap, []string{}, nil)
	}
	startElementIds := make(map[string]struct{})
	for _, st := range nav.Start {
		startElementIds[st.Id] = struct{}{}
	}
	subProcessCalls := make([]*model.Element, 0)
	// Scan each element for undefined variables
	for _, pr := range wf.Process {
		for _, el := range pr.Elements {
			if el.Type == element.CallActivity || el.Type == element.SubProcess {
				subProcessCalls = append(subProcessCalls, el)
			}
			if _, ok := startElementIds[el.Id]; !ok {
				if err := validateInputVariables(ctx, eng, el.InputTransform, varMap[el.Id], el.Id); err != nil {
					return fmt.Errorf("validate input variables: %w", err)
				}
			}
		}
	}

	// Validate on-page subprocess calls
	for _, spc := range subProcessCalls {
		if spc.Type == element.CallActivity || spc.Type == element.SubProcess {
			// Validate the variables if the function is on this page
			if pr, ok := wf.Process[spc.Execute]; ok {
				for _, el := range pr.Elements {
					if _, ok := startElementIds[el.Id]; ok {
						// First test the input variables into the subprocess element.
						if err := validateInputVariables(ctx, eng, spc.InputTransform, varMap[spc.Id], spc.Id); err != nil {
							return fmt.Errorf("validate subprocess \"%s\" input variables: %w", spc.Id, err)
						}
						startVars := make([]string, 0, len(spc.InputTransform))
						for v := range spc.InputTransform {
							startVars = append(startVars, v)
						}
						// Then test the input variables into the start element.
						if err := validateInputVariables(ctx, eng, el.InputTransform, [][]string{startVars}, el.Id); err != nil {
							return fmt.Errorf("validate subprocess \"%s\"start event input variables from \"%s\": %w", spc.Execute, spc.Id, err)
						}
					}
				}
			}
		}
	}

	return nil
}

func walkElementVariables(ctx context.Context, nav *Navigable, el *model.Element, varMap map[string][][]string, pv []string, visited []string) {
	visited = slices.Clone(visited)
	if slices.Contains(visited, el.Id) {
		return
	}
	visited = append(visited, el.Id)
	if _, ok := varMap[el.Id]; !ok {
		varMap[el.Id] = make([][]string, 0)
	}
	prv := make([]string, len(pv))
	copy(prv, pv)
	for v := range el.OutputTransform {
		if !slices.Contains(pv, v) {
			pv = append(pv, v)
		}
	}
	varMap[el.Id] = append(varMap[el.Id], pv)
	for _, o := range nav.Outgoing[el.Id] {
		walkElementVariables(ctx, nav, o, varMap, pv, visited)
	}
}

func validateInputVariables(ctx context.Context, eng expression.Engine, inputs map[string]string, varMap [][]string, elementId string) error {
	for _, inputVar := range inputs {
		v, err := eng.GetVariables(ctx, inputVar)
		if err != nil {
			return fmt.Errorf("get expression variables for \"%s\": %w", inputVar, err)
		}
		expectedVars := varMap
		for _, vm := range expectedVars {
			for _, vr := range v {
				if !slices.Contains(vm, vr.Name) {
					return fmt.Errorf("a path to \"%s\" does not provide variable \"%s\"", elementId, vr.Name)
				}
			}
		}
	}
	return nil
}
