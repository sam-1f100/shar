package parser

import (
	"context"
	"fmt"

	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/model"
)

func validateExpressions(ctx context.Context, workflow *model.Workflow) error {
	if workflow.ExpressionLanguage == "" {
		workflow.ExpressionLanguage = "https://expr-lang.org"
	}
	defaultEng, err := expression.EngineFromURI(ctx, workflow.ExpressionLanguage, nil)
	if err != nil {
		return fmt.Errorf("creating expression engine from URI '%s': %w", workflow.ExpressionLanguage, err)
	}
	for prName, pr := range workflow.Process {
		for _, el := range pr.Elements {
			eng := defaultEng // allow override
			for val1, val2 := range el.InputTransform {
				if !eng.Validate(ctx, val1, true) {
					return fmt.Errorf("invalid expression '%s' for input variable '%s' in process '%s'", val1, val2, prName)
				}
				if !eng.Validate(ctx, val2, true) {
					return fmt.Errorf("invalid expression '%s' for input variable '%s' in process '%s'", val2, val1, prName)
				}
			}
			for val1, val2 := range el.InputTransform {
				if !eng.Validate(ctx, val1, true) {
					return fmt.Errorf("invalid expression '%s' for output variable '%s' in process '%s'", val1, val2, prName)
				}
				if !eng.Validate(ctx, val2, true) {
					return fmt.Errorf("invalid expression '%s' for output variable '%s' in process '%s'", val2, val1, prName)
				}
			}
			if el.Outbound != nil && el.Outbound.Target != nil {
				for _, t := range el.Outbound.Target {
					for _, c := range t.Conditions {
						if !eng.Validate(ctx, c, false) {
							return fmt.Errorf("invalid expression '%s' in condition of element '%s'", c, el.Id)
						}
					}
				}
			}
		}
	}

	return nil
}
