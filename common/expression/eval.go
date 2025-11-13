package expression

import (
	"context"
	"errors"
	"fmt"

	"gitlab.com/shar-workflow/shar/common/logx"
)

// Variable contains metadata about a variable.
type Variable struct {
	Name string
}

// Engine represents an expression engine implementation.
type Engine interface {
	// Eval evaluates an expression given a set of variables and returns a generic type.
	Eval(ctx context.Context, expr string, vars map[string]interface{}) (interface{}, error)
	// GetVariables returns a list of variables mentioned in an expression
	GetVariables(ctx context.Context, expr string) ([]Variable, error)
	Validate(ctx context.Context, exp string, allowLiterals bool) bool
}

// EngineFromURI returns an expression engine implementation based on the given URI.
func EngineFromURI(ctx context.Context, uri string, defaultEng Engine) (Engine, error) { //nolint:ireturn
	switch uri {
	case "https://expr-lang.org":
		return &ExprEngine{}, nil
	case "":
		if defaultEng == nil {
			return nil, fmt.Errorf("expression from URI: %w", errors.New("no expression language specified and no default available"))
		}
		return defaultEng, nil
	default:
		return nil, fmt.Errorf("expression from URI: %w", errors.New("unsupported expression language"))
	}
}

// Eval evaluates an expression given a set of variables and returns a generic type.
func Eval[T any](ctx context.Context, eng Engine, exp string, vars map[string]interface{}) (retval T, reterr error) { //nolint:ireturn
	defer func() {
		if err := recover(); err != nil {
			retval = *new(T)
			reterr = logx.Err(ctx, "panic: evaluate expression: ", err.(error), "expression: ", exp)
		}
	}()
	res, err := eng.Eval(ctx, exp, vars)
	if err != nil {
		return *new(T), fmt.Errorf("evaluate expression: %w", err)
	}
	return res.(T), nil
}

// EvalAny evaluates an expression given a set of variables and returns a 'boxed' interface type.
func EvalAny(ctx context.Context, eng Engine, exp string, vars map[string]interface{}) (retval interface{}, reterr error) { //nolint:ireturn
	defer func() {
		if err := recover(); err != nil {
			reterr = logx.Err(ctx, "panic: evaluate expression", err.(error), "expression", exp)
		}
	}()

	res, err := eng.Eval(ctx, exp, vars)
	if err != nil {
		return nil, fmt.Errorf("evaluate expression: %w", err)
	}
	return res, nil
}

// GetVariables returns a list of variables mentioned in an expression.
func GetVariables(ctx context.Context, eng Engine, exp string) ([]Variable, error) {
	res, err := eng.GetVariables(ctx, exp)
	if err != nil {
		return nil, fmt.Errorf("get expression variables: %w", err)
	}
	return res, nil
}
