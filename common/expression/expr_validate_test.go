package expression

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExprValidateGood(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.True(t, eng.Validate(ctx, "= 1 + myVariable", false))
}

func TestExprValidateBad(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.False(t, eng.Validate(ctx, "= 1 +^ myVariable", false))
}

func TestExprValidateBadNoLiteral(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.False(t, eng.Validate(ctx, "1 myVariable", false))
}

func TestExprValidateNoLiteral(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.False(t, eng.Validate(ctx, "myVariable", false))
}

func TestExprValidateLiteral(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.True(t, eng.Validate(ctx, "myVariable", true))
}

func TestExprValidateBad2(t *testing.T) {
	ctx := context.Background()
	eng := &ExprEngine{}
	assert.False(t, eng.Validate(ctx, "=myVariable yourVariable", true))
}
