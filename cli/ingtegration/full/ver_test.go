package full

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCliVer(t *testing.T) {
	_, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	r1 := cmd[map[string]any](t, "shar --version")
	assert.Len(t, r1, 2)
	assert.NotEmpty(t, r1["client"].(map[string]any)["version"].(string))
	assert.NotEmpty(t, r1["client"].(map[string]any)["tested-against-nats-server"].(string))
	assert.NotEmpty(t, r1["server"].(map[string]any)["tested-against-nats-server"].(string))
	r2 := cmd[map[string]any](t, "shar --version --server 127.0.0.3:1000")
	assert.Len(t, r2, 2)
	assert.NotEmpty(t, r2["server"].(map[string]any)["error"].(string))
}
