package main

import (
	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/common/validation"
	"gitlab.com/shar-workflow/shar/model"
	"os"
	"testing"
)

func TestTaskSpecValidation(t *testing.T) {
	cases := map[string]struct {
		taskFile string
		assertFn func(t *testing.T, err error)
	}{
		"valid task spec": {
			taskFile: "../../testdata/servicetask/good.yaml",
			assertFn: func(t *testing.T, err error) {
				require.NoError(t, err)
			},
		},
		"task spec with invalid service task set name": {
			taskFile: "../../testdata/servicetask/invalidTaskSetName.yaml",
			assertFn: func(t *testing.T, err error) {
				assert.ErrorContains(t, err, "validate task set name: bad name: names must be compatible with NATS and contain no spaces or periods or *  or >")
			},
		},
	}

	for caseName, tc := range cases {
		t.Run(caseName, func(t *testing.T) {
			specYaml, err := os.ReadFile(tc.taskFile)
			require.NoError(t, err)

			spec := &model.TaskSpec{}

			err = yaml.Unmarshal(specYaml, spec)
			require.NoError(t, err)

			err = validation.ValidateTaskSpec(spec)

			tc.assertFn(t, err)
		})
	}

}
