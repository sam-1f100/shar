package model

import (
	"context"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/model"
	"testing"
)

func TestGetNestedFieldsInServerVars(t *testing.T) {
	clientVars := model.NewVars()
	err := clientVars.SetJsonObj("jsonObj",
		`{
				"user": {
					"profile": {
						"name": "John", 
						"maxJsonIntVal": 9007199300000004,
						"settings": {
							"theme": "dark"
						},
						"aBoolField": true
					}
				}
			}`,
	)
	require.NoError(t, err)

	ctx := context.Background()
	encodedBytes, err := clientVars.Encode(ctx)
	require.NoError(t, err)

	serverVars := NewServerVars()
	err = serverVars.Decode(ctx, encodedBytes)
	require.NoError(t, err)

	nestedFloat64, err := serverVars.GetNestedFloat64("jsonObj.user.profile.maxJsonIntVal")
	require.NoError(t, err)
	assert.Equal(t, float64(9007199300000004), nestedFloat64)

	nestedString, err := serverVars.GetNestedString("jsonObj.user.profile.settings.theme")
	require.NoError(t, err)
	assert.Equal(t, "dark", nestedString)

	nestedBool, err := serverVars.GetNestedBool("jsonObj.user.profile.aBoolField")
	require.NoError(t, err)
	assert.Equal(t, true, nestedBool)
}
