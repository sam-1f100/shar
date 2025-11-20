package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"gitlab.com/shar-workflow/shar/client/task"
	"gitlab.com/shar-workflow/shar/common/watch"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/server/messages"
	"golang.org/x/exp/slices"

	"github.com/golang-jwt/jwt/v5"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/errors"
)

// All HS256
const (
	testUserSimpleWorkflowJWT              = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhdWQiOiJnby13b3JrZmxvdy5jb20iLCJleHAiOjI1NTQ3MzAwNzEsImdyYW50IjoiZGVmYXVsdC5TaW1wbGVQcm9jZXNzOlJYV1MsZGVmYXVsdC5TaW1wbGVXb3JrZmxvd1Rlc3Q6UlhXUyIsImlhdCI6MTY3MTExNzI3MSwiaXNzIjoiU2hhckludGVncmF0aW9uIiwidXNlciI6IlRlc3RVc2VyIn0.8W6ZOICJbeS-Gl5TC2j_MCSrJm-mpHXKknHXfQlbHfk"
	app1PartitionTestUserSimpleWorkflowJWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhdWQiOiJnby13b3JrZmxvdy5jb20iLCJleHAiOjI1NTQ3MzAwNzEsImdyYW50IjoiYXBwMS5TaW1wbGVQcm9jZXNzOlJYV1MsYXBwMS5TaW1wbGVXb3JrZmxvd1Rlc3Q6UlhXUyIsImlhdCI6MTY3MTExNzI3MSwiaXNzIjoiU2hhckludGVncmF0aW9uIiwidXNlciI6IlRlc3RVc2VyIn0.aX9dxkSiG9-F0dx_lq4IVvFbYQJuHOatm2XLUblpAH0"
	testUserReadOnlyJWT                    = "eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJTaGFySW50ZWdyYXRpb24iLCJ1c2VyIjoiVGVzdFVzZXIiLCJncmFudCI6IlNpbXBsZVdvcmtmbG93VGVzdDpSIiwiZXhwIjoyNTU0NzMwMDcxLCJpYXQiOjE2NzExMTcyNzEsImF1ZCI6ImdvLXdvcmtmbG93LmNvbSJ9.marPR5Cl3EZe9jDGCa3Y8r8q8svOHDKeYaer9SkFwLI"
	randomUserJWT                          = "eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJTaGFySW50ZWdyYXRpb24iLCJ1c2VyIjoiVGVzdFVzZXIiLCJncmFudCI6IlNpbXBsZVdvcmtmbG93VGVzdDpSWFdTIiwiZXhwIjoyNTU0NzMwMDcxLCJpYXQiOjE2NzExMTcyNzEsImF1ZCI6Imp3dC5pbyJ9.0tK1B68thRKXiW6tLvWgGQfZDZjjDv2pM81Hru0toNk"
	testJWTKey                             = "SuperSecretKey"
	testIssuer                             = "SharIntegration"
	testAlg                                = "HS256"
	testAud                                = "go-workflow.com"
)

func TestGenerateJWTTokens(t *testing.T) {
	mapClaimsWithGrant := func(grant string) jwt.MapClaims {
		return jwt.MapClaims{
			"aud":   "go-workflow.com",
			"exp":   2554730071,
			"grant": grant,
			"iat":   1671117271,
			"iss":   "SharIntegration",
			"user":  "TestUser",
		}
	}

	defaultPartitionResourceGrants := "default.SimpleProcess:RXWS,default.SimpleWorkflowTest:RXWS"
	tk := jwt.NewWithClaims(jwt.SigningMethodHS256, mapClaimsWithGrant(defaultPartitionResourceGrants))
	signedString, err := tk.SignedString([]byte(testJWTKey))
	require.NoError(t, err)
	slog.Info("testUserSimpleWorkflowJWT: %s", "", signedString)

	app1PartitionResourceGrants := "app1.SimpleProcess:RXWS,app1.SimpleWorkflowTest:RXWS"
	tk = jwt.NewWithClaims(jwt.SigningMethodHS256, mapClaimsWithGrant(app1PartitionResourceGrants))
	signedString, err = tk.SignedString([]byte(testJWTKey))
	require.NoError(t, err)
	slog.Info("app1PartitionTestUserSimpleWorkflowJWT: %s", "", signedString)
}

func TestSimpleAuthZ(t *testing.T) {
	t.Parallel()

	testCases := map[string]struct {
		JWTToken               string
		loadWorkflowAssertion  func(*testing.T, error)
		launchProcessAssertion func(*testing.T, error, chan struct{}, string)
	}{
		"load workflow and launch process with JWT granting those actions": {
			JWTToken: testUserSimpleWorkflowJWT,
			loadWorkflowAssertion: func(t *testing.T, err error) {
				require.NoError(t, err)
			},
			launchProcessAssertion: func(t *testing.T, err error, completionCh chan struct{}, ns string) {
				require.NoError(t, err)
				support.WaitForChan(t, completionCh, support.DefaultWait)
				tst.AssertCleanKV(ns, t, 60*time.Second)
			},
		},
		"load workflow and launch process FAILS for JWT with permissions for a different partitions workflow": {
			JWTToken: app1PartitionTestUserSimpleWorkflowJWT,
			loadWorkflowAssertion: func(t *testing.T, err error) {
				assert.ErrorContains(t, err, "authorize store workflow: authorize")
			},
			launchProcessAssertion: func(t *testing.T, err error, completionCh chan struct{}, ns string) {
				assert.ErrorContains(t, err, "authorize launch process: authorize")
			},
		},
	}
	for caseName, testCase := range testCases {
		t.Run(caseName, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()

			// Create a starting context
			ctx, span := tst.CreateContext(ctx, t)
			defer span.End()
			ctx = header.Set(ctx, "JWT", testCase.JWTToken)
			// Dial shar
			ns := ksuid.New().String()
			cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
			err := cl.Dial(ctx, tst.NatsURL)
			require.NoError(t, err)

			d := &testSimpleAuthHandlerDef{t: t, finished: make(chan struct{})}

			// Register a service task
			_, err = support.RegisterTaskYamlFile(ctx, cl, "../simple/simple_test.yaml", d.integrationSimple)
			require.NoError(t, err)

			// Load BPMN workflow
			b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
			require.NoError(t, err)

			w := tst.RegisterExecutionComplete(ctx, t, d.processEnd, watch.WithNamespace(ns), watch.WithProcessID("SimpleProcess"))
			defer w.Close(t, "")

			// Listen for service tasks
			err = cl.Listen(ctx)
			require.NoError(t, err)

			_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
			testCase.loadWorkflowAssertion(t, err)
			//require.NoError(t, err)

			// Launch the workflow
			_, _, err = cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess"})
			testCase.launchProcessAssertion(t, err, d.finished, ns)

			//require.NoError(t, err)
			//support.WaitForChan(t, d.finished, support.DefaultWait)
			//tst.AssertCleanKV(ns, t, 60*time.Second)
		})
	}

}

func TestNoAuthN(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	ctx = header.Set(ctx, "JWT", randomUserJWT)
	// Dial shar
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10))
	err := cl.Dial(ctx, tst.NatsURL)
	assert.ErrorContains(t, err, "authenticate")

	_, err = support.RegisterTaskYamlFile(ctx, cl, "simple_auth_test_SimpleProcess.yaml", nil)
	require.Error(t, err)
}

func TestSimpleNoAuthZ(t *testing.T) {
	t.Parallel()

	// Create a starting context
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	ctx = header.Set(ctx, "JWT", testUserReadOnlyJWT)
	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))
	// Create a starting context
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// Load BPMN workflow
	b, err := os.ReadFile("../../../testdata/simple-workflow.bpmn")
	require.NoError(t, err)

	_, err = cl.LoadBPMNWorkflowFromBytes(ctx, client.LoadWorkflowParams{Name: "SimpleWorkflowTest", WorkflowBPMN: b})
	assert.ErrorContains(t, err, "authorize")

	tst.AssertCleanKV(ns, t, tst.Cooldown)
}

func testAuthNFn(_ context.Context, request *model.ApiAuthenticationRequest) (*model.ApiAuthenticationResponse, error) {

	fmt.Println("AUTHN:", request.Headers)
	j := request.Headers["JWT"]
	claims := jwt.MapClaims{}
	if token, err := jwt.ParseWithClaims(j, claims, func(token *jwt.Token) (interface{}, error) { return []byte(testJWTKey), nil }); err != nil {
		return nil, fmt.Errorf("invalid token: %w", errors.ErrApiAuthZFail)
	} else {
		aud, err := claims.GetAudience()
		if err != nil {
			return nil, fmt.Errorf("get audience: %w", err)
		}
		issuer, err := claims.GetIssuer()
		if err != nil {
			return nil, fmt.Errorf("get issuer: %w", err)
		}
		at, err := claims.GetIssuedAt()
		if err != nil {
			return nil, fmt.Errorf("get issued at: %w", err)
		}
		exp, err := claims.GetExpirationTime()
		if err != nil {
			return nil, fmt.Errorf("get expiry: %w", err)
		}
		if token.Header["alg"] != testAlg ||
			!slices.Contains(aud, testAud) ||
			issuer != testIssuer ||
			exp.Unix() < time.Now().Unix() ||
			at.Unix() > time.Now().Unix() {
			return nil, fmt.Errorf("invalid token: %w", errors.ErrApiAuthZFail)
		}
	}
	return &model.ApiAuthenticationResponse{Authenticated: true, User: claims["user"].(string)}, nil
}

func testAuthZFn(_ context.Context, request *model.ApiAuthorizationRequest) (*model.ApiAuthorizationResponse, error) {
	fmt.Println("AUTHZ:", request.Function, request.User, request.Headers)
	j := request.Headers["JWT"]
	start := strings.IndexByte(j, '.') + 1
	end := strings.LastIndexByte(j, '.')
	seg := j[start:end]
	var claims map[string]interface{}
	p := jwt.NewParser()
	if js, err := p.DecodeSegment(seg); err == nil {
		err := json.Unmarshal(js, &claims)
		if err != nil {
			return nil, fmt.Errorf("invalid token: %w", errors.ErrApiAuthZFail)
		}
	} else {
		if err != nil {
			return nil, fmt.Errorf("invalid token: %w", errors.ErrApiAuthZFail)
		}
	}
	if claims["grant"] == nil {
		return nil, fmt.Errorf("unauthorised: %w", errors.ErrApiAuthZFail)
	}
	resourcePermittedActions := make(map[string]map[string]struct{})
	for _, i := range strings.Split(claims["grant"].(string), ",") {
		aResourcesPermittedActions := strings.Split(i, ":")
		permittedActionsSet := make(map[string]struct{})
		for _, aResourcePermittedActions := range aResourcesPermittedActions[1] {
			permittedActionsSet[string(aResourcePermittedActions)] = struct{}{}
		}
		aResourceName := aResourcesPermittedActions[0]
		resourcePermittedActions[aResourceName] = permittedActionsSet
	}
	return &model.ApiAuthorizationResponse{Authorized: APIauth(request.Function, resourcePermittedActions[request.WorkflowName])}, nil
}

func APIauth(api string, permissions map[string]struct{}) bool {
	fmt.Println(api)
	switch api {
	case messages.APIStoreWorkflow:
		_, ok := permissions["W"]
		return ok
	case messages.APIRegisterTask:
		// IRL This should be checked versus a permission
		return true
	case messages.APIGetJob:
		return true
	case messages.APILaunchProcess:
		_, ok := permissions["X"]
		return ok
	case messages.APICompleteServiceTask:
		_, ok := permissions["S"]
		return ok
	default:
		return false
	}
}

type testSimpleAuthHandlerDef struct {
	t        *testing.T
	finished chan struct{}
}

func (d *testSimpleAuthHandlerDef) integrationSimple(_ context.Context, _ task.JobClient, vars model.Vars) (model.Vars, error) {
	fmt.Println("Hi")
	carried, err := vars.GetInt64("carried")
	require.NoError(d.t, err)
	assert.Equal(d.t, int64(32768), carried)
	vars.SetBool("Success", true)
	return vars, nil
}

func (d *testSimpleAuthHandlerDef) processEnd(state *model.WorkflowState, vars model.Vars) error {
	close(d.finished)
	return nil
}
