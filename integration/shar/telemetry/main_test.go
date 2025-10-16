package telemetry

import (
	"fmt"
	"os"
	"testing"
	"time"

	support "gitlab.com/shar-workflow/shar/internal/integration-support"
)

var tst *support.Integration

const TRACE_ENDPOINT_ENV_VAR_NAME = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"

type Empty struct{}

func TestMain(m *testing.M) {
	startTime := time.Now()
	packageNameStruct := Empty{}

	packageName := support.GetPackageName(packageNameStruct)
	fmt.Printf("\033[1;36m%s\033[0m", "> start tests for "+packageName+"\n")

	//this enables traceids and spanids to be propogated by allowing telemetry to initialise
	//a real trace provider rather than a noop provider.
	os.Setenv(TRACE_ENDPOINT_ENV_VAR_NAME, "https://dummy/otlp/trace/endpoint")

	tst = support.NewIntegration(false, packageName, nil)
	tst.Setup()

	code := m.Run()
	defer func() {
		os.Unsetenv(TRACE_ENDPOINT_ENV_VAR_NAME)
		tearDownStartTime := time.Now()
		tst.Teardown()
		tearDownDuration := time.Since(tearDownStartTime)
		packageTestDuration := time.Since(startTime)

		fmt.Printf("\033[1;36m%s\033[0m", ">"+fmt.Sprintf("test duration: %s, teardown duration: %s", packageTestDuration, tearDownDuration)+" end tests for "+packageName+"\n")
		os.Exit(code)
	}()
}
