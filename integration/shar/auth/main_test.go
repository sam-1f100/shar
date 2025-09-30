package auth

import (
	"fmt"
	support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"os"
	"testing"
	"time"
)

var tst *support.Integration

type Empty struct{}

func TestMain(m *testing.M) {
	startTime := time.Now()
	packageNameStruct := Empty{}

	packageName := support.GetPackageName(packageNameStruct)
	fmt.Printf("\033[1;36m%s\033[0m", "> start tests for "+packageName+"\n")

	tst = support.NewIntegrationWithAuth(false, packageName, testAuthZFn, testAuthNFn, nil)
	tst.Setup()

	code := m.Run()
	defer func() {
		tearDownStartTime := time.Now()
		tst.Teardown()
		tearDownDuration := time.Since(tearDownStartTime)
		packageTestDuration := time.Since(startTime)

		fmt.Printf("\033[1;36m%s\033[0m", ">"+fmt.Sprintf("test duration: %s, teardown duration: %s", packageTestDuration, tearDownDuration)+" end tests for "+packageName+"\n")
		os.Exit(code)
	}()
}
