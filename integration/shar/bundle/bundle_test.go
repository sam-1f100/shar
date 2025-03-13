package bundle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"github.com/stretchr/testify/assert"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/tools/tracer"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/ksuid"

	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/client"
)

func TestBundle(t *testing.T) {
	// Create a starting context
	ctx := context.Background()

	// Dial shar
	ns := ksuid.New().String()
	cl := client.New(client.WithEphemeralStorage(), client.WithConcurrency(10), client.WithNamespace(ns))

	tr := tracer.Trace(tst.NatsURL)
	defer tr.Close()
	err := cl.Dial(ctx, tst.NatsURL)
	require.NoError(t, err)

	// tar.gz bundle
	func() {
		w, err := os.OpenFile("bundle.tar.gz", os.O_RDWR|os.O_CREATE, 0755)
		require.NoError(t, err)
		err = createArchive([]string{
			"./testdata/manifest.yaml",
			"./testdata/bpmn/myfile.bpmn",
			"./testdata/tasks/servicetask1.yaml",
			"./testdata/tasks/usertask1.yaml",
		}, w)
		require.NoError(t, err)
		defer require.NoError(t, w.Close()) // Ignore error here as we have probably closed it
	}()

	// Load Bundle
	b, err := os.ReadFile("bundle.tar.gz")
	require.NoError(t, err)

	err = cl.LoadBundleBytes(ctx, bytes.NewBuffer(b))
	require.NoError(t, err)

	vars := model.NewVars()
	vars.SetInt64("carried", 32768)
	vars.SetString("errorCode", "")
	// Launch the workflow
	executionId, _, err := cl.LaunchProcess(ctx, client.LaunchParams{ProcessID: "SimpleProcess", Vars: vars})
	require.NoError(t, err)

	for {
		//var executing bool
		ep, err := cl.ListExecutionProcesses(ctx, executionId)
		if err != nil && strings.Contains(err.Error(), "execution not found") {
			break
		}
		require.NoError(t, err)
		if len(ep.ProcessInstanceId) == 0 {
			break
		}
		for _, pid := range ep.ProcessInstanceId {
			pi, err := cl.GetProcessInstanceStatus(ctx, pid)
			require.NoError(t, err)
			fmt.Printf("ProcessInstanceStatus: %+v\n", pi)

			for _, st := range pi {
				assert.NotEqual(t, st.WorkflowState.State, model.CancellationState_errored)
			}
		}

		time.Sleep(1 * time.Second)
	}

	tst.AssertExpectedKVKey(ns, messages.KvTracking, executionId, 20*time.Second, t)
}

func createArchive(files []string, buf io.Writer) error {
	// Create new Writers for gzip and tar
	// These writers are chained. Writing to the tar writer will
	// write to the gzip writer which in turn will write to
	// the "buf" writer
	gw := gzip.NewWriter(buf)
	defer gw.Close()
	tw := tar.NewWriter(gw)
	defer tw.Close()

	// Iterate over files and add them to the tar archive
	for _, file := range files {
		err := addToArchive(tw, file)
		if err != nil {
			return err
		}
	}

	return nil
}

func addToArchive(tw *tar.Writer, filename string) error {
	// Open the file which will be written into the archive
	file, err := os.Open(filename)
	if err != nil {
		return fmt.Errorf("open archive %s: %w", filename, err)
	}
	defer file.Close()

	// Get FileInfo about our file providing file size, mode, etc.
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("get FileInfo: %w", err)
	}

	// Create a tar Header from the FileInfo data
	header, err := tar.FileInfoHeader(info, info.Name())
	if err != nil {
		return fmt.Errorf("create a tar Header from the FileInfo data: %w", err)
	}

	// Use full path as name (FileInfoHeader only takes the basename)
	// If we don't do this the directory strucuture would
	// not be preserved
	// https://golang.org/src/archive/tar/common.go?#L626
	header.Name = filename

	// Write file header to the tar archive
	err = tw.WriteHeader(header)
	if err != nil {
		return fmt.Errorf("write file header to the tar archive: %w", err)
	}

	// Copy file content to tar archive
	_, err = io.Copy(tw, file)
	if err != nil {
		return fmt.Errorf("copy file content to tar archive: %w", err)
	}

	return nil
}
