package client

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strings"

	"github.com/goccy/go-yaml"
	"gitlab.com/shar-workflow/shar/client/parser"
	"gitlab.com/shar-workflow/shar/common/expression"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/model"
)

type yamlKind struct {
	Kind    string `yaml:"kind"`
	Version string `yaml:"version"`
}
type manifestFile struct {
	Kind            string            `yaml:"kind"`
	Version         string            `yaml:"version"`
	ManifestPackage []manifestPackage `yaml:"packages"`
}

type manifestPackage struct {
	File []file `yaml:"files"`
}

type file struct {
	Filename string            `yaml:"file"`
	Name     string            `yaml:"name"`
	Headers  map[string]string `yaml:"headers"`
}

type manifest struct {
	bpmn        []*model.Workflow
	serviceTask []*model.TaskSpec
	userTask    []*model.TaskSpec
}

// LoadBundleBytes loads a BPMN and tasks as a bundle from a tar.gz archive using a manifest.
func (c *Client) LoadBundleBytes(ctx context.Context, b io.Reader) error {
	manifest, err := c.extractBundle(ctx, b)
	if err != nil {
		return fmt.Errorf("load bundle: %w", err)
	}
	for _, t := range manifest.serviceTask {
		taskId, err := c.registerServiceTask(ctx, t)
		if err != nil {
			return fmt.Errorf("register service task: %w", err)
		}
		fmt.Println(taskId)
	}
	for _, t := range manifest.userTask {
		taskId, err := c.registerServiceTask(ctx, t)
		if err != nil {
			return fmt.Errorf("register service task: %w", err)
		}
		fmt.Println(taskId)
	}
	for _, wf := range manifest.bpmn {
		_, err := c.loadWorkflow(ctx, constants.DEFAULT, wf)
		if err != nil {
			return fmt.Errorf("load workflow: %w", err)
		}
	}
	return nil
}

func (c *Client) extractBundle(ctx context.Context, tarGz io.Reader) (*manifest, error) {

	uncompressedStream, err := gzip.NewReader(tarGz)
	if err != nil {
		log.Fatal("ExtractTarGz: NewReader failed")
	}

	tarReader := tar.NewReader(uncompressedStream)
	// Get manifest
	files := make(map[string][]byte)
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("extract tar.gz: Next(): %w", err)
		}
		if header.Typeflag == tar.TypeReg {
			store := make([]byte, 0, header.Size)
			if header.Size > 1024*1024 {
				return nil, fmt.Errorf("extract tar.gz: file %s is larger than 1MB", header.Name)
			}
			buf := bytes.NewBuffer(store)
			_, err := io.CopyN(buf, tarReader, 1024*1024)
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("extract tar.gz: Copy: %w", err)
			}
			files[header.Name] = buf.Bytes()
		}
	}
	mf := &manifestFile{}
	var manifestPath string
	var found bool
	for name, b := range files {
		if name == "manifest.yaml" || strings.HasSuffix(name, "/manifest.yaml") {
			if l := strings.LastIndex(name, "/"); l != -1 {
				manifestPath = name[:strings.LastIndex(name, "/")+1]
			}
			if err := yaml.Unmarshal(b, mf); err != nil {
				return nil, fmt.Errorf("read manifest: %w", err)
			}
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("manifest not found")
	}

	manifest := &manifest{}

	for _, pkg := range mf.ManifestPackage {
		for _, file := range pkg.File {
			ext := filepath.Ext(file.Filename)
			if ext == "" {
				continue
			}
			fName := manifestPath + file.Filename
			if _, ok := files[fName]; !ok {
				return nil, fmt.Errorf("file %s not found in package", fName)
			}
			b := files[fName]
			switch ext {
			case ".bpmn":
				rdr := bytes.NewBuffer(b)
				p, err := parser.Parse(ctx, &expression.ExprEngine{}, file.Name, rdr)
				if err != nil {
					return nil, fmt.Errorf("parse bpmn: %w", err)
				}
				hdr, err := headerToBytes(file.Headers)
				if err != nil {
					return nil, fmt.Errorf("encode headers as bytes: %w", err)
				}
				p.AutoLaunchHeaders = hdr
				manifest.bpmn = append(manifest.bpmn, p)
			case ".yaml":
				kind := yamlKind{}
				if err := yaml.Unmarshal(b, &kind); err != nil {
					return nil, fmt.Errorf("read manifest: %w", err)
				}
				switch kind.Kind {
				case "ServiceTask":
					st := &model.TaskSpec{}
					if err := yaml.Unmarshal(b, st); err != nil {
						return nil, fmt.Errorf("read service task: %w", err)
					}
					manifest.serviceTask = append(manifest.serviceTask, st)
				case "UserTask":
					ut := &model.TaskSpec{}
					if err := yaml.Unmarshal(b, ut); err != nil {
						return nil, fmt.Errorf("read user task: %w", err)
					}
					manifest.userTask = append(manifest.userTask, ut)
				default:
					return nil, fmt.Errorf("read manifest: unknown kind %s", kind.Kind)
				}
			}
		}
	}
	return manifest, nil
}
