package upgrader

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"strings"

	"github.com/hashicorp/go-version"
	"github.com/nats-io/nats.go/jetstream"
	"gitlab.com/shar-workflow/shar/common"
)

type patch func(ctx context.Context, nc common.NatsConn, js jetstream.JetStream) error

/*
To create a version patch, first add a patch function go file,
in the format vMM_mm_rrrr.go (the function name should match the file name).
and then include the function in the list below.
Always add the latest version at the bottom of the list.
*/
var patchFns = []patch{
	v1_1_1977,
}

var nver int
var versions = make([]*version.Version, 0, len(patchFns))

func init() {
	for _, i := range patchFns {
		f := runtime.FuncForPC(reflect.ValueOf(i).Pointer()).Name()
		v := strings.ReplaceAll(f[strings.LastIndex(f, ".")+1:], "_", ".")
		ver, err := version.NewVersion(v)
		if err != nil {
			panic(fmt.Errorf("broken version descriptor %s: %w", v, err))
		}
		versions = append(versions, ver)
	}
	nver = len(patchFns)
}

// IsCompatible returns true if the server compatible version is compatible with a client expected compatible version.
func IsCompatible(v *version.Version) (bool, *version.Version) {
	minVersion := GetCompatibleVersion()
	if minVersion == nil {
		minVersion = v
	}
	return minVersion.Equal(v), minVersion
}

// GetCompatibleVersion gets the lowest compatible version number for this package
func GetCompatibleVersion() *version.Version {
	var minVersion *version.Version
	lastv := nver - 1
	for i := 0; i < len(versions); i++ {
		test := versions[lastv-i]
		if minVersion == nil || test.GreaterThan(minVersion) {
			minVersion = test
		} else if test.LessThan(minVersion) {
			break
		}
	}
	return minVersion
}

// Patch cycles through all available upgrades and applies them in order.  Only the upgrades greater than the deployed version will be executed.
func Patch(ctx context.Context, fromVersion string, natsConn common.NatsConn, jetStream jetstream.JetStream) error {
	v1, err := version.NewVersion(fromVersion)
	if err != nil {
		return fmt.Errorf("reading target version from '%s': %w", fromVersion, err)
	}
	for _, patchFn := range patchFns {
		fname := runtime.FuncForPC(reflect.ValueOf(patchFn).Pointer()).Name()
		v := strings.ReplaceAll(fname[strings.LastIndex(fname, ".")+1:], "_", ".")
		v2, err := version.NewVersion(v)
		if err != nil {
			return fmt.Errorf("reading patch version from '%s': %w", fromVersion, err)
		}
		if v2.GreaterThan(v1) {
			slog.Info("Patching SHAR data to v" + v2.String())
			if err := patchFn(ctx, natsConn, jetStream); err != nil {
				return fmt.Errorf("patching %s: %w", v2.String(), err)
			}
		}
	}
	return nil
}
