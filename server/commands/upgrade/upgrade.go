package upgrade

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
	"gitlab.com/shar-workflow/shar/common/namespace"
	"gitlab.com/shar-workflow/shar/common/setup"
	"gitlab.com/shar-workflow/shar/common/setup/upgrader"
	sharVersion "gitlab.com/shar-workflow/shar/common/version"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	"gitlab.com/shar-workflow/shar/server/config"
	"gitlab.com/shar-workflow/shar/server/messages"
	"gitlab.com/shar-workflow/shar/server/server"
	"gitlab.com/shar-workflow/shar/server/services/natz"
)

// UpgradeCmd applies any shar upgrades to state in nats
var UpgradeCmd = &cobra.Command{
	Use:   "upgrade",
	Short: "upgrade shar patches to any state in nats",
	Long:  ``,
	RunE:  upgrade,
}

func upgrade(_ *cobra.Command, _ []string) error {
	ctx := context.Background()

	nc, js, err := connectNats()
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}

	if err = ensureNoSharInstances(ctx, js); err != nil {
		return fmt.Errorf("ensure no live shar instances: %w", err)
	}

	workflowStream, err := js.Stream(ctx, constants.WORKFLOW_STREAM)
	if err != nil {
		return fmt.Errorf("get workflow stream: %w", err)
	}

	streamInfo, err := workflowStream.Info(ctx)
	if err != nil {
		return fmt.Errorf("get workflow stream info: %w", err)
	}

	streamConfig := streamInfo.Config
	deployedSharVersion := streamConfig.Metadata[setup.Shar_version_field]

	// if deployedVersion does not exist OR is less than sharVersion.Version
	// should we be updating if there is no version marker on stream info???
	// the existing code will move the stream info to current sharVersion.Version
	// but is this right? we basically then don't know what the current version of the
	// data is and default it to current sharVersion.Version
	slog.Info("attempting to upgrade shar to version " + sharVersion.Version)
	if ok := setup.RequiresUpgrade(deployedSharVersion, sharVersion.Version); ok {
		//TODO this should probably be streamInfo.Config.Metadata["shar_version"]
		//existingVer := upgradeExpr.FindString(streamInfo.Config.Description)
		existingVer := setup.UpgradeExpr.FindString(deployedSharVersion)
		if existingVer == "" {
			existingVer = sharVersion.Version
		}
		//if existing version does not exist, set existingVersion as sharVersion.Version
		//which means only apply fns greater than sharVersion.Version
		//ie future sharVersion defns should be applied
		//but it basically means we are applying patches against a version we are not
		//sure of

		//if existingVer is not set, defaulting to current (sharVersion.Version)
		//should have the effect of not applying any patch
		//but making things workable for future patches...

		//for this to work appropriately, we'd need to know what the
		//current patched version is in the target env (existing version) and define a patch fn
		//greater than this.
		//not necessarily correlated to sharVersion.Version, it just needs to be greater than
		//existingVersion
		if err := upgrader.Patch(ctx, existingVer, nc.Conn, js); err != nil {
			return fmt.Errorf("ensure stream: %w", err)
		}
		if streamConfig.Metadata == nil {
			streamConfig.Metadata = make(map[string]string)
		}
		//stamp stream config meta with sharVersion.Version
		streamConfig.Metadata[setup.Shar_version_field] = sharVersion.Version
		_, err := js.UpdateStream(ctx, streamConfig)
		if err != nil {
			return fmt.Errorf("ensure stream updating stream configuration: %w", err)
		}
	}
	slog.Info("upgraded shar to version " + sharVersion.Version)
	return nil
}

func ensureNoSharInstances(ctx context.Context, js jetstream.JetStream) error {
	if sharLiveInstancesKV, err := js.KeyValue(ctx, namespace.PrefixWith(constants.DEFAULT, messages.KvLiveSharServerInstances)); err != nil {
		return fmt.Errorf("get shar live instances: %w", err)
	} else {
		keyLister, err := sharLiveInstancesKV.ListKeys(ctx)
		if err != nil {
			return fmt.Errorf("get shar live instances list keys: %w", err)
		}

		for liveSharHost := range keyLister.Keys() {
			return fmt.Errorf("there are still live shar instances on host %s. Please kill them before running upgrade", liveSharHost)
		}
		return nil
	}
}

func connectNats() (*natz.NatsConnConfiguration, jetstream.JetStream, error) { //nolint:ireturn
	cfg, err := config.GetEnvironment()
	if err != nil {
		return nil, nil, fmt.Errorf("unable to get config: %w", err)
	}
	nc, err := server.ConnectNats(cfg.JetStreamDomain, cfg.NatsURL, []nats.Option{nats.MaxReconnects(cfg.NatsMaxReconnects)}, false)
	if err != nil {
		return nil, nil, fmt.Errorf("connect nats: %w", err)
	}

	natsService, err := natz.NewNatsService(nc)
	if err != nil {
		return nil, nil, fmt.Errorf("create natsService: %w", err)
	}

	js := natsService.Js
	return nc, js, nil
}
