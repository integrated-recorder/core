package bootstrap

import (
	"context"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/buildinfo"
)

var installCommitIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (c Config) installerCommitted() bool {
	if c.InstallCommitID == "" {
		return true
	}
	path := filepath.Join(c.DataDir, "runtime", "state", "install-commit")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != 32 {
		return false
	}
	b, err := os.ReadFile(path)
	return err == nil && string(b) == c.InstallCommitID
}

func (c *Config) dropDevelopmentTrust() {
	stable := make(map[string]ed25519.PublicKey)
	for id, key := range c.TrustedReleaseKeys {
		if !strings.HasPrefix(id, "dev-") {
			stable[id] = key
		}
	}
	c.TrustedReleaseKeys = stable
}

func (c *Config) consumeInstallReceipt() {
	if c.InstallCommitID != "" && c.installerCommitted() {
		c.UpgradeBundledLocal = false
		c.BundleUpgradeFrom = buildinfo.Info{}
		c.InstallCommitID = ""
		c.dropDevelopmentTrust()
	}
}

// Installation verification must see the candidate it launched. Keep serving
// the listener and reconciling recording leases while the installer checks the
// running image, commits Compose and writes this attempt's one-use receipt.
func (c *updateController) startUpdateWorkers(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if !c.config.installerCommitted() {
			c.setAutomaticState("deferred", "")
			c.setPluginAutoUpdateState("deferred", "", nil, nil)
			for !c.config.installerCommitted() {
				if !waitPluginAutoUpdate(ctx, nil, time.Second) {
					return
				}
			}
		}
		adapters := startPeriodicAdapterReconciliation(ctx, c.installation, c, 3*time.Second)
		plugins := startPeriodicPluginAutoUpdateReconciliation(ctx, c.installation, c, c.config.PluginAutoUpdateInterval, jitterPluginAutoUpdateInterval)
		application := c.startApplicationUpdates(ctx)
		<-adapters
		<-plugins
		<-application
	}()
	return done
}
