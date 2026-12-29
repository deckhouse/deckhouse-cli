/*
Copyright 2025 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package pull

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/summaryui"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/pull"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/workspace"
	"github.com/deckhouse/deckhouse-cli/internal/version"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

var ErrPullFailed = errors.New("pull failed, see the log for details")

const pullLong = `Download Deckhouse Kubernetes Platform distribution to the local filesystem.
		
This command downloads the Deckhouse Kubernetes Platform distribution bundle 
containing specific platform releases and it's modules, 
to be pushed into the air-gapped container registry at a later time.

Use --pack-only <source> to validate and archive an existing local bundle without downloading images.
For example, d8 mirror pull --pack-only ./bundle ./archives

For more information on how to use it, consult the docs at 
https://deckhouse.io/products/kubernetes-platform/documentation/latest/installing/#manual-loading-of-dkp-images-and-vulnerability-db-into-a-private-registry

Additional configuration options for the d8 mirror family of commands are available as environment variables:

 * $SSL_CERT_FILE           — Path to the SSL certificate. If the variable is set, system certificates are not used;
 * $SSL_CERT_DIR            — List of directories to search for SSL certificate files, separated by a colon.
                              If set, system certificates are not used. More info at https://docs.openssl.org/1.0.2/man1/c_rehash/;
 * $HTTP_PROXY/$HTTPS_PROXY — URL of the proxy server for HTTP(S) requests to hosts that are not listed in the $NO_PROXY;
 * $NO_PROXY                — Comma-separated list of hosts to exclude from proxying.
                              Supported value formats include IP's', CIDR notations (1.2.3.4/8), domains, and asterisk sign (*).
                              The IP addresses and domain names can also include a literal port number (1.2.3.4:80).
                              The domain name matches that name and all the subdomains.
                              The domain name with a leading . matches subdomains only.
                              For example, foo.com matches foo.com and bar.foo.com; .y.com matches x.y.com but does not match y.com.
                              A single asterisk * indicates that no proxying should be done;

LICENSE NOTE:
The d8 mirror functionality is exclusively available to users holding a 
valid license for any commercial version of the Deckhouse Kubernetes Platform.

© Flant JSC 2025`

func NewCommand() *cobra.Command { return newOptions().command() }

// NewCommandWithRegistry builds an independent command with a caller-provided registry client factory.
func NewCommandWithRegistry(factory pkgclient.Factory) *cobra.Command {
	o := newOptions()
	o.factory = factory
	o.useStub = false

	return o.command()
}

func (o *options) command() *cobra.Command {
	pullCmd := &cobra.Command{
		Use:           "pull <images-bundle-path>",
		Short:         "Copy Deckhouse Kubernetes Platform distribution to the local filesystem",
		Long:          pullLong,
		ValidArgs:     []string{"images-bundle-path"},
		SilenceErrors: true,
		SilenceUsage:  true,
		PreRunE:       o.parseAndValidateParameters,
		RunE:          o.pull,
	}

	o.addFlags(pullCmd.Flags())
	pullCmd.MarkFlagsMutuallyExclusive("include-module", "exclude-module")
	pullCmd.MarkFlagsMutuallyExclusive("include-package", "exclude-package")
	pullCmd.MarkFlagsMutuallyExclusive("include-platform", "deckhouse-tag")
	pullCmd.MarkFlagsMutuallyExclusive("include-platform", "since-version")
	pullCmd.MarkFlagsMutuallyExclusive("proxy-registry", "deckhouse-tag")
	pullCmd.MarkFlagsMutuallyExclusive("proxy-registry", "since-version")
	o.parseEnvironmentVariables()

	return pullCmd
}

func (o *options) pull(cmd *cobra.Command, _ []string) error {
	// Set up graceful cancellation on Ctrl+C
	parentCtx := cmd.Context()
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	ctx, cancel := signal.NotifyContext(parentCtx, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	puller := o.newPuller()

	puller.logger.Infof("d8 version: %s", version.Version)

	if err := puller.Execute(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			puller.logger.WarnLn("Operation cancelled by user")
			return nil
		}

		if diag := errdetect.Diagnose(err); diag != nil {
			return diag
		}

		return fmt.Errorf("pull failed: %w", err)
	}

	return nil
}

func setupLogger() *log.SLogger {
	logLevel := slog.LevelInfo
	if log.DebugLogLevel() >= 3 {
		logLevel = slog.LevelDebug
	}

	return log.NewSLogger(logLevel)
}

func (o *options) getSourceRegistryAuthProvider() authn.Authenticator {
	if o.SourceRegistryLogin != "" {
		return authn.FromConfig(authn.AuthConfig{
			Username: o.SourceRegistryLogin,
			Password: o.SourceRegistryPassword,
		})
	}

	if o.DeckhouseLicenseToken != "" {
		return authn.FromConfig(authn.AuthConfig{
			Username: "license-token",
			Password: o.DeckhouseLicenseToken,
		})
	}

	return authn.Anonymous
}

// Puller encapsulates the logic for pulling Deckhouse components
type Puller struct {
	opts       *options
	logger     *log.SLogger
	workingDir string
}

func (o *options) newPuller() *Puller {
	return &Puller{opts: o, logger: setupLogger()}
}

func (p *Puller) packOnly(ctx context.Context) error {
	output := p.opts.ImagesBundlePath

	chunkSize := p.opts.ImagesBundleChunkSizeGB * 1_000_000_000
	if err := bundle.PackDirectory(ctx, p.logger, p.opts.PackOnlySource, output, chunkSize); err != nil {
		return fmt.Errorf("pack bundle: %w", err)
	}

	if p.opts.DoGOSTDigest {
		if err := archive.ComputeGOSTDigests(output); err != nil {
			return fmt.Errorf("compute GOST digests: %w", err)
		}
	}

	return nil
}

func (p *Puller) Execute(ctx context.Context) error {
	if p.opts.PackOnlySource != "" {
		return p.packOnly(ctx)
	}

	configureSummaryColor()

	// Where modules are read from; honors --modules-path-suffix. Shared by the
	// start-of-log warning and the summary, so both report the same path.
	modulesPath := bundle.BuildModulesPathReport(p.opts.SourceRegistryRepo, p.opts.ModulesPathSuffix)

	p.warnNonDefaultModulesPath(modulesPath)

	w, err := workspace.OpenPull(p.opts.TempDir, p.opts.ImagesBundlePath, p.opts.SourceRegistryRepo, p.opts.DryRun, p.opts.NoPullResume)
	if err != nil {
		return fmt.Errorf("open pull workspace: %w", err)
	}

	p.workingDir = w.Path()
	finished := false

	defer func() {
		if !finished {
			if cleanupErr := w.Finish(false); cleanupErr != nil {
				p.logger.Warnf("Release pull directory: %v", cleanupErr)
			}
		}
	}()

	success, err := p.executeWithWorkDir(ctx, modulesPath)
	finished = true

	return errors.Join(err, w.Finish(success && ctx.Err() == nil))
}

func (p *Puller) executeWithWorkDir(ctx context.Context, modulesPath bundle.ModulesPathReport) (bool, error) {
	svc, err := p.buildPullService()
	if err != nil {
		return false, err
	}

	summary, err := svc.Run(ctx, p.opts.DoGOSTDigest)
	_, edition := registryservice.GetEditionFromRegistryPath(p.opts.SourceRegistryRepo)
	summary.Edition = string(edition)
	summary.ModulesPath = modulesPath
	p.renderSummary(summary)

	if summary.Cancelled && !summary.DryRun {
		p.logger.WarnLn("Operation cancelled by user")
	}

	if err != nil {
		return false, fmt.Errorf("complete pull: %w", err)
	}

	return !summary.DryRun && !summary.Cancelled, nil
}

// warnNonDefaultModulesPath opens the log with the moved-modules-path warning,
// so a non-standard layout is visible before anything is downloaded. The
// summary repeats it, in its multi-line form, at the end of the run.
//
// Silent when the pull carries no modules: the path is then irrelevant.
func (p *Puller) warnNonDefaultModulesPath(m bundle.ModulesPathReport) {
	if !p.opts.modulesWillBePulled() {
		return
	}

	if warning := summaryui.ModulesPathWarning(m); warning != "" {
		p.logger.WarnLn(warning)
	}
}

// modulesWillBePulled reports whether the pull includes modules: --no-modules
// drops them, but --only-extra-images keeps their extra images in play.
func (o *options) modulesWillBePulled() bool {
	return !o.NoModules || o.OnlyExtraImages
}

// renderSummary prints the end-of-pull summary block. Service.Pull always
// returns a non-nil summary, so no nil-guard is needed here.
func (p *Puller) renderSummary(summary *pull.Summary) {
	p.logger.InfoLn(renderPullSummary(summary, p.opts.VerboseSummary))
}
