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

package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path"
	"syscall"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/spf13/cobra"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/push/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/summaryui"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/push"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/workspace"
	"github.com/deckhouse/deckhouse-cli/internal/version"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
)

type options struct {
	// TempDir is the parent of the work dir, never cleaned itself: it may be
	// any user directory, including "/".
	TempDir string
	// removeEmptyTempDir is set when TempDir is the default one push picked,
	// which may then be removed once it is empty.
	removeEmptyTempDir bool

	RegistryHost      string
	RegistryPath      string
	RegistryUsername  string
	RegistryPassword  string
	ModulesPathSuffix string

	Insecure         bool
	TLSSkipVerify    bool
	ImagesBundlePath string
	Files            []string

	// Packages holds the resolved list of tar/chunked package archive paths to push,
	// assembled from the bundle directory argument and/or the --file flag.
	Packages []string

	MirrorTimeout time.Duration
	factory       pkgclient.Factory
}

func newOptions() *options { return &options{MirrorTimeout: -1, factory: pkgclient.Connect} }

const pushLong = `Upload Deckhouse Kubernetes Platform distribution bundle to the third-party registry.

This command pushes the Deckhouse Kubernetes Platform distribution into the specified container registry.

When the registry path ends with an edition (ce, be, se, se-plus, ee, fe, cse), e.g. registry.example.com/deckhouse/ee, the edition-independent installer and d8 CLI (with its plugins) are pushed one level up, outside the edition: registry.example.com/deckhouse/installer and registry.example.com/deckhouse/deckhouse-cli. That is where the Deckhouse registry keeps them, once for all editions. Everything else is pushed under the given path.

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

func NewCommand() *cobra.Command { return NewCommandWithRegistry(pkgclient.Connect) }

// NewCommandWithRegistry builds an independent command with a caller-provided registry client factory.
func NewCommandWithRegistry(factory pkgclient.Factory) *cobra.Command {
	o := newOptions()
	o.factory = factory
	pushCmd := &cobra.Command{
		Use:           "push [images-bundle-path] <registry>",
		Short:         "Copy Deckhouse Kubernetes Platform distribution to the third-party registry",
		Long:          pushLong,
		Args:          cobra.RangeArgs(1, 2),
		ValidArgs:     []string{"images-bundle-path", "registry"},
		SilenceErrors: true,
		SilenceUsage:  true,
		PreRunE:       o.parseAndValidateParameters,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return o.newPusher().Execute(cmd.Context())
		},
	}

	o.addFlags(pushCmd.Flags())
	o.parseEnvironmentVariables()

	return pushCmd
}

func setupLogger() *log.SLogger {
	logLevel := slog.LevelInfo
	if log.DebugLogLevel() >= 3 {
		logLevel = slog.LevelDebug
	}

	return log.NewSLogger(logLevel)
}

type Pusher struct {
	opts   *options
	logger *log.SLogger
}

func (o *options) newPusher() *Pusher {
	return &Pusher{opts: o, logger: setupLogger()}
}

// Execute runs the full push process
func (p *Pusher) Execute(parent context.Context) error {
	summaryui.ConfigureColor()

	p.logger.Infof("d8 version: %s", version.Version)

	p.warnNonDefaultModulesPath()

	// Set up graceful cancellation on Ctrl+C before the work dir is created, so
	// a signal stops the operation before its work dir is cleaned up.
	ctx, cancel := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// The work dir is claimed before the registry is contacted, so a leftover
	// one stops push without any network call or write to the registry.
	workDir, cleanupWorkDir, err := workspace.OpenPush(p.opts.TempDir, p.opts.removeEmptyTempDir)
	if err != nil {
		return fmt.Errorf("open push workspace: %w", err)
	}

	cleanupPending := true

	defer func() {
		if cleanupPending {
			_ = cleanupWorkDir() // Also clean up if the push panics.
		}
	}()

	operationErr := p.executeWithWorkDir(ctx, workDir)
	cleanupPending = false

	if operationErr != nil {
		if diag := errdetect.Diagnose(operationErr); diag != nil {
			operationErr = diag
		}
	}

	return errors.Join(operationErr, cleanupWorkDir())
}

// warnNonDefaultModulesPath opens the log with the moved-modules-path warning,
// so a non-standard layout is visible before anything is uploaded. The summary
// repeats it, in its multi-line form, at the end of the run.
//
// Which components the bundle carries is unknown this early, so the warning
// covers every non-default path.
func (p *Pusher) warnNonDefaultModulesPath() {
	target := path.Join(p.opts.RegistryHost, p.opts.RegistryPath)

	report := bundle.BuildModulesPathReport(target, p.opts.ModulesPathSuffix)

	if warning := summaryui.ModulesPathWarning(report); warning != "" {
		p.logger.WarnLn(warning)
	}
}

func (p *Pusher) executeWithWorkDir(ctx context.Context, workDir string) error {
	var auth authn.Authenticator
	if p.opts.RegistryUsername != "" {
		auth = authn.FromConfig(authn.AuthConfig{Username: p.opts.RegistryUsername, Password: p.opts.RegistryPassword})
	}

	logger := dkplog.NewNop()

	if log.DebugLogLevel() >= 3 {
		logger = dkplog.NewLogger(dkplog.WithLevel(slog.LevelDebug))
	}

	client := p.opts.factory(p.opts.RegistryHost, pkgclient.Config{
		Insecure: p.opts.Insecure, SkipTLSVerify: p.opts.TLSSkipVerify,
		Timeout: p.opts.MirrorTimeout, Auth: auth, Logger: logger,
	})

	// A target that ends with an edition (.../deckhouse/ee) is an edition
	// repo: the client is scoped to the root above it, and the push service
	// pushes edition-scoped layouts back under the edition.
	rootPath, edition := push.SplitTargetEdition(p.opts.RegistryPath)

	// Scope to the registry path
	if rootPath != "" {
		client = client.WithSegment(pkgclient.PathToSegments(rootPath)...)
	}

	svc := push.NewService(
		client,
		&push.Options{
			Packages:          p.opts.Packages,
			WorkingDir:        workDir,
			ModulesPathSuffix: p.opts.ModulesPathSuffix,
			Edition:           edition,
		},
		logger.Named("push"),
		p.logger,
	)

	summary, pushErr := svc.Run(ctx, p.opts.MirrorTimeout, os.Getenv("MIRROR_BYPASS_ACCESS_CHECKS") == "1")
	if summary == nil {
		if errors.Is(pushErr, context.Canceled) {
			p.logger.WarnLn("Operation cancelled by user")
			return nil
		}

		return fmt.Errorf("push preflight: %w", pushErr)
	}

	p.logger.InfoLn(renderPushSummary(summary))

	if summary.Cancelled {
		p.logger.WarnLn("Operation cancelled by user")
	}

	if pushErr != nil {
		return fmt.Errorf("complete push: %w", pushErr)
	}

	return nil
}
