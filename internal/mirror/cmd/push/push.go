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
	regclient "github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal/mirror"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/push/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/operations/params"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/summaryui"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/validation"
	"github.com/deckhouse/deckhouse-cli/internal/version"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
)

// CLI Parameters.
//
// Shared state passed between the command's hooks, relying on cobra's
// PreRun -> Run -> PostRun ordering:
//   - PreRunE (parseAndValidateParameters) writes RegistryHost and RegistryPath
//     from the registry argument, plus Packages, ImagesBundlePath, and TempDir
//     with removeEmptyTempDir when --tmp-dir is not set, via resolvePackages.
//   - RunE (NewPusher().Execute()) reads them to build the push params and the
//     push service options. It creates the work dir inside TempDir before the
//     registry pre-check and removes it before returning (see createWorkDir).
//
// The remaining vars are bound to flags by addFlags before Run.
var (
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

	MirrorTimeout time.Duration = -1
)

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

func NewCommand() *cobra.Command {
	pushCmd := &cobra.Command{
		Use:           "push [images-bundle-path] <registry>",
		Short:         "Copy Deckhouse Kubernetes Platform distribution to the third-party registry",
		Long:          pushLong,
		Args:          cobra.RangeArgs(1, 2),
		ValidArgs:     []string{"images-bundle-path", "registry"},
		SilenceErrors: true,
		SilenceUsage:  true,
		// PreRunE fills the package-level CLI Parameters that RunE and PostRunE
		// consume; see the "CLI Parameters" var block for the write/read contract.
		PreRunE: parseAndValidateParameters,
		RunE: func(_ *cobra.Command, _ []string) error {
			return NewPusher().Execute()
		},
	}

	addFlags(pushCmd.Flags())
	ParseEnvironmentVariables()

	return pushCmd
}

func setupLogger() *log.SLogger {
	logLevel := slog.LevelInfo
	if log.DebugLogLevel() >= 3 {
		logLevel = slog.LevelDebug
	}

	return log.NewSLogger(logLevel)
}

func buildPushParams(logger params.Logger) *params.PushParams {
	pushParams := &params.PushParams{
		BaseParams: params.BaseParams{
			Logger:              logger,
			Insecure:            Insecure,
			SkipTLSVerification: TLSSkipVerify,
			RegistryHost:        RegistryHost,
			RegistryPath:        RegistryPath,
			ModulesPathSuffix:   ModulesPathSuffix,
			BundleDir:           ImagesBundlePath,
		},

		Parallelism: params.ParallelismConfig{
			Blobs:  4,
			Images: 1,
		},
	}

	return pushParams
}

func validateRegistryAccess(ctx context.Context, pushParams *params.PushParams) error {
	opts := []validation.Option{
		validation.UseAuthProvider(pushParams.RegistryAuth),
		validation.WithInsecure(pushParams.Insecure),
		validation.WithTLSVerificationSkip(pushParams.SkipTLSVerification),
	}

	accessValidator := validation.NewRemoteRegistryAccessValidator()

	err := accessValidator.ValidateWriteAccessForRepo(ctx, path.Join(pushParams.RegistryHost, pushParams.RegistryPath), opts...)
	if err != nil {
		return fmt.Errorf("validate write access to registry %s: %w", path.Join(pushParams.RegistryHost, pushParams.RegistryPath), err)
	}

	return nil
}

// Pusher handles the push operation for Deckhouse distribution
type Pusher struct {
	logger     params.Logger
	pushParams *params.PushParams
}

// NewPusher creates a new Pusher instance
func NewPusher() *Pusher {
	logger := setupLogger()
	pushParams := buildPushParams(logger)

	return &Pusher{
		logger:     logger,
		pushParams: pushParams,
	}
}

// Execute runs the full push process
func (p *Pusher) Execute() error {
	summaryui.ConfigureColor()

	p.logger.Infof("d8 version: %s", version.Version)

	p.warnNonDefaultModulesPath()

	if RegistryUsername != "" {
		p.pushParams.RegistryAuth = authn.FromConfig(authn.AuthConfig{Username: RegistryUsername, Password: RegistryPassword})
	}

	// Set up graceful cancellation on Ctrl+C before the work dir is created, so
	// a signal stops the operation before its work dir is cleaned up.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// The work dir is claimed before the registry is contacted, so a leftover
	// one stops push without any network call or write to the registry.
	workDir, cleanupWorkDir, err := createWorkDir(TempDir, removeEmptyTempDir)
	if err != nil {
		return err
	}

	cleanupPending := true

	defer func() {
		if cleanupPending {
			_ = cleanupWorkDir() // Also clean up if the push panics.
		}
	}()

	p.pushParams.WorkingDir = workDir
	operationErr := p.executeWithWorkDir(ctx)
	cleanupPending = false

	return errors.Join(operationErr, cleanupWorkDir())
}

func (p *Pusher) executeWithWorkDir(ctx context.Context) error {
	if err := p.validateRegistryAccess(ctx); err != nil {
		// Nothing is pushed yet, so a cancelled pre-check is a clean exit,
		// like a cancelled push.
		if errors.Is(err, context.Canceled) {
			p.logger.WarnLn("Operation cancelled by user")
			return nil
		}

		if diag := errdetect.Diagnose(err); diag != nil {
			return diag
		}

		return err
	}

	if err := p.executeNewPush(ctx); err != nil {
		if diag := errdetect.Diagnose(err); diag != nil {
			return diag
		}

		return err
	}

	return nil
}

// warnNonDefaultModulesPath opens the log with the moved-modules-path warning,
// so a non-standard layout is visible before anything is uploaded. The summary
// repeats it, in its multi-line form, at the end of the run.
//
// Which components the bundle carries is unknown this early, so the warning
// covers every non-default path.
func (p *Pusher) warnNonDefaultModulesPath() {
	target := path.Join(p.pushParams.RegistryHost, p.pushParams.RegistryPath)

	report := mirror.BuildModulesPathReport(target, p.pushParams.ModulesPathSuffix)

	if warning := report.Warning(); warning != "" {
		p.logger.WarnLn(warning)
	}
}

// executeNewPush runs the push using the push service.
// This service expects the bundle to have the exact same structure as the registry:
// - Each OCI layout's relative path becomes its registry segment
// - Works with unified bundles where pull saved the structure as-is
//
// ctx is cancelled on SIGINT/SIGTERM; p.pushParams.WorkingDir must already exist.
func (p *Pusher) executeNewPush(ctx context.Context) error {
	logger := dkplog.NewNop()

	if log.DebugLogLevel() >= 3 {
		logger = dkplog.NewLogger(dkplog.WithLevel(slog.LevelDebug))
	}

	// Create registry client
	clientOpts := []regclient.Option{
		regclient.WithInsecure(p.pushParams.Insecure),
		regclient.WithTLSSkipVerify(p.pushParams.SkipTLSVerification),
		regclient.WithAuth(p.pushParams.RegistryAuth),
		regclient.WithLogger(logger),
	}
	if MirrorTimeout >= 0 {
		clientOpts = append(clientOpts, regclient.WithTimeout(MirrorTimeout))
	}

	client := pkgclient.NewFromOptions(p.pushParams.RegistryHost, clientOpts...)

	// A target that ends with an edition (.../deckhouse/ee) is an edition
	// repo: the client is scoped to the root above it, and the push service
	// pushes edition-scoped layouts back under the edition.
	rootPath, edition := mirror.SplitTargetEdition(p.pushParams.RegistryPath)

	// Scope to the registry path
	if rootPath != "" {
		client = client.WithSegment(rootPath)
	}

	svc := mirror.NewPushService(
		client,
		&mirror.PushServiceOptions{
			Packages:          Packages,
			WorkingDir:        p.pushParams.WorkingDir,
			ModulesPathSuffix: p.pushParams.ModulesPathSuffix,
			Edition:           edition,
		},
		logger.Named("push"),
		p.logger.(*log.SLogger),
	)

	start := time.Now()
	// Push always returns a non-nil summary, even on error.
	summary, err := svc.Push(ctx)
	summary.Elapsed = time.Since(start)

	pushErr := classifyPushOutcome(summary, err)

	p.logger.InfoLn(renderPushSummary(summary))

	if summary.Cancelled {
		p.logger.WarnLn("Operation cancelled by user")
	}

	return pushErr
}

// classifyPushOutcome records the push's terminal state on the summary and
// returns the error Execute should propagate:
//   - nil error        -> success, returns nil;
//   - context.Canceled -> Cancelled, returns nil (a graceful interrupt is a clean exit);
//   - any other error  -> Failed, returns the wrapped error.
func classifyPushOutcome(summary *mirror.PushSummary, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		summary.Cancelled = true
		return nil
	default:
		summary.Failed = true
		return fmt.Errorf("push to registry: %w", err)
	}
}

// validateRegistryAccess validates access to the registry
func (p *Pusher) validateRegistryAccess(parent context.Context) error {
	p.logger.InfoLn("Validating registry access")

	// Add timeout to prevent hanging on slow/unreachable registries
	timeout := 15 * time.Second
	if MirrorTimeout >= 0 {
		timeout = MirrorTimeout
	}

	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	err := validateRegistryAccess(ctx, p.pushParams)

	// A cancellation is never bypassed: it stops the run, not just the check.
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}

	if err != nil && os.Getenv("MIRROR_BYPASS_ACCESS_CHECKS") != "1" {
		return fmt.Errorf("registry credentials validation failure: %w", err)
	}

	return nil
}
