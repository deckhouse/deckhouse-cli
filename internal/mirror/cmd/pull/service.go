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
	"fmt"
	"log/slog"

	"github.com/google/go-containerregistry/pkg/authn"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/pull"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/pkg"
	"github.com/deckhouse/deckhouse-cli/pkg/fake"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// buildPullService assembles the registry client and the Service from the
// CLI flags and the Puller parameters.
func (p *Puller) buildPullService() (*pull.Service, error) {
	request, err := p.request()
	if err != nil {
		return nil, err
	}

	logger := dkplog.NewNop()

	if log.DebugLogLevel() >= 3 {
		logger = dkplog.NewLogger(dkplog.WithLevel(slog.LevelDebug))
	}

	config := pkgclient.Config{
		Insecure: p.opts.Insecure, SkipTLSVerify: p.opts.TLSSkipVerify,
		Timeout: p.opts.MirrorTimeout, Logger: logger,
		Auth: p.opts.getSourceRegistryAuthProvider(),
	}
	if config.Auth == authn.Anonymous {
		config.Keychain = authn.DefaultKeychain
	}

	repo, edition := registryservice.GetEditionFromRegistryPath(p.opts.SourceRegistryRepo)

	factory := p.opts.factory
	if p.opts.useStub {
		// The legacy stub already points at the edition root.
		factory = pkgclient.Fixed(fake.NewRegistryClientStub())
		edition = pkg.NoEdition
	}

	c := factory(repo, config)
	svc := pull.NewService(
		registryservice.NewService(c, edition, logger,
			registryservice.WithModulesPathSuffix(p.opts.ModulesPathSuffix),
		),
		p.workingDir,
		p.opts.DeckhouseTag,
		request,
		logger.Named("pull"),
		p.logger,
	)

	return svc, nil
}

func (p *Puller) request() (*pull.Options, error) {
	// Create module filter from CLI flags
	filter, err := p.createModuleFilter()
	if err != nil {
		return nil, err
	}

	// Create package filter from CLI flags
	packageFilter, err := p.createPackageFilter()
	if err != nil {
		return nil, err
	}

	// Create plugin filter from CLI flags
	pluginFilter, err := p.createPluginFilter()
	if err != nil {
		return nil, err
	}

	return &pull.Options{
		SinceVersion:       p.opts.SinceVersion,
		SkipPlatform:       p.opts.NoPlatform,
		SkipSecurity:       p.opts.NoSecurityDB,
		SkipModules:        p.opts.NoModules,
		SkipPackages:       p.opts.NoPackages,
		SkipVexImages:      p.opts.SkipVexImages,
		SkipInstaller:      p.opts.NoInstaller,
		InstallerTag:       p.opts.InstallerTag,
		OnlyExtraImages:    p.opts.OnlyExtraImages,
		IgnoreSuspend:      p.opts.IgnoreSuspend,
		PlatformConstraint: p.opts.PlatformConstraint,
		ModuleFilter:       filter,
		PackageFilter:      packageFilter,
		DeckhouseCLITag:    p.opts.DeckhouseCLITag,
		PluginFilter:       pluginFilter,
		PluginBuiltins:     []string{"delivery-kit", "package"},
		BundleDir:          p.opts.ImagesBundlePath,
		ReuseFrom:          p.opts.ReuseFrom,
		NoTar:              p.opts.NoTar,
		BundleChunkSize:    p.opts.ImagesBundleChunkSizeGB * 1000 * 1000 * 1000,
		Timeout:            p.opts.MirrorTimeout,
		DryRun:             p.opts.DryRun,
		ProxyRegistry:      p.opts.ProxyRegistry,
	}, nil
}

func (p *Puller) createModuleFilter() (*selection.Filter, error) {
	return makeFilter("module", p.opts.ModulesWhitelist, p.opts.ModulesBlacklist)
}

func (p *Puller) createPackageFilter() (*selection.Filter, error) {
	return makeFilter("package", p.opts.PackagesWhitelist, p.opts.PackagesBlacklist)
}

func (p *Puller) createPluginFilter() (*selection.Filter, error) {
	if p.opts.PluginsWhitelist == nil {
		return nil, nil
	}

	return makeFilter("plugin", p.opts.PluginsWhitelist, nil)
}

func makeFilter(component string, include, exclude []string) (*selection.Filter, error) {
	entries, kind, flag := exclude, selection.FilterTypeBlacklist, "exclude-"+component
	if include != nil {
		entries, kind, flag = include, selection.FilterTypeWhitelist, "include-"+component
	}

	filter, err := selection.NewFilter(entries, kind)
	if err == nil {
		return filter, nil
	}

	if diag := errdetect.DiagnoseConstraintParseError(err, flag, entries...); diag != nil {
		return nil, diag
	}

	return nil, fmt.Errorf("Prepare %s filter: %w", component, err)
}
