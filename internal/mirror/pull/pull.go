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
	"fmt"
	"time"

	"github.com/Masterminds/semver/v3"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/dist"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/modules"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// Options contains configuration options for Service
type Options struct {
	// SinceVersion extends release discovery below the current rock-solid release.
	SinceVersion *semver.Version
	// SkipPlatform skips pulling platform images
	SkipPlatform bool
	// SkipSecurity skips pulling security databases
	SkipSecurity bool
	// SkipModules skips pulling module images
	SkipModules bool
	// SkipPackages skips pulling package images
	SkipPackages bool
	// SkipInstaller skips pulling installer images
	SkipInstaller bool
	// InstallerTag is the tag for the installer image
	InstallerTag string
	// OnlyExtraImages pulls only extra images for modules (without main module images)
	OnlyExtraImages bool
	// IgnoreSuspend allows mirroring even if release channels are suspended
	IgnoreSuspend bool
	// PlatformConstraint selects platform releases by semver constraint
	// (--include-platform). When non-nil it replaces the default
	// rock-solid..alpha discovery window for the platform service. Exact-tag
	// constraints are routed through TargetTag inside platform.PullPlatform.
	PlatformConstraint selection.VersionConstraint
	// ModuleFilter is the filter for module selection (whitelist/blacklist)
	ModuleFilter *selection.Filter
	// PackageFilter is the filter for package selection (whitelist/blacklist).
	// Packages reuse the modules filter because selection logic is identical.
	PackageFilter *selection.Filter
	// PluginFilter carries --include-plugin entries (whitelist, additive to
	// the module-driven plugin auto-selection). May be nil.
	PluginFilter *selection.Filter
	// PluginBuiltins are d8 built-in command names that satisfy a same-named
	// plugin dependency by presence (never pulled).
	PluginBuiltins []string
	// DeckhouseCLITag pins the d8 CLI version to mirror. Empty means the
	// newest published stable one.
	DeckhouseCLITag string
	// BundleDir is the directory to store the bundle
	BundleDir string
	ReuseFrom string
	// BundleChunkSize is the max size of bundle chunks in bytes (0 = no chunking)
	BundleChunkSize int64
	NoTar           bool
	// SkipVexImages allows skipping VEX images
	SkipVexImages bool
	// Timeout is the timeout for the pull operation
	Timeout time.Duration
	// DryRun previews the selection without writing a bundle. Metadata reads are allowed.
	DryRun bool
	// ProxyRegistry switches platform/module discovery from a single
	// catalog ListTags call (which proxy registries typically return
	// empty for) to a sequential probe of explicit version tags. The
	// CLI guarantees that --include-platform and/or --include-module
	// are supplied so the probe has a defined starting point.
	ProxyRegistry bool
}

// Service holds configuration only. Each run creates fresh phase state
// on demand so disabled phases cannot initialize or overwrite layouts.
type Service struct {
	registry   *registryservice.Service
	workingDir string
	targetTag  string
	options    Options
	logger     *dkplog.Logger
	userLogger *log.SLogger
}

// Pull downloads Deckhouse components from registry.
//
// It returns a Summary describing what was pulled (or planned, in dry-run).
// The summary is assembled incrementally as each phase completes, and is
// returned even on error so that callers can render a partial summary after a
// graceful cancellation.
func (svc *Service) Pull(ctx context.Context) (*Summary, error) {
	plan := svc.options.phases()

	var pluginInput dist.PullInput

	summary := &Summary{DryRun: svc.options.DryRun}

	if svc.options.SkipVexImages {
		svc.userLogger.WarnLn("The skip-vex-images flag was detected: Vulnerability scanning may not work correctly when this flag is used.")
	}

	if !plan.platform {
		summary.Platform.Skipped = true
	} else {
		phase := svc.newPlatform()
		if err := phase.PullPlatform(ctx); err != nil {
			return summary, fmt.Errorf("pull platform: %w", err)
		}

		pluginInput.PlatformVersions = parseSemvers(phase.SelectedVersions())
		ps := phase.Stats()
		summary.Platform = ComponentStats{Attempted: ps.Attempted, Images: ps.Images, Versions: ps.Versions, Channels: ps.Channels}
	}

	if !plan.installer {
		summary.Installer.Skipped = true
	} else {
		phase := svc.newInstaller()
		if err := phase.PullInstaller(ctx); err != nil {
			return summary, fmt.Errorf("pull installer: %w", err)
		}

		is := phase.Stats()
		summary.Installer = ComponentStats{Attempted: is.Attempted, Images: is.Images, Versions: []string{is.Tag}}
	}

	if !plan.security {
		summary.Security.Skipped = true
	} else {
		phase := svc.newSecurity()
		if err := phase.PullSecurity(ctx); err != nil {
			return summary, fmt.Errorf("pull security databases: %w", err)
		}

		summary.Security = toSecurityStats(phase.Stats())
	}

	if plan.modules {
		phase := svc.newModules()
		if err := phase.PullModules(ctx); err != nil {
			return summary, fmt.Errorf("pull modules: %w", err)
		}

		pluginInput.Modules = pluginModules(phase.SelectedVersions())
		summary.Modules = toModulesStats(phase.Stats())
	} else {
		summary.Modules.Skipped = true
	}

	catalog := svc.newPackages()
	if plan.packages {
		if err := catalog.PullPackages(ctx); err != nil {
			return summary, fmt.Errorf("pull packages: %w", err)
		}

		summary.Packages = toPackagesStats(catalog.Stats())
	} else {
		summary.Packages.Skipped = true
	}

	// The package release-image catalog (package-versions) is always cloned
	// into the bundle, regardless of which components are mirrored or whether
	// packages are skipped via --no-packages. This keeps the bundle's package
	// release metadata in sync on every mirror operation.
	if err := catalog.PullPackageVersions(ctx); err != nil {
		return summary, fmt.Errorf("pull package release images: %w", err)
	}

	// The d8 CLI distribution comes last: plugins resolve against what the
	// earlier phases put into the bundle (module and platform versions), and
	// the binary travels with them.
	if !plan.distribution {
		summary.DeckhouseCLI.Skipped = true
		summary.Plugins.Skipped = true
	} else {
		phase := svc.newDist()
		if err := phase.PullCLI(ctx); err != nil {
			return summary, fmt.Errorf("pull deckhouse-cli: %w", err)
		}

		summary.DeckhouseCLI = toDeckhouseCLIStats(phase.CLIStats())

		if err := phase.PullPlugins(ctx, pluginInput); err != nil {
			return summary, fmt.Errorf("pull plugins: %w", err)
		}

		summary.Plugins = toPluginsStats(phase.PluginStats())
	}

	return summary, nil
}

type phasePlan struct {
	platform, installer, security   bool
	modules, packages, distribution bool
}

// The common package-versions catalog runs unconditionally.
func (o *Options) phases() phasePlan {
	return phasePlan{
		platform: !o.SkipPlatform, installer: !o.SkipInstaller, security: !o.SkipSecurity,
		modules: !o.SkipModules || o.OnlyExtraImages, packages: !o.SkipPackages || o.OnlyExtraImages,
		distribution: !o.OnlyExtraImages,
	}
}

func pluginModules(selected []modules.SelectedModule) []dist.ModuleInBundle {
	var result []dist.ModuleInBundle

	for _, module := range selected {
		versions := parseSemvers(module.Versions)
		if len(versions) > 0 {
			result = append(result, dist.ModuleInBundle{Name: module.Name, Versions: versions})
		}
	}

	return result
}

// parseSemvers parses version tags, dropping unparseable ones (e.g. channel
// aliases) - plugin contracts constrain semver versions only.
func parseSemvers(raw []string) []*semver.Version {
	versions := make([]*semver.Version, 0, len(raw))

	for _, tag := range raw {
		version, err := semver.NewVersion(tag)
		if err != nil {
			continue
		}

		versions = append(versions, version)
	}

	return versions
}

func builtinsSet(names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}

	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}

	return set
}
