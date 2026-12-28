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

package modules

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// Options contains configuration options for the modules service
type Options struct {
	// Filter is the module filter (whitelist/blacklist)
	Filter *selection.Filter
	// OnlyExtraImages pulls only extra images without main module images
	OnlyExtraImages bool
	// SkipVexImages allows skipping VEX images
	SkipVexImages bool
	// BundleDir is the directory to store the bundle
	BundleDir string
	// BundleChunkSize is the max size of bundle chunks in bytes (0 = no chunking)
	BundleChunkSize int64
	// Timeout is the timeout for the modules access check
	Timeout time.Duration
	// DryRun previews the selection without writing a bundle. Metadata reads are allowed.
	DryRun bool
	// ProxyRegistry replaces catalog-based discovery (ListTags of the
	// modules root and per-module tag listings) with a sequential probe
	// of individual version tags derived from the user's --include-module
	// version constraint. It exists for proxy/caching registries that do
	// not implement the registry catalog API but DO serve manifests for
	// tags they cache.
	//
	// The CLI requires --include-module with explicit version anchors
	// when ProxyRegistry is set so the probe has both a module name list
	// and a per-module lower bound to start incrementing from.
	ProxyRegistry bool
}

type Service struct {
	extraRetryDelay time.Duration
	workingDir      string

	// modulesService handles Deckhouse platform registry operations
	modulesService *registryservice.ModulesService
	// layout manages the OCI image layouts for different components
	layout *ModulesImageLayouts
	// modulesDownloadList manages the list of images to be downloaded
	modulesDownloadList *ModulesDownloadList
	// pullerService handles the pulling of images
	pullerService *download.Service

	// options contains service configuration
	options *Options

	// moduleStats accumulates per-module pull accounting, keyed by module name.
	// See modulePullStat for what each field holds and when it is filled.
	moduleStats map[moduleName]modulePullStat

	// rootURL is the edition root registry URL (without the modules segment).
	rootURL string

	// modulesPath is the registry path where modules live, relative to rootURL.
	// Matches the scope of modulesService (default "modules", empty when modules
	// are at the edition root, may be multi-segment like "my/mods"). Set from
	// --modules-path-suffix.
	modulesPath string

	// logger is for internal debug logging
	logger *dkplog.Logger
	// userLogger is for user-facing informational messages
	userLogger *log.SLogger
}

func NewService(
	registryService *registryservice.Service,
	workingDir string,
	options *Options,
	logger *dkplog.Logger,
	userLogger *log.SLogger,
) *Service {
	userLogger.Infof("Creating OCI Image Layouts for Modules")

	if options == nil {
		options = &Options{}
	}

	// Create default filter (blacklist with no items = accept all)
	if options.Filter == nil {
		filter, _ := selection.NewFilter(nil, selection.FilterTypeBlacklist)
		options.Filter = filter
	}

	// rootURL must include the edition segment (e.g. .../deckhouse/fe) so that
	// per-module references like <rootURL>/<modules-segment>/<name>:<tag> resolve
	// to the same path served by registryService.ModuleService(). registryService.GetRoot()
	// would return the non-edition root and mismatch the actual ModulesService scope.
	rootURL := registryService.GetEditionRoot()

	return &Service{
		extraRetryDelay:     10 * time.Second,
		workingDir:          workingDir,
		modulesService:      registryService.ModuleService(),
		modulesDownloadList: NewModulesDownloadList(rootURL),
		pullerService:       download.NewService(logger, userLogger),
		options:             options,
		rootURL:             rootURL,
		modulesPath:         registryService.GetModulesPath(),
		moduleStats:         make(map[moduleName]modulePullStat),
		logger:              logger,
		userLogger:          userLogger,
	}
}

// moduleRegistryPath builds a source-registry reference under the modules path,
// joining rootURL, modulesPath and elem with "/". An empty modulesPath
// (--modules-path-suffix "/") places modules at the edition root. Elements are
// path components; append ":<tag>" to the result separately.
//
// With rootURL "registry.example.com/deckhouse/ee":
//   - modulesPath "modules" (default):
//     moduleRegistryPath("csi")            -> ".../deckhouse/ee/modules/csi"
//     moduleRegistryPath("csi", "release") -> ".../deckhouse/ee/modules/csi/release"
//   - modulesPath "" (suffix "/"):
//     moduleRegistryPath("csi")            -> ".../deckhouse/ee/csi"
func (svc *Service) moduleRegistryPath(elem ...string) string {
	parts := make([]string, 0, len(elem)+2)
	parts = append(parts, svc.rootURL)

	if svc.modulesPath != "" {
		parts = append(parts, svc.modulesPath)
	}

	parts = append(parts, elem...)

	return strings.Join(parts, "/")
}

// PullModules pulls the Deckhouse modules
// It validates access to the registry and pulls the module images
func (svc *Service) PullModules(ctx context.Context) error {
	err := svc.validateModulesAccess(ctx)
	if err != nil {
		return fmt.Errorf("validate modules access: %w", err)
	}

	err = svc.pullModules(ctx)
	if err != nil {
		return fmt.Errorf("pull modules: %w", err)
	}

	return nil
}

// validateModulesAccess validates access to the modules registry
// It checks if the modules registry is accessible
func (svc *Service) validateModulesAccess(ctx context.Context) error {
	svc.logger.Debug("Validating access to the modules registry")

	// Proxy registries typically refuse the catalog API entirely.
	// We deliberately skip the listing access check here — the CLI has
	// already required --include-module so we know exactly which
	// modules to probe, and per-tag CheckImageExists/GetImage calls
	// (used downstream) work fine against a proxy.
	if svc.options.ProxyRegistry {
		return nil
	}

	// For specific tags, check if the tag exists
	_, err := svc.modulesService.ListTags(ctx)
	if errors.Is(err, client.ErrImageNotFound) {
		svc.userLogger.Warnf("Skipping pull of modules: %v", err)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to list modules from registry: %w", err)
	}

	return nil
}

// moduleData represents a module with its metadata
type moduleData struct {
	name         string
	registryPath string
}

func (svc *Service) pullModules(ctx context.Context) error {
	logger := svc.userLogger

	// Temporary workspace for module OCI layouts:
	// - stores intermediate pulled images; final bundle is packed later.
	tmpDir := filepath.Join(svc.workingDir, "modules")

	// Pick the module-name discovery path:
	// - proxy registries can't enumerate the modules catalog, but the CLI
	//   has guaranteed --include-module is set, so we read the names
	//   directly from the whitelist filter and skip the listing call.
	// - everywhere else, we discover names from the registry's tag list
	//   and let the filter prune them.
	moduleNames, err := svc.discoverModuleNames(ctx)
	if err != nil {
		return err
	}

	if len(moduleNames) == 0 {
		logger.WarnLn("Modules were not found, check your source repository address and modules path suffix")
		return nil
	}

	// Filter-out modules that are not allowed by the filter (blacklist or whitelist)
	filteredModules := make([]moduleData, 0)

	for _, moduleName := range moduleNames {
		mod := &selection.Candidate{
			Name:         moduleName,
			RegistryPath: svc.moduleRegistryPath(moduleName),
		}
		if svc.options.Filter.Match(mod) {
			filteredModules = append(filteredModules, moduleData{
				name:         moduleName,
				registryPath: mod.RegistryPath,
			})
			logger.Infof("Module found: %s", moduleName)
		} else {
			logger.Debugf("Module %s filtered out", moduleName)
		}
	}

	if len(filteredModules) == 0 {
		logger.WarnLn("No modules matched the filter criteria")
		return nil
	}

	logger.Infof("Repo contains %d modules to pull", len(filteredModules))

	// Create OCI image layouts for filtered modules
	moduleImagesLayout, err := createOCIImageLayoutsForModules(tmpDir, getModuleNames(filteredModules))
	if err != nil {
		return fmt.Errorf("create OCI image layouts for modules: %w", err)
	}

	svc.layout = moduleImagesLayout

	processName := "Pull Modules"
	if svc.options.OnlyExtraImages {
		processName = "Pull Extra Images"
	}

	// pullCancelled is set when the user interrupts mid-pull. In that case we
	// still want the post-processing + packing phase to finalize whatever was
	// successfully downloaded so far, rather than throw it all away and leave
	// the user with nothing for a multi-hour pull.
	pullCancelled := false

	err = logger.Process(processName, func() error {
		for i, module := range filteredModules {
			if err := ctx.Err(); err != nil {
				logger.Warnf("Pull cancelled; %d/%d modules attempted, will pack already-downloaded modules", i, len(filteredModules))

				pullCancelled = true

				return nil
			}

			logger.Infof("[%d/%d] Processing module: %s", i+1, len(filteredModules), module.name)

			if err := svc.pullSingleModule(ctx, module); err != nil {
				if isContextErr(err) {
					logger.Warnf("Pull of module %s cancelled, will pack already-downloaded modules", module.name)

					pullCancelled = true

					return nil
				}

				return fmt.Errorf("pull module %s: %w", module.name, err)
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Skip OCI layout post-processing in dry-run (layouts are empty)
	if svc.options.DryRun {
		return nil
	}

	// Decouple the post-pull phase from the cancellation context so that the
	// last bit of packing finalizes for the modules that *did* download.
	// Without this, a Ctrl+C during pull would still surface as ctx.Canceled
	// inside bundle.PackOCI and we would discard a multi-GB download
	// that was already on disk.
	postCtx := ctx
	if pullCancelled {
		postCtx = context.WithoutCancel(ctx)
	}

	err = logger.Process("Processing modules image indexes", func() error {
		for _, l := range svc.layout.AsList() {
			err = oci.SortIndexManifests(l)
			if err != nil {
				return fmt.Errorf("sorting index manifests of %s: %w", l, err)
			}
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("processing modules image indexes: %w", err)
	}

	// Apply channel aliases if needed (not for OnlyExtraImages mode)
	if !svc.options.OnlyExtraImages {
		for _, module := range filteredModules {
			if err := svc.applyChannelAliases(module.name); err != nil {
				return fmt.Errorf("apply channel aliases for module %s: %w", module.name, err)
			}
		}
	}

	// Capture per-module manifest counts before packing: bundle.PackOCI deletes
	// every layout file as it tars it, so counting after the pack step would
	// read emptied layouts and report zero.
	svc.capturePulledImages(filteredModules)

	// Pack each module into separate tar
	if err := svc.packModules(postCtx, filteredModules); err != nil {
		return err
	}

	return nil
}

// isContextErr reports whether err is one of the context cancellation errors,
// either directly or wrapped.
func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (svc *Service) pullSingleModule(ctx context.Context, module moduleData) error {
	downloadList := NewImageDownloadList(svc.moduleRegistryPath(module.name))
	svc.modulesDownloadList.list[module.name] = downloadList

	channelVersions, err := svc.discoverChannelVersions(ctx, module.name, downloadList)
	if err != nil {
		return err
	}

	tags, err := svc.listTagsIfConstrained(ctx, module.name)
	if err != nil {
		return err
	}

	moduleVersions := svc.options.Filter.Resolve(module.name, module.registryPath, channelVersions, tags)

	// Record the resolved versions for the summary. Happens before download, so
	// it is populated in dry-run too.
	stat := svc.moduleStats[module.name]
	stat.versions = moduleVersions
	svc.moduleStats[module.name] = stat

	selection.PlanVersions(downloadList.Module, moduleVersions, svc.options.OnlyExtraImages, func(version string) string { return svc.moduleRegistryPath(module.name) + ":" + version })

	if svc.options.DryRun {
		download.PrintPlan(svc.userLogger, "Module '"+module.name+"'", downloadList.ModuleReleaseChannels, downloadList.Module)

		if len(moduleVersions) > 0 {
			if svc.options.OnlyExtraImages {
				svc.userLogger.InfoLn("  (extra images discovery requires a real pull)")
			} else {
				svc.userLogger.InfoLn("  (version metadata, internal and extra images are resolved during transfer)")
			}
		}

		return nil
	}

	if !svc.options.OnlyExtraImages {
		if err := svc.pullModuleImages(ctx, module.name, downloadList); err != nil {
			return err
		}

		svc.pullReleaseVersionImages(ctx, module.name, moduleVersions, downloadList)
		svc.pullInternalDigestImages(ctx, module.name, moduleVersions, downloadList)
	}

	return svc.pullExtraImages(ctx, module.name, moduleVersions, downloadList)
}

// SelectedModule carries the version decision independently of summary formatting.
type SelectedModule struct {
	Name     string
	Versions []string
}

// SelectedVersions includes provisional candidates during preview. A completed
// pull contributes only modules that produced at least one manifest.
func (svc *Service) SelectedVersions() []SelectedModule {
	var selected []SelectedModule

	for name, result := range svc.moduleStats {
		if result.images == 0 && !svc.options.DryRun {
			continue
		}

		selected = append(selected, SelectedModule{Name: name, Versions: slices.Clone(result.versions)})
	}

	slices.SortFunc(selected, func(a, b SelectedModule) int { return cmp.Compare(a.Name, b.Name) })

	return selected
}

func (svc *Service) findExtraImages(ctx context.Context, name string, versions []string) (map[string][]download.ExtraImage, error) {
	d := download.ExtraDiscovery{
		GetImage:   svc.modulesService.Module(name).GetImage,
		Logger:     svc.userLogger,
		RetryDelay: svc.extraRetryDelay,
	}

	images, err := d.Find(ctx, name, svc.moduleRegistryPath(name, "extra"), versions)
	if err != nil {
		return nil, fmt.Errorf("discover extra images for module %q: %w", name, err)
	}

	return images, nil
}
