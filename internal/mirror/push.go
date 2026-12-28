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

package mirror

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/random"
	pkgerrors "github.com/pkg/errors"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	client "github.com/deckhouse/deckhouse/pkg/registry"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/chunked"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/pusher"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/pkg"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

const (
	dirPermissions = 0755
)

// PushServiceOptions contains configuration options for PushService
type PushServiceOptions struct {
	// Packages is the list of tar/chunked package archive paths to push.
	Packages []string
	// WorkingDir is the temporary directory for unpacking bundles
	WorkingDir string
	// ModulesPathSuffix is the registry path suffix to push modules to,
	// relative to the target repo. Empty value keeps the default "modules".
	// Leading and trailing slashes are ignored.
	ModulesPathSuffix string
	// Edition is the edition the target repo ends with (see
	// SplitTargetEdition). With an edition, the client given to NewPushService
	// is the root above it: the installer and deckhouse-cli are pushed to that
	// root, where pull reads them from, and every other layout to
	// <root>/<edition>. NoEdition pushes everything under the client.
	Edition pkg.Edition
}

// PushService handles pushing OCI layouts to registry.
// It treats the layout structure as the source of truth - the relative path of each layout
// becomes the registry segment directly. The one exception is a target that ends with an
// edition: the edition-independent installer/ and deckhouse-cli/ go to the root above it
// (see PushServiceOptions.Edition).
//
// Expected layout structure (after unpack):
//
//	<root>/
//	├── index.json                     # Deckhouse main images
//	├── blobs/
//	├── install/                       # Deckhouse Install
//	│   ├── index.json
//	│   └── blobs/
//	├── install-standalone/            # Deckhouse Standalone Install
//	├── release-channel/               # Deckhouse release channels
//	├── security/                      # Security databases
//	│   ├── trivy-db/
//	│   ├── trivy-bdu/
//	│   ├── trivy-java-db/
//	│   └── trivy-checks/
//	├── modules/                       # Modules
//	│   └── <module-name>/
//	│       ├── index.json
//	│       ├── release/
//	│       └── <extra-name>/
//	├── packages/                      # Packages
//	│   └── <package-name>/
//	│       ├── index.json
//	│       ├── version/
//	│       └── <extra-name>/
//	└── deckhouse-cli/                 # d8 CLI binary
//	    ├── index.json
//	    ├── blobs/
//	    └── plugins/                   # d8 CLI plugins
//	        └── <plugin-name>/
//	            ├── index.json
//	            └── blobs/
type PushService struct {
	// client is the target repo, <root>/<edition> when the target ends with
	// an edition. Every edition-scoped layout is pushed under it.
	client client.Client
	// rootClient is the root above the edition, where the installer and
	// deckhouse-cli are pushed. Equals client when there is no edition.
	rootClient client.Client
	options    *PushServiceOptions
	pusher     *pusher.Service
	logger     *dkplog.Logger
	userLogger *log.SLogger
}

// NewPushService creates a new PushService. client is the target repo, or the
// root above it when options.Edition is set.
func NewPushService(
	client client.Client,
	options *PushServiceOptions,
	logger *dkplog.Logger,
	userLogger *log.SLogger,
) *PushService {
	if options == nil {
		options = &PushServiceOptions{}
	}

	target := client
	if options.Edition != pkg.NoEdition {
		target = client.WithSegment(options.Edition.String())
	}

	return &PushService{
		client:     target,
		rootClient: client,
		options:    options,
		pusher:     pusher.NewService(logger, userLogger),
		logger:     logger,
		userLogger: userLogger,
	}
}

// Push uploads all OCI layouts from the bundle to the registry.
// It unpacks all packages into a unified directory and pushes each layout
// using its relative path as the registry segment.
//
// The key principle: no path transformations. Whatever path the layout has
// in the unpacked directory becomes its path in the registry. Only the repo
// that path is relative to varies (see clientFor).
func (svc *PushService) Push(ctx context.Context) (*PushSummary, error) {
	// The modules path is known up front, so it is on the summary even on error.
	summary := &PushSummary{ModulesPath: svc.modulesPathReport()}

	if svc.options.Edition != pkg.NoEdition {
		svc.userLogger.Infof("Target is the %s edition repo: installer and deckhouse-cli are pushed outside it, to %s",
			strings.ToUpper(svc.options.Edition.String()), svc.rootClient.GetRegistry())
	}

	// Create unified directory for unpacking
	dirPath := filepath.Join(svc.options.WorkingDir, "unified")
	if err := os.MkdirAll(dirPath, dirPermissions); err != nil {
		return summary, fmt.Errorf("create unified directory: %w", err)
	}

	defer func() {
		if err := os.RemoveAll(dirPath); err != nil {
			svc.logger.Warn("Failed to cleanup unified directory",
				slog.String("path", dirPath),
				slog.Any("error", err))
		}
	}()

	// Unpack all packages into unified structure
	if err := svc.unpackAllPackages(ctx, dirPath); err != nil {
		return summary, fmt.Errorf("unpack packages: %w", err)
	}

	// Push all layouts recursively
	if err := svc.userLogger.Process("Push to registry", func() error {
		return svc.pushAllLayouts(ctx, dirPath, summary)
	}); err != nil {
		return summary, err
	}

	// Create modules index (deckhouse/modules:<module-name> tags for discovery)
	if err := svc.userLogger.Process("Create modules index", func() error {
		return svc.createModulesIndex(ctx, dirPath, summary)
	}); err != nil {
		return summary, err
	}

	// Create packages index (deckhouse/packages:<package-name> tags for discovery)
	if err := svc.userLogger.Process("Create packages index", func() error {
		return svc.createPackagesIndex(ctx, dirPath, summary)
	}); err != nil {
		return summary, err
	}

	// Create plugins index (deckhouse-cli/plugins:<plugin-name> tags for discovery)
	if err := svc.userLogger.Process("Create plugins index", func() error {
		return svc.createPluginsIndex(ctx, dirPath, summary)
	}); err != nil {
		return summary, err
	}

	return summary, nil
}

// modulesPathReport resolves the target modules path for the push summary,
// honoring --modules-path-suffix.
func (svc *PushService) modulesPathReport() ModulesPathReport {
	return BuildModulesPathReport(svc.client.GetRegistry(), svc.options.ModulesPathSuffix)
}

// modulesPath returns the registry path for module repositories, relative to
// the target repo. Derived from ModulesPathSuffix; empty result means modules
// go to the repo root.
func (svc *PushService) modulesPath() string {
	return registryservice.NormalizeModulesPath(svc.options.ModulesPathSuffix)
}

// remapModulesSegment rewrites the leading "modules" component of a
// slash-separated registry segment to the configured modules path.
// Modules are always stored under "modules/<name>" inside the bundle, so this
// is where --modules-path-suffix takes effect. Segments outside "modules" are
// returned unchanged.
func (svc *PushService) remapModulesSegment(segment string) string {
	modulesPrefix := internal.ModulesSegment + "/"

	switch {
	case segment == internal.ModulesSegment:
		return svc.modulesPath()
	case strings.HasPrefix(segment, modulesPrefix):
		return path.Join(svc.modulesPath(), strings.TrimPrefix(segment, modulesPrefix))
	default:
		return segment
	}
}

// clientFor returns the repo a layout at the given bundle segment is pushed
// under. The installer and deckhouse-cli (the d8 binary and its plugins) are
// edition-independent: pull reads them from the root above the edition (see
// registryservice.NewService), so push writes them to that root. Every other
// layout is edition-scoped and goes under the target repo.
func (svc *PushService) clientFor(segment string) client.Client {
	switch first, _, _ := strings.Cut(segment, "/"); first {
	case internal.InstallerSegment, internal.D8CLISegment:
		return svc.rootClient
	default:
		return svc.client
	}
}

// SplitTargetEdition splits the repo path of a push target into the root
// above the edition and the edition the path ends with:
//
//	/deckhouse/ee  ->  /deckhouse, ee
//
// Any other path comes back unchanged, with NoEdition. That includes a path
// whose only segment is an edition, like "/ee": its root would be the bare
// registry host, so the path names a project that happens to be called "ee",
// not an edition repo. The in-cluster registry-packages-proxy applies the same
// rule when it looks for deckhouse-cli above a cluster's edition repo.
func SplitTargetEdition(repoPath string) (string, pkg.Edition) {
	rootPath, last := path.Split(strings.TrimRight(repoPath, "/"))
	rootPath = strings.TrimRight(rootPath, "/")

	edition := pkg.Edition(last)
	if !edition.IsValid() || rootPath == "" {
		return repoPath, pkg.NoEdition
	}

	return rootPath, edition
}

// unpackAllPackages unpacks all tar packages into the unified directory.
// All packages are unpacked to the same root - the structure inside each tar
// should already have the correct paths.
func (svc *PushService) unpackAllPackages(ctx context.Context, dirPath string) error {
	if len(svc.options.Packages) == 0 {
		return errors.New("no packages found to push")
	}

	packages := slices.Clone(svc.options.Packages)
	slices.Sort(packages)
	// Drop duplicate archive paths so the same package is not unpacked twice
	// (which would redo work and overwrite files in the unified directory).
	packages = slices.Compact(packages)

	svc.userLogger.Infof("Found %d packages to unpack", len(packages))

	for _, pkgPath := range packages {
		pkgName := packageNameFromPath(pkgPath)
		if err := svc.unpackPackage(ctx, dirPath, pkgPath, pkgName); err != nil {
			// All archives share one tree. Never publish a partial extraction.
			return err
		}
	}

	return ctx.Err()
}

// packageNameFromPath derives the package name (used for legacy module detection
// during unpack) from a package archive path by stripping its directory and the
// .tar suffix. Callers must pass canonical .tar paths - chunked packages are
// already collapsed to their .tar name before reaching this point.
func packageNameFromPath(pkgPath string) string {
	return strings.TrimSuffix(filepath.Base(pkgPath), ".tar")
}

// unpackPackage unpacks a single package archive into the unified directory.
func (svc *PushService) unpackPackage(ctx context.Context, dirPath, pkgPath, pkgName string) error {
	return svc.userLogger.Process("Unpack "+pkgName, func() error {
		pkg, err := openPackage(pkgPath)
		if err != nil {
			return fmt.Errorf("open package: %w", err)
		}
		defer pkg.Close()

		// Unpack directly to unified directory
		if err := bundle.Unpack(ctx, pkg, dirPath, pkgName); err != nil {
			return &os.PathError{Op: "unpack", Path: pkgPath, Err: err}
		}

		return nil
	})
}

// openPackage opens a package archive by path, trying the path as a plain .tar
// first, then falling back to the chunked format.
func openPackage(pkgPath string) (io.ReadCloser, error) {
	pkg, err := os.Open(pkgPath)
	if err == nil {
		return pkg, nil
	}

	if !os.IsNotExist(err) {
		return nil, fmt.Errorf("open tar package %q: %w", pkgPath, err)
	}

	// Try chunked format: chunks live next to the package as <name>.tar.NNNN.chunk
	reader, err := chunked.Open(filepath.Dir(pkgPath), filepath.Base(pkgPath))

	return reader, pkgerrors.WithMessage(err, "open chunked bundle")
}

// pushAllLayouts recursively walks the directory and pushes each OCI layout found.
// The relative path from root becomes the registry segment.
func (svc *PushService) pushAllLayouts(ctx context.Context, rootDir string, summary *PushSummary) error {
	layouts, err := svc.findLayouts(rootDir)
	if err != nil {
		return fmt.Errorf("scan layouts in %q: %w", rootDir, err)
	}

	if len(layouts) == 0 {
		svc.userLogger.InfoLn("No layouts to push")
		return nil
	}

	svc.userLogger.Infof("Found %d layouts to push", len(layouts))

	for _, layoutDir := range layouts {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := svc.pushSingleLayout(ctx, rootDir, layoutDir, summary); err != nil {
			return err
		}
	}

	return nil
}

// findLayouts finds all OCI layouts in the directory by looking for index.json files.
func (svc *PushService) findLayouts(rootDir string) ([]string, error) {
	var layouts []string

	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() || d.Name() != "index.json" {
			return nil
		}

		layouts = append(layouts, filepath.Dir(path))

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("find OCI layouts: %w", err)
	}

	slices.Sort(layouts)

	return layouts, nil
}

// pushSingleLayout pushes a single OCI layout to the registry.
func (svc *PushService) pushSingleLayout(ctx context.Context, rootDir, layoutDir string, summary *PushSummary) error {
	// Check if layout has any images
	hasImages, err := svc.layoutHasImages(layoutDir)
	if err != nil {
		svc.logger.Warn("Failed to check layout",
			slog.String("path", layoutDir),
			slog.Any("error", err))

		return nil
	}

	if !hasImages {
		return nil
	}

	// Build registry segment from relative path. Use slash form so the
	// segment is registry-native and OS-independent (filepath.Rel yields
	// OS separators on Windows).
	relPath, _ := filepath.Rel(rootDir, layoutDir)

	segment := ""
	if relPath != "." {
		segment = filepath.ToSlash(relPath)
	}
	// support old behavior when modules stored as "module-<name>.tar"
	if strings.HasPrefix(layoutDir, "module-") {
		segment = internal.ModulesSegment
	}

	// Classify by the bundle segment, before the modules remap rewrites it.
	origSegment := segment

	// Rewrite the leading "modules" component to honor --modules-path-suffix.
	segment = svc.remapModulesSegment(segment)

	targetClient := svc.clientFor(origSegment).WithSegment(pkgclient.PathToSegments(segment)...)

	svc.userLogger.Infof("Pushing %s", targetClient.GetRegistry())

	if err := svc.pusher.PushLayout(ctx, layout.Path(layoutDir), targetClient); err != nil {
		return fmt.Errorf("push layout %q to registry %s: %w", relPath, targetClient.GetRegistry(), err)
	}

	recordPushedComponent(summary, origSegment)

	return nil
}

// recordPushedComponent tallies a pushed layout into the summary by its bundle
// segment. Modules, packages, and plugins are counted from their index steps,
// so their layouts are ignored here.
func recordPushedComponent(summary *PushSummary, segment string) {
	first, rest, _ := strings.Cut(segment, "/")

	switch first {
	case "", internal.InstallSegment, internal.InstallStandaloneSegment, internal.ReleaseChannelSegment:
		summary.PlatformPushed = true
	case internal.InstallerSegment:
		summary.InstallerPushed = true
	case internal.SecuritySegment:
		summary.SecurityDatabases++
	case internal.D8CLISegment:
		// The d8 binary sits at the deckhouse-cli root; everything below it
		// belongs to the plugins catalog, which createPluginsIndex counts.
		if rest == "" {
			summary.DeckhouseCLIPushed = true
		}
	}
}

// layoutHasImages checks if an OCI layout has any images to push.
func (svc *PushService) layoutHasImages(layoutDir string) (bool, error) {
	layoutPath := layout.Path(layoutDir)

	index, err := layoutPath.ImageIndex()
	if err != nil {
		return false, fmt.Errorf("read index: %w", err)
	}

	indexManifest, err := index.IndexManifest()
	if err != nil {
		return false, fmt.Errorf("parse index manifest: %w", err)
	}

	return len(indexManifest.Manifests) > 0, nil
}

// createModulesIndex creates the modules index in the registry.
// This pushes a small random image for each module with tag = module name
// to deckhouse/modules repo, enabling module discovery via ListTags.
func (svc *PushService) createModulesIndex(ctx context.Context, rootDir string, summary *PushSummary) error {
	modulesDir := filepath.Join(rootDir, internal.ModulesSegment)

	// Check if modules directory exists
	entries, err := os.ReadDir(modulesDir)
	if err != nil {
		if os.IsNotExist(err) {
			svc.userLogger.InfoLn("No modules directory found, skipping modules index")
			return nil
		}

		return fmt.Errorf("read modules directory %q: %w", modulesDir, err)
	}

	// Find all module directories
	var moduleNames []string

	for _, entry := range entries {
		if entry.IsDir() {
			moduleNames = append(moduleNames, entry.Name())
		}
	}

	if len(moduleNames) == 0 {
		svc.userLogger.InfoLn("No modules found, skipping modules index")
		return nil
	}

	slices.Sort(moduleNames)
	summary.Modules = len(moduleNames)
	svc.userLogger.Infof("Creating modules index with %d modules", len(moduleNames))

	// Scope the client to the modules repo, honoring --modules-path-suffix.
	// An empty suffix places discovery tags directly on the target repo.
	modulesClient := svc.client.WithSegment(pkgclient.PathToSegments(svc.modulesPath())...)

	// Push a small random image for each module with tag = module name
	for _, moduleName := range moduleNames {
		if err := ctx.Err(); err != nil {
			return err
		}

		svc.userLogger.Infof("Creating index tag: %s:%s", modulesClient.GetRegistry(), moduleName)

		// Create minimal random image (32 bytes, 1 layer)
		img, err := random.Image(32, 1)
		if err != nil {
			return fmt.Errorf("create random image for module discovery tag %s: %w", moduleName, err)
		}

		// Push with module name as tag
		if err := modulesClient.PushImage(ctx, moduleName, img); err != nil {
			return fmt.Errorf("push module index tag %s to registry %s: %w", moduleName, modulesClient.GetRegistry(), err)
		}
	}

	svc.userLogger.Infof("Modules index created successfully")

	return nil
}

// createPackagesIndex creates the packages index in the registry.
// This pushes a small random image for each package with tag = package name
// to deckhouse/packages repo, enabling package discovery via ListTags.
func (svc *PushService) createPackagesIndex(ctx context.Context, rootDir string, summary *PushSummary) error {
	packagesDir := filepath.Join(rootDir, internal.PackagesSegment)

	// Check if packages directory exists
	entries, err := os.ReadDir(packagesDir)
	if err != nil {
		if os.IsNotExist(err) {
			svc.userLogger.InfoLn("No packages directory found, skipping packages index")
			return nil
		}

		return fmt.Errorf("read packages directory %q: %w", packagesDir, err)
	}

	// Find all package directories
	var packageNames []string

	for _, entry := range entries {
		if entry.IsDir() {
			packageNames = append(packageNames, entry.Name())
		}
	}

	if len(packageNames) == 0 {
		svc.userLogger.InfoLn("No packages found, skipping packages index")
		return nil
	}

	slices.Sort(packageNames)
	summary.Packages = len(packageNames)
	svc.userLogger.Infof("Creating packages index with %d packages", len(packageNames))

	// Get client scoped to packages repo
	packagesClient := svc.client.WithSegment(internal.PackagesSegment)

	// Push a small random image for each package with tag = package name
	for _, packageName := range packageNames {
		if err := ctx.Err(); err != nil {
			return err
		}

		svc.userLogger.Infof("Creating index tag: %s:%s", packagesClient.GetRegistry(), packageName)

		// Create minimal random image (32 bytes, 1 layer)
		img, err := random.Image(32, 1)
		if err != nil {
			return fmt.Errorf("create random image for package discovery tag %s: %w", packageName, err)
		}

		// Push with package name as tag
		if err := packagesClient.PushImage(ctx, packageName, img); err != nil {
			return fmt.Errorf("push package index tag %s to registry %s: %w", packageName, packagesClient.GetRegistry(), err)
		}
	}

	svc.userLogger.Infof("Packages index created successfully")

	return nil
}

// createPluginsIndex creates the CLI plugins index in the registry: a small
// random image per plugin with tag = plugin name on the deckhouse-cli/plugins
// path. The same directory-as-tags convention modules and packages use; the
// registry-bundle server synthesizes an identical index for bundle-served
// registries, so both air-gapped delivery shapes look the same.
func (svc *PushService) createPluginsIndex(ctx context.Context, rootDir string, summary *PushSummary) error {
	pluginsDir := filepath.Join(rootDir, internal.D8CLISegment, internal.D8PluginsSegment)

	entries, err := os.ReadDir(pluginsDir)
	if err != nil {
		if os.IsNotExist(err) {
			svc.userLogger.InfoLn("No plugins directory found, skipping plugins index")
			return nil
		}

		return fmt.Errorf("read plugins directory %q: %w", pluginsDir, err)
	}

	var pluginNames []string

	for _, entry := range entries {
		if entry.IsDir() {
			pluginNames = append(pluginNames, entry.Name())
		}
	}

	if len(pluginNames) == 0 {
		svc.userLogger.InfoLn("No plugins found, skipping plugins index")
		return nil
	}

	slices.Sort(pluginNames)
	summary.Plugins = len(pluginNames)
	svc.userLogger.Infof("Creating plugins index with %d plugins", len(pluginNames))

	pluginsClient := svc.clientFor(internal.D8CLISegment).WithSegment(internal.D8CLISegment, internal.D8PluginsSegment)

	for _, pluginName := range pluginNames {
		if err := ctx.Err(); err != nil {
			return err
		}

		svc.userLogger.Infof("Creating index tag: %s:%s", pluginsClient.GetRegistry(), pluginName)

		img, err := random.Image(32, 1)
		if err != nil {
			return fmt.Errorf("create random image for plugin discovery tag %s: %w", pluginName, err)
		}

		if err := pluginsClient.PushImage(ctx, pluginName, img); err != nil {
			return fmt.Errorf("push plugin index tag %s to registry %s: %w", pluginName, pluginsClient.GetRegistry(), err)
		}
	}

	svc.userLogger.Infof("Plugins index created successfully")

	return nil
}
