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

// Package packages mirrors Deckhouse "packages", which are structurally
// identical to modules but live under a different set of registry segments:
//
//	<root>/packages/<name>:<version>             - package main image
//	<root>/packages/<name>/version:<channel>     - package version-channel metadata
//	<root>/packages/<name>/version:<vX.Y.Z>      - package version-tagged release metadata
//	<root>/packages/<name>/extra/<extra>:<tag>   - package extra images
//
// Modules and packages share filters and version selection via selection.
package packages

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/errmatch"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// Options contains configuration options for the packages service.
type Options struct {
	// Filter is the package filter (whitelist/blacklist). It reuses the
	// modules filter because package selection works exactly like module
	// selection (names + semver constraints).
	Filter *selection.Filter
	// OnlyExtraImages pulls only extra images without main package images
	OnlyExtraImages bool
	// SkipVexImages allows skipping VEX images
	SkipVexImages bool
	// BundleDir is the directory to store the bundle
	BundleDir string
	// BundleChunkSize is the max size of bundle chunks in bytes (0 = no chunking)
	BundleChunkSize int64
	// Timeout is the timeout for the packages access check
	Timeout time.Duration
	// DryRun previews the selection without writing a bundle. Metadata reads are allowed.
	DryRun bool
	// ProxyRegistry replaces catalog-based discovery with a sequential probe
	// of individual version tags derived from the user's --include-package
	// version constraint. See the modules service for the full rationale.
	ProxyRegistry bool
}

type Service struct {
	extraRetryDelay time.Duration
	workingDir      string

	// packagesService handles Deckhouse packages registry operations
	packagesService *registryservice.PackagesService
	// layout manages the OCI image layouts for different components
	layout *PackagesImageLayouts
	// packagesDownloadList manages the list of images to be downloaded
	packagesDownloadList *PackagesDownloadList
	// pullerService handles the pulling of images
	pullerService *download.Service

	// options contains service configuration
	options *Options

	// packageStats accumulates per-package pull accounting, keyed by package name.
	// See packagePullStat for what each field holds and when it is filled.
	packageStats map[packageName]packagePullStat

	// rootURL is the base registry URL for packages images
	rootURL string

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
	userLogger.Infof("Creating OCI Image Layouts for Packages")

	if options == nil {
		options = &Options{}
	}

	// Create default filter (blacklist with no items = accept all)
	if options.Filter == nil {
		filter, _ := selection.NewFilter(nil, selection.FilterTypeBlacklist)
		options.Filter = filter
	}

	// rootURL must include the edition segment (e.g. .../deckhouse/fe) so that
	// per-package references like <rootURL>/packages/<name>:<tag> resolve to
	// the same path served by registryService.PackageService().
	rootURL := registryService.GetEditionRoot()

	return &Service{
		extraRetryDelay:      10 * time.Second,
		workingDir:           workingDir,
		packagesService:      registryService.PackageService(),
		packagesDownloadList: NewPackagesDownloadList(rootURL),
		pullerService:        download.NewService(logger, userLogger),
		options:              options,
		packageStats:         make(map[packageName]packagePullStat),
		rootURL:              rootURL,
		logger:               logger,
		userLogger:           userLogger,
	}
}

// PullPackages pulls the Deckhouse packages.
// It validates access to the registry and pulls the package images.
func (svc *Service) PullPackages(ctx context.Context) error {
	err := svc.validatePackagesAccess(ctx)
	if err != nil {
		return fmt.Errorf("validate packages access: %w", err)
	}

	err = svc.pullPackages(ctx)
	if err != nil {
		return fmt.Errorf("pull packages: %w", err)
	}

	return nil
}

// validatePackagesAccess validates access to the packages registry.
func (svc *Service) validatePackagesAccess(ctx context.Context) error {
	svc.logger.Debug("Validating access to the packages registry")

	// Proxy registries typically refuse the catalog API entirely. The CLI has
	// already required --include-package so we know exactly which packages to
	// probe, and per-tag CheckImageExists/GetImage calls work fine against a
	// proxy.
	if svc.options.ProxyRegistry {
		return nil
	}

	// A registry without a packages catalog reports it as either ErrImageNotFound
	// or a NAME_UNKNOWN transport error (the public registry returns the latter).
	// Both mean "no packages here": skip the phase instead of failing the pull,
	// matching the graceful skip in PullPackageVersions.
	_, err := svc.packagesService.ListTags(ctx)
	if errors.Is(err, client.ErrImageNotFound) || errmatch.IsRepoNotFound(err) {
		svc.userLogger.Warnf("Skipping pull of packages: %v", err)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to list packages from registry: %w", err)
	}

	return nil
}

// packageData represents a package with its metadata.
type packageData struct {
	name         string
	registryPath string
}

func (svc *Service) pullPackages(ctx context.Context) error {
	logger := svc.userLogger

	// Temporary workspace for package OCI layouts.
	tmpDir := filepath.Join(svc.workingDir, internal.PackagesSegment)

	packageNames, err := svc.discoverPackageNames(ctx)
	if err != nil {
		return err
	}

	if len(packageNames) == 0 {
		logger.WarnLn("Packages were not found, check your source repository address and packages path suffix")
		return nil
	}

	// Filter-out packages that are not allowed by the filter (blacklist or whitelist)
	filteredPackages := make([]packageData, 0)

	for _, packageName := range packageNames {
		pkg := &selection.Candidate{
			Name:         packageName,
			RegistryPath: filepath.Join(svc.rootURL, internal.PackagesSegment, packageName),
		}
		if svc.options.Filter.Match(pkg) {
			filteredPackages = append(filteredPackages, packageData{
				name:         packageName,
				registryPath: pkg.RegistryPath,
			})
			logger.Infof("Package found: %s", packageName)
		} else {
			logger.Debugf("Package %s filtered out", packageName)
		}
	}

	if len(filteredPackages) == 0 {
		logger.WarnLn("No packages matched the filter criteria")
		return nil
	}

	logger.Infof("Repo contains %d packages to pull", len(filteredPackages))

	packageImagesLayout, err := createOCIImageLayoutsForPackages(tmpDir, getPackageNames(filteredPackages))
	if err != nil {
		return fmt.Errorf("create OCI image layouts for packages: %w", err)
	}

	svc.layout = packageImagesLayout

	processName := "Pull Packages"
	if svc.options.OnlyExtraImages {
		processName = "Pull Extra Images"
	}

	// pullCancelled is set when the user interrupts mid-pull. In that case we
	// still want the post-processing + packing phase to finalize whatever was
	// successfully downloaded so far.
	pullCancelled := false

	err = logger.Process(processName, func() error {
		for i, pkg := range filteredPackages {
			if err := ctx.Err(); err != nil {
				logger.Warnf("Pull cancelled; %d/%d packages attempted, will pack already-downloaded packages", i, len(filteredPackages))

				pullCancelled = true

				return nil
			}

			logger.Infof("[%d/%d] Processing package: %s", i+1, len(filteredPackages), pkg.name)

			if err := svc.pullSinglePackage(ctx, pkg); err != nil {
				if isContextErr(err) {
					logger.Warnf("Pull of package %s cancelled, will pack already-downloaded packages", pkg.name)

					pullCancelled = true

					return nil
				}

				return fmt.Errorf("pull package %s: %w", pkg.name, err)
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
	// last bit of packing finalizes for the packages that *did* download.
	postCtx := ctx
	if pullCancelled {
		postCtx = context.WithoutCancel(ctx)
	}

	err = logger.Process("Processing packages image indexes", func() error {
		for _, l := range svc.layout.AsList() {
			err = oci.SortIndexManifests(l)
			if err != nil {
				return fmt.Errorf("sorting index manifests of %s: %w", l, err)
			}
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("processing packages image indexes: %w", err)
	}

	// Apply channel aliases if needed (not for OnlyExtraImages mode)
	if !svc.options.OnlyExtraImages {
		for _, pkg := range filteredPackages {
			if err := svc.applyChannelAliases(pkg.name); err != nil {
				return fmt.Errorf("apply channel aliases for package %s: %w", pkg.name, err)
			}
		}
	}

	// Capture per-package manifest counts before packing: bundle.PackOCI deletes
	// every layout file as it tars it, so counting after the pack step would
	// read emptied layouts and report zero.
	svc.capturePulledImages(filteredPackages)

	// Pack each package into separate tar
	if err := svc.packPackages(postCtx, filteredPackages); err != nil {
		return err
	}

	return nil
}

// isContextErr reports whether err is one of the context cancellation errors,
// either directly or wrapped.
func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (svc *Service) pullSinglePackage(ctx context.Context, pkg packageData) error {
	downloadList := NewImageDownloadList(filepath.Join(svc.rootURL, internal.PackagesSegment, pkg.name))
	svc.packagesDownloadList.list[pkg.name] = downloadList

	channelVersions, err := svc.discoverChannelVersions(ctx, pkg.name, downloadList)
	if err != nil {
		return err
	}

	tags, err := svc.listTagsIfConstrained(ctx, pkg.name)
	if err != nil {
		return err
	}

	packageVersions := svc.options.Filter.Resolve(pkg.name, pkg.registryPath, channelVersions, tags)

	// Record the resolved versions for the summary. Happens before download, so
	// it is populated in dry-run too.
	stat := svc.packageStats[pkg.name]
	stat.versions = packageVersions
	svc.packageStats[pkg.name] = stat

	selection.PlanVersions(downloadList.Package, packageVersions, svc.options.OnlyExtraImages, func(version string) string { return svc.packageRef(pkg.name, version) })

	if svc.options.DryRun {
		download.PrintPlan(svc.userLogger, "Package '"+pkg.name+"'", downloadList.PackageVersionChannels, downloadList.Package)

		if len(packageVersions) > 0 {
			if svc.options.OnlyExtraImages {
				svc.userLogger.InfoLn("  (extra images discovery requires a real pull)")
			} else {
				svc.userLogger.InfoLn("  (version metadata, internal and extra images are resolved during transfer)")
			}
		}

		return nil
	}

	if !svc.options.OnlyExtraImages {
		if err := svc.pullPackageImages(ctx, pkg.name, downloadList); err != nil {
			return err
		}

		svc.pullVersionReleaseImages(ctx, pkg.name, packageVersions, downloadList)
		svc.pullInternalDigestImages(ctx, pkg.name, packageVersions, downloadList)
	}

	return svc.pullExtraImages(ctx, pkg.name, packageVersions, downloadList)
}

func (svc *Service) findExtraImages(ctx context.Context, name string, versions []string) (map[string][]download.ExtraImage, error) {
	d := download.ExtraDiscovery{
		GetImage:   svc.packagesService.Package(name).GetImage,
		Logger:     svc.userLogger,
		RetryDelay: svc.extraRetryDelay,
	}

	images, err := d.Find(ctx, name, svc.rootURL+"/"+internal.PackagesSegment+"/"+name+"/"+internal.PackagesExtraSegment, versions)
	if err != nil {
		return nil, fmt.Errorf("discover extra images for package %q: %w", name, err)
	}

	return images, nil
}
