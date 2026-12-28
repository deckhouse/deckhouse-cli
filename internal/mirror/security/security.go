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

package security

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"time"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	"github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/download"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// Options contains configuration options for the security service
type Options struct {
	// BundleDir is the directory to store the bundle
	BundleDir string
	// BundleChunkSize is the max size of bundle chunks in bytes (0 = no chunking)
	BundleChunkSize int64
	// Timeout is the timeout for the security access check
	Timeout time.Duration
	// DryRun previews the selection without writing a bundle. Metadata reads are allowed.
	DryRun bool
}

type Service struct {
	// securityService handles Deckhouse security registry operations
	securityService *registryservice.SecurityServices
	// layout manages the OCI image layouts for security components
	layout *ImageLayouts
	// downloadList manages the list of images to be downloaded
	downloadList *ImageDownloadList
	// pullerService handles the pulling of images
	pullerService *download.Service

	// options contains service configuration
	options *Options

	// available records whether security databases exist in the source
	// registry, as determined by securityDatabasesAvailable during
	// PullSecurity. It is false for editions without security databases
	// (e.g. CE, BE, SE) and feeds the end-of-pull summary.
	available bool

	// pulledDatabases caches how many of the security databases actually
	// received at least one image, captured before packing. The pack step
	// deletes every layout file as it tars it (see bundle.PackOCI), so the count
	// must be taken before packing, not in Stats() which runs afterwards.
	pulledDatabases int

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
	userLogger.Infof("Creating OCI Image Layouts for Security")

	if options == nil {
		options = &Options{}
	}

	// workingDir is the root where we create layouts
	// Layouts will be created at workingDir/security/trivy-db, etc.
	layout, err := createOCIImageLayoutsForSecurity(workingDir)
	if err != nil {
		//TODO: handle error
		userLogger.Warnf("Create OCI Image Layouts: %v", err)
	}

	return &Service{
		securityService: registryService.Security(),
		layout:          layout,
		// Security images live under the edition sub-tree (.../<edition>/security/...),
		// so the downloadList key prefix must include the edition segment to match the
		// repository scope served by registryService.Security().
		downloadList:  NewImageDownloadList(registryService.GetEditionRoot()),
		pullerService: download.NewService(logger, userLogger),
		options:       options,
		logger:        logger,
		userLogger:    userLogger,
	}
}

// PullSecurity pulls the security databases
// It validates access to the registry and pulls the security database images
func (svc *Service) PullSecurity(ctx context.Context) error {
	available, err := svc.securityDatabasesAvailable(ctx)
	if err != nil {
		return fmt.Errorf("check security databases availability: %w", err)
	}

	svc.available = available

	if !available {
		return nil
	}

	svc.downloadList.FillSecurityImages()

	if svc.options.DryRun {
		var sets []map[string]*download.ImageMeta
		for _, name := range slices.Sorted(maps.Keys(svc.downloadList.Security)) {
			sets = append(sets, svc.downloadList.Security[name])
		}

		download.PrintPlan(svc.userLogger, "Security database", sets...)

		return nil
	}

	if err := svc.pullSecurityDatabases(ctx); err != nil {
		return fmt.Errorf("pull security databases: %w", err)
	}

	return nil
}

// securityDatabasesAvailable checks if security database images exist in the source registry.
// Returns false for editions that do not include security databases (e.g. CE, BE, SE).
func (svc *Service) securityDatabasesAvailable(ctx context.Context) (bool, error) {
	svc.logger.Debug("Checking if security databases are available in registry")

	err := svc.securityService.Security(internal.SecurityTrivyDBSegment).CheckImageExists(ctx, "2")
	if errors.Is(err, client.ErrImageNotFound) {
		svc.userLogger.WarnLn("Security databases are not available in this edition, skipping")

		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to check security database tag %q in registry: %w", "2", err)
	}

	return true, nil
}

func (svc *Service) pullSecurityDatabases(ctx context.Context) error {
	logger := svc.userLogger

	err := logger.Process("Pull Security Databases", func() error {
		for securityName, imageSet := range svc.downloadList.Security {
			config := download.PullConfig{
				Name:             "Security Databases " + securityName,
				ImageSet:         imageSet,
				Layout:           svc.layout.Security[securityName],
				AllowMissingTags: true, // Allow missing security database images
				GetterService:    svc.securityService.Security(securityName),
			}

			err := svc.pullerService.PullImages(ctx, config)
			if err != nil {
				return fmt.Errorf("pull security database images: %w", err)
			}

			svc.userLogger.InfoLn()
		}

		return nil
	})
	if err != nil {
		return err
	}

	err = logger.Process("Processing security image indexes", func() error {
		for _, l := range svc.layout.AsList() {
			err = oci.SortIndexManifests(l)
			if err != nil {
				return fmt.Errorf("sorting index manifests of %s: %w", l, err)
			}
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("processing security image indexes: %w", err)
	}

	// Capture how many databases actually received images before packing:
	// bundle.PackOCI deletes every layout file as it tars it, so counting after the
	// pack step would read emptied layouts and report zero.
	svc.pulledDatabases = svc.countPulledDatabases()

	if err := logger.Process("Pack security images into security.tar", func() error {
		return archive.Bundle(ctx, svc.options.BundleDir, "security.tar", svc.options.BundleChunkSize, func(w io.Writer) error {
			dir := filepath.Join(svc.layout.workingDir, internal.SecuritySegment)
			return bundle.PackOCI(ctx, w, archive.Source{Dir: dir, Prefix: internal.SecuritySegment})
		})
	}); err != nil {
		return err
	}

	return nil
}

func createOCIImageLayoutsForSecurity(
	rootFolder string,
) (*ImageLayouts, error) {
	layouts := NewImageLayouts(rootFolder)

	mirrorTypes := []internal.MirrorType{
		internal.MirrorTypeSecurityTrivyDBSegment,
		internal.MirrorTypeSecurityTrivyBDUSegment,
		internal.MirrorTypeSecurityTrivyJavaDBSegment,
		internal.MirrorTypeSecurityTrivyChecksSegment,
	}

	for _, mtype := range mirrorTypes {
		err := layouts.setLayoutByMirrorType(rootFolder, mtype)
		if err != nil {
			return nil, fmt.Errorf("set layout by mirror type %v: %w", mtype, err)
		}
	}

	return layouts, nil
}
