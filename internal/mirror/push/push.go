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
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"
	client "github.com/deckhouse/deckhouse/pkg/registry"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci/upload"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	"github.com/deckhouse/deckhouse-cli/pkg"
)

const (
	dirPermissions = 0755
)

// Options contains configuration options for Service
type Options struct {
	// Packages is the list of tar/chunked package archive paths to push.
	Packages []string
	// WorkingDir is the temporary directory for unpacking bundles
	WorkingDir string
	// ModulesPathSuffix is the registry path suffix to push modules to,
	// relative to the target repo. Empty value keeps the default "modules".
	// Leading and trailing slashes are ignored.
	ModulesPathSuffix string
	// Edition is the edition the target repo ends with (see
	// SplitTargetEdition). With an edition, the client given to NewService
	// is the root above it: the installer and deckhouse-cli are pushed to that
	// root, where pull reads them from, and every other layout to
	// <root>/<edition>. NoEdition pushes everything under the client.
	Edition pkg.Edition
}

// Service handles pushing OCI layouts to registry.
// It treats the layout structure as the source of truth - the relative path of each layout
// becomes the registry segment directly. The one exception is a target that ends with an
// edition: the edition-independent installer/ and deckhouse-cli/ go to the root above it
// (see Options.Edition).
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
type Service struct {
	// client is the target repo, <root>/<edition> when the target ends with
	// an edition. Every edition-scoped layout is pushed under it.
	client client.Client
	// rootClient is the root above the edition, where the installer and
	// deckhouse-cli are pushed. Equals client when there is no edition.
	rootClient client.Client
	options    *Options
	pusher     *upload.Service
	logger     *dkplog.Logger
	userLogger *log.SLogger
}

// NewService creates a new Service. client is the target repo, or the
// root above it when options.Edition is set.
func NewService(
	client client.Client,
	options *Options,
	logger *dkplog.Logger,
	userLogger *log.SLogger,
) *Service {
	if options == nil {
		options = &Options{}
	}

	target := client
	if options.Edition != pkg.NoEdition {
		target = client.WithSegment(options.Edition.String())
	}

	return &Service{
		client:     target,
		rootClient: client,
		options:    options,
		pusher:     upload.NewService(logger, userLogger),
		logger:     logger,
		userLogger: userLogger,
	}
}

// Push uploads all OCI layouts from the bundle to the registry.
// It unpacks all packages into a unified directory and pushes each layout
// using its relative path as the registry segment.
//
// route maps layout paths and catalog indexes to the same repositories.
func (svc *Service) Push(ctx context.Context) (*Summary, error) {
	// The modules path is known up front, so it is on the summary even on error.
	summary := &Summary{ModulesPath: svc.modulesPathReport()}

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
