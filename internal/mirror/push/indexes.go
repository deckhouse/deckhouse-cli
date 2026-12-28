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
	"os"
	"path/filepath"
	"slices"

	"github.com/google/go-containerregistry/pkg/v1/random"

	"github.com/deckhouse/deckhouse-cli/internal"
)

// createModulesIndex creates the modules index in the registry.
// This pushes a small random image for each module with tag = module name
// to deckhouse/modules repo, enabling module discovery via ListTags.
func (svc *Service) createModulesIndex(ctx context.Context, rootDir string, summary *Summary) error {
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
	modulesClient := svc.destinationClient(internal.ModulesSegment)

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
func (svc *Service) createPackagesIndex(ctx context.Context, rootDir string, summary *Summary) error {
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
	packagesClient := svc.destinationClient(internal.PackagesSegment)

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
func (svc *Service) createPluginsIndex(ctx context.Context, rootDir string, summary *Summary) error {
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

	pluginsClient := svc.destinationClient(internal.D8CLISegment + "/" + internal.D8PluginsSegment)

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
