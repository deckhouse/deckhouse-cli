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
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

// unpackAllPackages loads directory and tar packages into the unified directory.
// All packages are unpacked to the same root - the structure inside each tar
// should already have the correct paths.
func (svc *Service) unpackAllPackages(ctx context.Context, dirPath string) error {
	if len(svc.options.Packages) == 0 {
		return errors.New("no packages found to push")
	}

	packages := slices.Clone(svc.options.Packages)
	slices.Sort(packages)
	// Drop duplicate archive paths so the same package is not unpacked twice
	// (which would redo work and overwrite files in the unified directory).
	packages = slices.Compact(packages)

	svc.userLogger.Infof("Found %d packages to load", len(packages))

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
func (svc *Service) unpackPackage(ctx context.Context, dirPath, pkgPath, pkgName string) error {
	if bundle.IsDirectoryPackage(pkgPath) {
		return svc.userLogger.Process("Load "+pkgName, func() error { return bundle.ImportDirectory(ctx, pkgPath, dirPath) })
	}

	return svc.userLogger.Process("Unpack "+pkgName, func() error {
		pkg, err := archive.Open(pkgPath)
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
