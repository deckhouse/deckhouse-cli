/*
Copyright 2026 Flant JSC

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

package bundle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
)

// PackDirectory converts a published bundle or one of its components back
// to the same archive format as pull. Registry prefixes are already on disk.
func PackDirectory(ctx context.Context, logger *log.SLogger, source, output string, chunkSize int64) error {
	// Resolve "." before deriving the archive name for a single component.
	source, err := filepath.Abs(source)
	if err != nil {
		return fmt.Errorf("resolve source directory: %w", err)
	}

	components, err := directoryComponents(source)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(output, 0o755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}

	entries, err := os.ReadDir(output)
	if err != nil {
		return fmt.Errorf("read output directory: %w", err)
	}

	if len(entries) != 0 && (len(entries) != 1 || !entries[0].IsDir() || entries[0].Name() != ".tmp") {
		return fmt.Errorf("output directory %q is not empty", output)
	}

	for _, component := range components {
		logger.Infof("Validate OCI layouts in %s", component)

		if err := validateComponent(ctx, component); err != nil {
			return fmt.Errorf("validate %s: %w", component, err)
		}
	}

	for _, component := range components {
		name := strings.TrimSuffix(filepath.Base(component), ".oci") + ".tar"
		if err := WriteOCI(ctx, logger, output, name, chunkSize, false, archive.Source{Dir: component}); err != nil {
			return err
		}
	}

	// Discovery-mode pulls also include a release manifest outside the archives.
	if IsDirectoryPackage(source) {
		return nil
	}

	return copyReleaseManifest(source, output)
}

func copyReleaseManifest(source, output string) error {
	const manifest = "deckhousereleases.yaml"

	path := filepath.Join(source, manifest)

	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("inspect release manifest: %w", err)
	}

	if !info.Mode().IsRegular() {
		return fmt.Errorf("expected regular file %s", path)
	}

	if err := copyFile(path, filepath.Join(output, manifest)); err != nil {
		return fmt.Errorf("copy release manifest: %w", err)
	}

	return nil
}

func directoryComponents(source string) ([]string, error) {
	if IsDirectoryPackage(source) {
		return []string{source}, nil
	}

	entries, err := os.ReadDir(source)
	if err != nil {
		return nil, fmt.Errorf("read source directory: %w", err)
	}

	var components []string

	for _, entry := range entries {
		if !entry.IsDir() || filepath.Ext(entry.Name()) != ".oci" {
			continue
		}

		path := filepath.Join(source, entry.Name())
		if !IsDirectoryPackage(path) {
			return nil, fmt.Errorf("missing %s marker in %s", directoryMarker, path)
		}

		components = append(components, path)
	}

	if len(components) == 0 {
		return nil, fmt.Errorf("no .oci components from mirror pull --no-tar found in %q", source)
	}

	return components, nil
}
