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

package bundle

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/go-containerregistry/pkg/v1/layout"

	"github.com/deckhouse/deckhouse-cli/internal"
)

func MandatoryLayoutsForPlatform(platformPkgDir string) map[string]string {
	return map[string]string{
		"root layout":       platformPkgDir,
		"installers layout": filepath.Join(platformPkgDir, "install"),
	}
}

func MandatoryLayoutsForSecurityDatabase(securityDBPkgDir string) map[string]string {
	return map[string]string{
		"trivy database layout":      filepath.Join(securityDBPkgDir, "trivy-db"),
		"trivy bdu layout":           filepath.Join(securityDBPkgDir, "trivy-bdu"),
		"trivy java database layout": filepath.Join(securityDBPkgDir, "trivy-java-db"),
		"trivy checks layout":        filepath.Join(securityDBPkgDir, "trivy-checks"),
	}
}

func MandatoryLayoutsForModule(modulePkgDir string) map[string]string {
	return map[string]string{
		"module root layout":             modulePkgDir,
		"module release channels layout": filepath.Join(modulePkgDir, "release"),
	}
}

func MandatoryLayoutsForPackage(packagePkgDir string) map[string]string {
	return map[string]string{
		"package root layout":             packagePkgDir,
		"package version channels layout": filepath.Join(packagePkgDir, "version"),
	}
}

func ValidateUnpackedPackage(mandatoryLayouts map[string]string) error {
	for layoutDescription, fsPath := range mandatoryLayouts {
		l, err := layout.FromPath(fsPath)
		if err != nil {
			return fmt.Errorf("%s: %w", layoutDescription, err)
		}

		index, err := l.ImageIndex()
		if err != nil {
			return fmt.Errorf("%s image index: %w", layoutDescription, err)
		}

		_, err = index.IndexManifest()
		if err != nil {
			return fmt.Errorf("%s image index manifest: %w", layoutDescription, err)
		}
	}

	return nil
}

// Validate all layouts before packing any component. A missing oci-layout
// must not silently hide an index from the archive writer.
func validateComponent(ctx context.Context, dir string) error {
	roots, err := scanDirectory(ctx, dir)
	if err != nil {
		return err
	}

	if len(roots) == 0 {
		return fmt.Errorf("no active OCI layouts in %s", dir)
	}

	for description, root := range requiredLayouts(dir) {
		if !roots[root] {
			return fmt.Errorf("missing %s at %s", description, root)
		}
	}

	for root := range roots {
		if filepath.Base(dir) == "package-versions.oci" && (filepath.Base(root) != internal.PackagesVersionSegment || filepath.Dir(filepath.Dir(root)) != filepath.Join(dir, internal.PackagesSegment)) {
			return fmt.Errorf("unexpected package version layout %s", root)
		}

		if err := validateLayout(ctx, root); err != nil {
			return fmt.Errorf("OCI layout %s: %w", root, err)
		}
	}

	return nil
}

func requiredLayouts(dir string) map[string]string {
	name := strings.TrimSuffix(filepath.Base(dir), ".oci")
	switch {
	case name == "platform":
		layouts := MandatoryLayoutsForPlatform(dir)
		layouts["standalone installer layout"] = filepath.Join(dir, internal.InstallStandaloneSegment)
		layouts["release channel layout"] = filepath.Join(dir, internal.ReleaseChannelSegment)

		return layouts
	case name == "security":
		return MandatoryLayoutsForSecurityDatabase(filepath.Join(dir, internal.SecuritySegment))
	case name == "installer" || name == "deckhouse-cli":
		return map[string]string{name + " layout": filepath.Join(dir, name)}
	case strings.HasPrefix(name, "module-"):
		return MandatoryLayoutsForModule(filepath.Join(dir, internal.ModulesSegment, strings.TrimPrefix(name, "module-")))
	case name != "package-versions" && strings.HasPrefix(name, "package-"):
		return MandatoryLayoutsForPackage(filepath.Join(dir, internal.PackagesSegment, strings.TrimPrefix(name, "package-")))
	case strings.HasPrefix(name, "plugin-"):
		return map[string]string{"plugin layout": filepath.Join(dir, internal.D8CLISegment, internal.D8PluginsSegment, strings.TrimPrefix(name, "plugin-"))}
	}

	return nil
}

func validateLayout(ctx context.Context, root string) error {
	raw, err := os.ReadFile(filepath.Join(root, "oci-layout"))
	if err != nil {
		return fmt.Errorf("read oci-layout: %w", err)
	}

	var metadata struct {
		Version string `json:"imageLayoutVersion"`
	}
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return fmt.Errorf("parse oci-layout: %w", err)
	}

	if metadata.Version != "1.0.0" {
		return fmt.Errorf("unsupported imageLayoutVersion %q", metadata.Version)
	}

	index, err := readOCIIndex(filepath.Join(root, indexFileName))
	if err != nil {
		return err
	}

	if index.SchemaVersion != 2 {
		return fmt.Errorf("invalid index.json schemaVersion %d", index.SchemaVersion)
	}

	blobs, err := referencedBlobs(ctx, root, index.Manifests, true)
	if err != nil {
		return err
	}

	for path, size := range blobs {
		if err := ctx.Err(); err != nil {
			return err
		}

		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("inspect referenced blob: %w", err)
		}

		if !info.Mode().IsRegular() {
			return fmt.Errorf("expected regular blob %s", path)
		}

		if info.Size() != size {
			return fmt.Errorf("blob %s has size %d, expected %d", path, info.Size(), size)
		}
	}

	return nil
}
