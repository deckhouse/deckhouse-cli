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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SeedWorkspace imports only verified content-addressed blobs. Indexes and
// tags are rebuilt by the normal pull from current registry metadata.
func SeedWorkspace(ctx context.Context, source, work string) (int, error) {
	source, err := filepath.Abs(source)
	if err != nil {
		return 0, fmt.Errorf("resolve reuse directory: %w", err)
	}

	components, err := directoryComponents(source)
	if err != nil {
		return 0, err
	}

	count := 0

	for _, component := range components {
		if err := ctx.Err(); err != nil {
			return 0, err
		}

		err := filepath.WalkDir(component, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if err := ctx.Err(); err != nil {
				return err
			}

			if d.IsDir() && path == work {
				return filepath.SkipDir
			}

			if !d.Type().IsRegular() || len(d.Name()) != sha256.Size*2 {
				return nil
			}

			sumDir := filepath.Dir(path)

			blobs := filepath.Dir(sumDir)
			if filepath.Base(sumDir) != "sha256" || filepath.Base(blobs) != "blobs" {
				return nil
			}

			rel, err := filepath.Rel(component, filepath.Dir(blobs))
			if err != nil || !filepath.IsLocal(rel) {
				return fmt.Errorf("invalid blob path %q", path)
			}

			target, ok := workspaceLayout(filepath.Base(component), filepath.ToSlash(rel))
			if !ok {
				return nil
			}

			dst := filepath.Join(work, target, "blobs", "sha256", d.Name())
			// An interrupted attempt can leave a partial copy, or a hard
			// link to a blob that has since been damaged in the source.
			if _, err := os.Lstat(dst); err == nil {
				valid, err := verifyBlob(ctx, dst)
				if err != nil {
					return err
				}

				if valid {
					return nil
				}

				if err := os.Remove(dst); err != nil {
					return fmt.Errorf("discard invalid workspace blob: %w", err)
				}
			}

			valid, err := verifyBlob(ctx, path)
			if err != nil {
				return err
			}

			if !valid {
				return nil
			}

			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return fmt.Errorf("prepare blob directory: %w", err)
			}

			if err := stageFile(path, dst); err != nil {
				return fmt.Errorf("reuse blob %s: %w", path, err)
			}

			count++

			return nil
		})
		if err != nil {
			return 0, fmt.Errorf("scan %s: %w", component, err)
		}
	}

	return count, nil
}

// Reverse the registry prefixes applied when exporting the component.
func workspaceLayout(component, rel string) (string, bool) {
	switch component {
	case "platform.oci":
		return filepath.Join("platform", rel), true
	case "installer.oci":
		return filepath.Join("installer", rel), true
	case "package-versions.oci":
		suffix, ok := strings.CutPrefix(rel, "packages/")
		return filepath.Join("package-versions", suffix), ok
	case "security.oci", "deckhouse-cli.oci":
		return rel, true
	}

	switch {
	case strings.HasPrefix(component, "plugin-"):
		return strings.CutPrefix(rel, "deckhouse-cli/")
	case strings.HasPrefix(component, "module-"):
		return rel, strings.HasPrefix(rel, "modules/")
	case strings.HasPrefix(component, "package-"):
		return rel, strings.HasPrefix(rel, "packages/")
	}

	return "", false
}

func verifyBlob(ctx context.Context, path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, fmt.Errorf("open cached blob: %w", err)
	}
	defer f.Close()

	h := sha256.New()

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		_, err := io.CopyN(h, f, 4<<20)
		if err == io.EOF {
			break
		}

		if err != nil {
			return false, fmt.Errorf("hash cached blob: %w", err)
		}
	}

	return hex.EncodeToString(h.Sum(nil)) == filepath.Base(path), nil
}
