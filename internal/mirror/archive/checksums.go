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

package archive

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/hashicorp/go-multierror"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive/gostsums"
)

func ComputeGOSTDigests(dir string) error {
	bundleDirContents, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("Read Deckhouse Kubernetes Platform distribution bundle: %w", err)
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		merr = &multierror.Error{}
	)

	appendErr := func(err error) {
		mu.Lock()
		defer mu.Unlock()

		merr = multierror.Append(merr, err)
	}

	for _, bundlePackage := range bundleDirContents {
		if ext := filepath.Ext(bundlePackage.Name()); ext != ".tar" && ext != ".chunk" {
			continue
		}

		wg.Go(func() {
			file, err := os.Open(filepath.Join(dir, bundlePackage.Name()))
			if err != nil {
				appendErr(fmt.Errorf("Read Deckhouse Kubernetes Platform distribution bundle: %w", err))
				return
			}

			defer func() { _ = file.Close() }()

			digest, err := gostsums.CalculateBlobGostDigest(file)
			if err != nil {
				appendErr(fmt.Errorf("Calculate digest: %w", err))
				return
			}

			if err = os.WriteFile(
				filepath.Join(dir, bundlePackage.Name())+".gostsum",
				[]byte(digest),
				0o644,
			); err != nil {
				appendErr(fmt.Errorf("Could not write digest to .gostsum file: %w", err))
			}
		})
	}

	wg.Wait()

	return merr.ErrorOrNil()
}
