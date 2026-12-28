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
	"io"
	"os"
	"path/filepath"

	pkgerrors "github.com/pkg/errors"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive/chunked"
)

// Open opens a package archive by path, trying the path as a plain .tar
// first, then falling back to the chunked format.
func Open(pkgPath string) (io.ReadCloser, error) {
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
