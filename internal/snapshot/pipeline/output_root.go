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

package pipeline

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/snapshot/archive"
)

// ErrForeignOutputDir reports an output directory holding an entry a snapshot download never writes.
var ErrForeignOutputDir = errors.New("output directory holds an entry a snapshot download did not write")

// CheckOutputRoot rejects the entries of an output root unless every one of them is a name a
// snapshot download writes into its root, or file system and desktop metadata.
func CheckOutputRoot(dir string, entries []os.DirEntry) error {
	for _, entry := range entries {
		if !isOutputRootEntry(entry) {
			return fmt.Errorf("%w: %s contains %q", ErrForeignOutputDir, dir, entry.Name())
		}
	}

	return nil
}

var (
	outputRootDirs = map[string]bool{
		archive.ManifestsDirName:    true,
		archive.SnapshotsDirName:    true,
		archive.FsTarStagingDirName: true,
		archive.BlockChunksDirName:  true,
		archive.DataDirName:         true,
		archive.LostAndFoundDirName: true,
	}

	outputRootFiles = map[string]bool{
		archive.LockFileName: true,
		".DS_Store":          true,
		"Thumbs.db":          true,
		"desktop.ini":        true,
	}

	outputRootAtomicFiles = map[string]bool{
		archive.SnapshotYAMLName:       true,
		archive.NodeIdentityMarkerName: true,
		archive.FsTarName:              true,
		publicationTransactionName:     true,
		publicationReceiptName:         true,
	}
)

func isOutputRootEntry(entry os.DirEntry) bool {
	name := entry.Name()
	if entry.IsDir() {
		return outputRootDirs[name]
	}

	if outputRootFiles[name] {
		return true
	}

	name = strings.TrimSuffix(name, ".tmp")

	return outputRootAtomicFiles[name] || name == archive.DataBlockBase ||
		strings.HasPrefix(name, archive.DataBlockBase+".")
}
