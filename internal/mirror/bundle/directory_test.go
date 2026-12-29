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
	"os"
	"path/filepath"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
)

func TestDirectoryPackage(t *testing.T) {
	dir := t.TempDir()
	src := archive.Source{Dir: t.TempDir(), Prefix: "modules/code"}
	write := func(ctx context.Context) error {
		return WriteOCI(ctx, log.NewNop(), dir, "module-code.tar", 0, true, src)
	}
	desc := descriptorFor("stable", "ab")
	desc.MediaType = "application/vnd.oci.image.layer.v1.tar+gzip"
	blob := filepath.Join("blobs", "sha256", desc.Digest.Hex)
	require.NoError(t, os.MkdirAll(filepath.Join(src.Dir, filepath.Dir(blob)), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(src.Dir, blob), []byte("layer"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(src.Dir, "blobs", "sha256", "stale"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(src.Dir, "oci-layout"), []byte("{}"), 0o600))
	index := filepath.Join(src.Dir, indexFileName)
	writeIndexWithDescriptors(t, index, []v1.Descriptor{desc})
	require.NoError(t, write(t.Context()))
	pkg := filepath.Join(dir, "module-code.oci")
	layout := filepath.Join(pkg, src.Prefix)
	require.NoFileExists(t, filepath.Join(layout, "blobs", "sha256", "stale"))
	original, err := os.Stat(filepath.Join(src.Dir, blob))
	require.NoError(t, err)
	saved, err := os.Stat(filepath.Join(layout, blob))
	require.NoError(t, err)
	require.True(t, os.SameFile(original, saved))
	stats, err := CollectStats(dir)
	require.NoError(t, err)
	require.Len(t, stats.Files, 1)
	require.Equal(t, 4, stats.Files[0].DirectoryFiles)
	require.Greater(t, stats.TotalBytes, int64(5))

	// A failed retry keeps the original index and leaves no staging directory.
	require.NoError(t, os.WriteFile(index, []byte("broken"), 0o600))
	require.Error(t, write(t.Context()))
	require.Len(t, readOCIIndexFile(t, filepath.Join(layout, indexFileName)).Manifests, 1)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	writeIndexWithDescriptors(t, index, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, write(ctx), context.Canceled)
	require.FileExists(t, filepath.Join(layout, blob))
	require.NoError(t, write(t.Context()))
	require.NoFileExists(t, filepath.Join(layout, blob))
	require.NoError(t, os.Remove(filepath.Join(pkg, directoryMarker)))
	require.ErrorContains(t, write(t.Context()), "unmanaged")
	require.FileExists(t, filepath.Join(layout, indexFileName))
}
