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

package workspace

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPullWorkDir(t *testing.T) {
	root, bundle := t.TempDir(), t.TempDir()
	open := func(source, dest string, reset bool) *PullDir {
		t.Helper()
		w, err := OpenPull(root, dest, source, false, reset)
		require.NoError(t, err)
		return w
	}
	w := open("source", bundle, false)
	require.True(t, filepath.IsAbs(w.path))
	partial := filepath.Join(w.path, "partial")
	require.NoError(t, os.WriteFile(partial, []byte("keep"), 0o600))

	old := time.Now().Add(-25 * time.Hour)
	require.NoError(t, os.Chtimes(w.lock, old, old))
	_, err := OpenPull(root, bundle, "source", false, true)
	require.ErrorContains(t, err, "pull lock")
	require.FileExists(t, w.lock)

	for _, other := range []*PullDir{open("another", bundle, true), open("source", t.TempDir(), true)} {
		require.NotEqual(t, w.path, other.path)
		require.NoError(t, other.Finish(true))
	}

	marker := filepath.Join(w.path, ownerFile)
	require.NoError(t, os.Chtimes(marker, old, old))
	require.NoError(t, w.Finish(false))
	require.NoFileExists(t, w.lock)

	resumed := open("source", bundle, false)
	require.Equal(t, w.path, resumed.path)
	require.FileExists(t, partial)
	require.NoError(t, resumed.Finish(false))
	require.NoError(t, os.Chtimes(marker, old, old))

	fresh := open("source", bundle, false)
	require.NoFileExists(t, partial)
	require.NoError(t, os.WriteFile(partial, nil, 0o600))
	require.NoError(t, fresh.Finish(false))

	reset := open("source", bundle, true)
	require.NoFileExists(t, partial)
	require.NoError(t, reset.Finish(true))
	require.NoDirExists(t, w.path)
	require.DirExists(t, root)
}

func TestPullWorkDirConflict(t *testing.T) {
	for _, kind := range []string{"directory", "file", "symlink", "nested link", "wrong marker", "marker link"} {
		t.Run(kind, func(t *testing.T) {
			root, bundle := t.TempDir(), t.TempDir()
			w, err := OpenPull(root, bundle, "source", false, false)
			require.NoError(t, err)
			require.NoError(t, w.Finish(kind == "directory" || kind == "file" || kind == "symlink"))
			keep := filepath.Join(bundle, "keep")
			require.NoError(t, os.WriteFile(keep, []byte("original"), 0o600))
			probe := w.path
			switch kind {
			case "file":
				err = os.WriteFile(probe, nil, 0o600)
			case "directory":
				err = os.Mkdir(probe, 0o700)
			case "symlink":
				err = os.Symlink(bundle, probe)
			case "nested link":
				probe = filepath.Join(w.path, "platform")
				err = os.Symlink(bundle, probe)
			case "wrong marker":
				probe = filepath.Join(w.path, ownerFile)
				err = os.WriteFile(probe, []byte("other"), 0o600)
			case "marker link":
				probe = filepath.Join(w.path, ownerFile)
				require.NoError(t, os.Rename(probe, keep+".marker"))
				err = os.Symlink(keep+".marker", probe)
			}
			require.NoError(t, err)
			for _, reset := range []bool{false, true} {
				_, err = OpenPull(root, bundle, "source", false, reset)
				require.Error(t, err)
				require.NoFileExists(t, w.lock)
				_, err = os.Lstat(probe)
				require.NoError(t, err)
				data, err := os.ReadFile(keep)
				require.NoError(t, err)
				require.Equal(t, "original", string(data))
			}
		})
	}
}
