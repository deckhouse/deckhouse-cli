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

package pull

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pullflags "github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull/flags"
)

func TestPullWorkDir(t *testing.T) {
	root, bundle := t.TempDir(), t.TempDir()
	open := func(source, dest string, reset bool) *pullWorkDir {
		t.Helper()
		w, err := openWorkDir(root, dest, source, false, reset)
		require.NoError(t, err)
		return w
	}
	w := open("source", bundle, false)
	require.True(t, filepath.IsAbs(w.path))
	partial := filepath.Join(w.path, "partial")
	require.NoError(t, os.WriteFile(partial, []byte("keep"), 0o600))

	old := time.Now().Add(-25 * time.Hour)
	require.NoError(t, os.Chtimes(w.lock, old, old))
	_, err := openWorkDir(root, bundle, "source", false, true)
	require.ErrorContains(t, err, "pull lock")
	require.FileExists(t, w.lock)

	for _, other := range []*pullWorkDir{open("another", bundle, true), open("source", t.TempDir(), true)} {
		require.NotEqual(t, w.path, other.path)
		require.NoError(t, other.finish(true))
	}

	marker := filepath.Join(w.path, ownerFile)
	require.NoError(t, os.Chtimes(marker, old, old))
	require.NoError(t, w.finish(false))
	require.NoFileExists(t, w.lock)

	resumed := open("source", bundle, false)
	require.Equal(t, w.path, resumed.path)
	require.FileExists(t, partial)
	require.NoError(t, resumed.finish(false))
	require.NoError(t, os.Chtimes(marker, old, old))

	fresh := open("source", bundle, false)
	require.NoFileExists(t, partial)
	require.NoError(t, os.WriteFile(partial, nil, 0o600))
	require.NoError(t, fresh.finish(false))

	reset := open("source", bundle, true)
	require.NoFileExists(t, partial)
	require.NoError(t, reset.finish(true))
	require.NoDirExists(t, w.path)
	require.DirExists(t, root)
}

func TestPullWorkDirConflict(t *testing.T) {
	for _, kind := range []string{"directory", "file", "symlink", "nested link", "wrong marker", "marker link"} {
		t.Run(kind, func(t *testing.T) {
			root, bundle := t.TempDir(), t.TempDir()
			w, err := openWorkDir(root, bundle, "source", false, false)
			require.NoError(t, err)
			require.NoError(t, w.finish(kind == "directory" || kind == "file" || kind == "symlink"))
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
				_, err = openWorkDir(root, bundle, "source", false, reset)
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

func TestPullWorkDirLifecycle(t *testing.T) {
	t.Setenv("STUB_REGISTRY_CLIENT", "true")
	defer saveFlagsAndRestore(t)()
	cmd := NewCommand()
	pullflags.TempDir = t.TempDir()
	pullflags.ImagesBundlePath = t.TempDir()
	pullflags.NoModules = true
	pullflags.NoPlatform = true
	pullflags.NoInstaller = true
	pullflags.NoPackages = true
	pullflags.DoGOSTDigest = false

	run := func(ctx context.Context) *Puller {
		t.Helper()
		p := NewPuller(cmd)
		require.NoError(t, p.Execute(ctx))
		return p
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := run(ctx).params.WorkingDir
	require.FileExists(t, filepath.Join(dir, ownerFile))
	require.NoFileExists(t, dir+".lock")
	partial := filepath.Join(dir, "modules", "partial")
	require.NoError(t, os.MkdirAll(filepath.Dir(partial), 0o700))
	require.NoError(t, os.WriteFile(partial, []byte("image"), 0o600))

	pullflags.DryRun = true
	pullflags.NoPullResume = true
	dry := run(t.Context())
	require.NoDirExists(t, dry.params.WorkingDir)
	require.FileExists(t, partial)

	pullflags.DryRun = false
	pullflags.NoPullResume = false
	pullflags.DoGOSTDigest = true
	// A directory in place of the digest makes the write fail even as root.
	require.NoError(t, os.Mkdir(filepath.Join(pullflags.ImagesBundlePath, "security.tar.gostsum"), 0o700))
	failed := NewPuller(cmd)
	require.ErrorContains(t, failed.Execute(t.Context()), "gostsum")
	require.Equal(t, dir, failed.params.WorkingDir)
	require.FileExists(t, partial)
	require.NoFileExists(t, dir+".lock")

	pullflags.DoGOSTDigest = false
	require.Equal(t, dir, run(t.Context()).params.WorkingDir)
	require.NoDirExists(t, dir)
	require.DirExists(t, pullflags.TempDir)
}
