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

	"github.com/stretchr/testify/require"
)

func TestPullWorkDirLifecycle(t *testing.T) {
	o := newOptions()

	o.useStub = true

	o.TempDir = t.TempDir()
	o.ImagesBundlePath = t.TempDir()
	o.NoModules = true
	o.NoPlatform = true
	o.NoInstaller = true
	o.NoPackages = true
	o.DoGOSTDigest = false

	run := func(ctx context.Context) *Puller {
		t.Helper()
		p := o.newPuller()
		require.NoError(t, p.Execute(ctx))
		return p
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := run(ctx).workingDir
	require.FileExists(t, filepath.Join(dir, ".d8-owner"))
	require.NoFileExists(t, dir+".lock")
	partial := filepath.Join(dir, "modules", "partial")
	require.NoError(t, os.MkdirAll(filepath.Dir(partial), 0o700))
	require.NoError(t, os.WriteFile(partial, []byte("image"), 0o600))

	o.DryRun = true
	o.NoPullResume = true
	dry := run(t.Context())
	require.NoDirExists(t, dry.workingDir)
	require.FileExists(t, partial)

	o.DryRun = false
	o.NoPullResume = false
	o.DoGOSTDigest = true
	// A directory in place of the digest makes the write fail even as root.
	require.NoError(t, os.Mkdir(filepath.Join(o.ImagesBundlePath, "security.tar.gostsum"), 0o700))
	failed := o.newPuller()
	require.ErrorContains(t, failed.Execute(t.Context()), "gostsum")
	require.Equal(t, dir, failed.workingDir)
	require.FileExists(t, partial)
	require.NoFileExists(t, dir+".lock")

	o.DoGOSTDigest = false
	require.Equal(t, dir, run(t.Context()).workingDir)
	require.NoDirExists(t, dir)
	require.DirExists(t, o.TempDir)
}
