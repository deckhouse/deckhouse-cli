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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDryRunFlagRegistered verifies --dry-run is properly registered as a cobra flag.
func TestDryRunFlagRegistered(t *testing.T) {

	flag := NewCommand().Flags().Lookup("dry-run")
	require.NotNil(t, flag, "--dry-run flag must be registered on pull command")
	assert.Equal(t, "false", flag.DefValue)
	assert.NotEmpty(t, flag.Usage)
}

// TestDryRunNoBundleOutput verifies that no files are written to the bundle dir in dry-run mode.
func TestDryRunNoBundleOutput(t *testing.T) {
	o := newOptions()

	o.useStub = true

	bundleDir := t.TempDir()
	tmpDir := t.TempDir()

	o.ImagesBundlePath = bundleDir
	o.TempDir = tmpDir
	o.SourceRegistryRepo = "registry.deckhouse.ru/deckhouse/ee"
	o.DeckhouseTag = "v1.69.0"
	o.InstallerTag = "latest"
	o.NoPlatform = false
	o.NoSecurityDB = false
	o.NoModules = false
	o.NoInstaller = false
	o.DryRun = true
	o.DoGOSTDigest = false
	o.NoPullResume = true
	o.SkipVexImages = true
	o.ModulesWhitelist = nil
	o.ModulesBlacklist = nil

	ctx := context.Background()

	puller := o.newPuller()
	err := puller.Execute(ctx)
	require.NoError(t, err)

	// No .tar or .chunk files must be written in bundle dir
	entries, err := os.ReadDir(bundleDir)
	require.NoError(t, err)
	for _, e := range entries {
		ext := filepath.Ext(e.Name())
		assert.NotEqual(t, ".tar", ext, "dry-run must not write .tar files, found: %s", e.Name())
		assert.NotEqual(t, ".chunk", ext, "dry-run must not write .chunk files, found: %s", e.Name())
		assert.NotEqual(t, ".gostsum", ext, "dry-run must not write .gostsum files, found: %s", e.Name())
	}
}

// TestDryRunNoBundleWithNoPlatform verifies dry-run with --no-platform does not write files.
func TestDryRunNoBundleWithNoPlatform(t *testing.T) {
	o := newOptions()

	o.useStub = true

	bundleDir := t.TempDir()
	tmpDir := t.TempDir()

	o.ImagesBundlePath = bundleDir
	o.TempDir = tmpDir
	o.SourceRegistryRepo = "registry.deckhouse.ru/deckhouse/ee"
	o.DeckhouseTag = "v1.69.0"
	o.InstallerTag = "latest"
	o.NoPlatform = true
	o.NoSecurityDB = true
	o.NoModules = false
	o.NoInstaller = true
	o.DryRun = true
	o.DoGOSTDigest = false
	o.NoPullResume = true
	o.SkipVexImages = true
	o.ModulesWhitelist = nil
	o.ModulesBlacklist = nil

	ctx := context.Background()

	puller := o.newPuller()
	err := puller.Execute(ctx)
	require.NoError(t, err)

	entries, err := os.ReadDir(bundleDir)
	require.NoError(t, err)
	for _, e := range entries {
		ext := filepath.Ext(e.Name())
		assert.NotEqual(t, ".tar", ext)
		assert.NotEqual(t, ".chunk", ext)
	}
}

// TestDryRunWithDeckhouseTag verifies dry-run works with a specific --deckhouse-tag.
func TestDryRunWithDeckhouseTag(t *testing.T) {
	o := newOptions()

	o.useStub = true

	bundleDir := t.TempDir()
	tmpDir := t.TempDir()

	o.ImagesBundlePath = bundleDir
	o.TempDir = tmpDir
	o.SourceRegistryRepo = "registry.deckhouse.ru/deckhouse/ee"
	o.DeckhouseTag = "v1.72.10"
	o.InstallerTag = "v1.72.10"
	o.NoPlatform = false
	o.NoSecurityDB = true
	o.NoModules = true
	o.NoInstaller = false
	o.DryRun = true
	o.DoGOSTDigest = false
	o.NoPullResume = true
	o.SkipVexImages = true

	ctx := context.Background()

	puller := o.newPuller()
	err := puller.Execute(ctx)
	require.NoError(t, err)

	// Bundle dir must remain empty
	entries, err := os.ReadDir(bundleDir)
	require.NoError(t, err)
	for _, e := range entries {
		ext := filepath.Ext(e.Name())
		assert.NotEqual(t, ".tar", ext)
	}
}

// TestDryRunExitsZeroOnSuccess verifies Execute returns nil in dry-run mode.
func TestDryRunExitsZeroOnSuccess(t *testing.T) {
	o := newOptions()

	o.useStub = true

	bundleDir := t.TempDir()
	tmpDir := t.TempDir()

	o.ImagesBundlePath = bundleDir
	o.TempDir = tmpDir
	o.SourceRegistryRepo = "registry.deckhouse.ru/deckhouse/ee"
	o.DeckhouseTag = "v1.69.0"
	o.InstallerTag = "latest"
	o.NoPlatform = false
	o.NoSecurityDB = false
	o.NoModules = false
	o.NoInstaller = false
	o.DryRun = true
	o.DoGOSTDigest = false
	o.NoPullResume = true
	o.SkipVexImages = true
	o.ModulesWhitelist = nil
	o.ModulesBlacklist = nil

	ctx := context.Background()

	puller := o.newPuller()
	err := puller.Execute(ctx)
	assert.NoError(t, err, "dry-run must exit with code 0 on success")
}
