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

package pluginscmd

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/plugins/flags"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/layout"
	rppflags "github.com/deckhouse/deckhouse-cli/internal/rpp/flags"
)

// minimalKubeconfig allows client setup without a real cluster.
const minimalKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: test
  context:
    cluster: test
    user: test
current-context: test
users:
- name: test
  user:
    token: test-token
`

func TestPluginsDirFlagIsHonored(t *testing.T) {
	// The command object captures the plugins dir at REGISTRATION time; the
	// --plugins-dir flag is parsed later and must still take effect.
	//
	// Use a local endpoint. Catalog failure must leave local listing usable.
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, []byte(minimalKubeconfig), 0o600))

	prevDir, prevKube, prevEndpoint := flags.DeckhousePluginsDir, flags.Kubeconfig, rppflags.Endpoint
	t.Cleanup(func() {
		flags.DeckhousePluginsDir, flags.Kubeconfig, rppflags.Endpoint = prevDir, prevKube, prevEndpoint
	})
	flags.Kubeconfig = kubeconfig
	rppflags.Endpoint = "https://127.0.0.1:4219"

	dir := t.TempDir() + "/custom-root"

	cmd := NewCommand(dkplog.NewNop(), nil)
	cmd.SetContext(context.Background())
	cmd.SetArgs([]string{"list", "--plugins-dir", dir})
	cmd.SetOut(io.Discard)

	require.NoError(t, cmd.Execute())

	_, err := os.Stat(layout.PluginsRoot(dir))
	require.NoError(t, err, "the install root must be created under the --plugins-dir value, not the default")
}

func TestRemoveWithoutKubeconfig(t *testing.T) {
	oldDir, oldConfig := flags.DeckhousePluginsDir, flags.Kubeconfig
	t.Cleanup(func() { flags.DeckhousePluginsDir, flags.Kubeconfig = oldDir, oldConfig })
	dir := t.TempDir()
	flags.Kubeconfig = filepath.Join(dir, "missing")
	for _, name := range []string{"one", "two"} {
		require.NoError(t, os.MkdirAll(layout.PluginDir(dir, name), 0755))
	}
	for _, target := range []string{"one", "all"} {
		cmd := NewCommand(dkplog.NewNop(), nil)
		cmd.SetArgs([]string{"remove", target, "--plugins-dir", dir})
		require.NoError(t, cmd.Execute())
		require.NoDirExists(t, layout.PluginDir(dir, "one"))
		if target == "one" {
			require.DirExists(t, layout.PluginDir(dir, "two"))
		}
	}
	require.NoDirExists(t, layout.PluginDir(dir, "two"))
}

func TestInstallAllExplicitEmptyRoot(t *testing.T) {
	oldDir, oldConfig, oldEndpoint := flags.DeckhousePluginsDir, flags.Kubeconfig, rppflags.Endpoint
	t.Cleanup(func() {
		flags.DeckhousePluginsDir, flags.Kubeconfig, rppflags.Endpoint = oldDir, oldConfig, oldEndpoint
	})
	t.Setenv("HOME", t.TempDir())
	flags.Kubeconfig = filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(flags.Kubeconfig, []byte(minimalKubeconfig), 0600))
	rppflags.Endpoint = "https://127.0.0.1:1"
	home, err := layout.HomeFallbackPath()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.PluginDir(home, "local"), 0755))
	link := layout.CurrentLinkPath(home, "local")
	require.NoError(t, os.Symlink("v1/local", link))
	for _, source := range []string{"env", "flag", "both"} {
		dir := t.TempDir()
		args := []string{"install", "--all"}
		t.Setenv(flags.EnvPluginsDir, dir)
		if source != "env" {
			t.Setenv(flags.EnvPluginsDir, "")
			if source == "both" {
				t.Setenv(flags.EnvPluginsDir, home)
			}
			args = append(args, "--plugins-dir", dir)
		}
		cmd := NewCommand(dkplog.NewNop(), nil)
		cmd.SetArgs(args)
		require.NoError(t, cmd.Execute())
		require.DirExists(t, layout.PluginsRoot(dir))
		target, err := os.Readlink(link)
		require.NoError(t, err)
		require.Equal(t, "v1/local", target)
	}
}
