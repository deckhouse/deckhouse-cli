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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/flags"
	rppflags "github.com/deckhouse/deckhouse-cli/internal/rpp/flags"
)

func TestWithContractHelp(t *testing.T) {
	contract := &internal.Plugin{
		Name:        "p",
		Description: "does things",
		Flags:       []internal.Flag{{Name: "--my-feature-flag"}},
		Env:         []internal.EnvVar{{Name: "KUBECONFIG"}},
	}

	help := withContractHelp("does things", contract)

	assert.Contains(t, help, "does things")
	assert.Contains(t, help, "--my-feature-flag")
	assert.Contains(t, help, "Flags forwarded to the plugin:")
	assert.Contains(t, help, "Environment requested by the plugin:")
	assert.Contains(t, help, "KUBECONFIG (provided by d8)")
}

func TestWithContractHelpMarksUnprovidedEnv(t *testing.T) {
	contract := &internal.Plugin{
		Name: "p",
		Env:  []internal.EnvVar{{Name: "MODULE_CONFIG_INFO"}},
	}

	help := withContractHelp("desc", contract)
	assert.Contains(t, help, "MODULE_CONFIG_INFO (not provided by d8 yet")
}

func TestWithContractHelpNoFlagsOrEnv(t *testing.T) {
	help := withContractHelp("just a description", &internal.Plugin{Name: "p"})
	assert.Equal(t, "just a description", help, "no extra sections when the contract declares none")
}

func TestNewPluginCommandReturnsCommandWhenInstallRootFails(t *testing.T) {
	// Make EnsureInstallRoot fail with a non-permission error (a path component is a
	// regular file -> ENOTDIR), so no home fallback is attempted and the test is hermetic.
	tmp := t.TempDir()
	blocker := filepath.Join(tmp, "blocker")
	require.NoError(t, os.WriteFile(blocker, nil, 0o644))

	orig := flags.DeckhousePluginsDir
	flags.DeckhousePluginsDir = filepath.Join(blocker, "sub")
	t.Cleanup(func() { flags.DeckhousePluginsDir = orig })

	cmd := NewPluginCommand("system", "Operate system options", []string{"s"}, dkplog.NewNop())
	require.NotNil(t, cmd, "a failed install root must not yield a nil command (nil panics cobra.AddCommand)")
	assert.Equal(t, "system", cmd.Use)
}

func TestRegisterFallbackPreservesCommands(t *testing.T) {
	root := &cobra.Command{Use: "d8"}
	root.AddCommand(&cobra.Command{Use: "system", Aliases: []string{"s"}})
	for _, args := range [][]string{nil, {"system", "missing"}, {"s"}, {"help"}, {"completion"}, {"__complete"}, {"--version"}, {"../bad"}} {
		RegisterFallback(root, args, nil, nil, dkplog.NewNop())
		require.Len(t, root.Commands(), 1, "%v", args)
	}
}

func TestRegisterFallbackRunsInstalledPlugin(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "plugins", "my-tool", "current")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(`#!/bin/sh
printf '%s\n' "$@" > "$ARGS_FILE"
`), 0o755))
	output := filepath.Join(dir, "args")
	t.Setenv("ARGS_FILE", output)

	root := &cobra.Command{Use: "d8"}
	root.AddCommand(&cobra.Command{Use: "system"})
	args := []string{"my-tool", "run", "--help", "--foo", "a b", "--", "-x"}
	RegisterFallback(root, args, map[string]string{"my-tool": dir}, nil, dkplog.NewNop())
	root.SetArgs(args)
	require.NoError(t, root.Execute())
	got, err := os.ReadFile(output)
	require.NoError(t, err)
	assert.Equal(t, "run\n--help\n--foo\na b\n--\n-x\n", string(got))
}

func TestRegisterFallbackUnknownCommand(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/images/deckhouse-cli/plugins/sytem/tags", r.URL.Path)
		http.NotFound(w, r)
	}))
	defer srv.Close()

	dir, config := flags.DeckhousePluginsDir, flags.Kubeconfig
	endpoint, insecure := rppflags.Endpoint, rppflags.InsecureSkipTLSVerify
	t.Cleanup(func() {
		flags.DeckhousePluginsDir, flags.Kubeconfig = dir, config
		rppflags.Endpoint, rppflags.InsecureSkipTLSVerify = endpoint, insecure
	})
	flags.DeckhousePluginsDir = t.TempDir()
	flags.Kubeconfig = filepath.Join(flags.DeckhousePluginsDir, "config")
	rppflags.Endpoint, rppflags.InsecureSkipTLSVerify = srv.URL, true
	require.NoError(t, os.WriteFile(flags.Kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster: {server: https://localhost}
users:
- name: test
  user: {token: test}
contexts:
- name: test
  context: {cluster: test, user: test}
current-context: test
`), 0o600))

	root := &cobra.Command{Use: "d8", SilenceErrors: true, SilenceUsage: true}
	root.AddCommand(&cobra.Command{Use: "system", Run: func(*cobra.Command, []string) {}})
	args := []string{"sytem", "--custom"}
	RegisterFallback(root, args, nil, nil, dkplog.NewNop())
	root.SetArgs(args)
	err := root.Execute()
	require.ErrorContains(t, err, `unknown command "sytem" for "d8"`)
	assert.ErrorContains(t, err, "system")
}
