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

package plugins

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Masterminds/semver/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/requirements"
	"github.com/deckhouse/deckhouse-cli/internal/rpp"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

func envValue(env []string, key string) (string, bool) {
	for _, kv := range env {
		if name, val, ok := strings.Cut(kv, "="); ok && name == key {
			return val, true
		}
	}

	return "", false
}

func TestPluginRunEnvInjectsRequestedVars(t *testing.T) {
	m := testManager()
	contract := &internal.Plugin{
		Name: "p",
		Env: []internal.EnvVar{
			{Name: "KUBECONFIG"},
			{Name: "PLUGINS_CALLER"},
			{Name: "MODULE_CONFIG_INFO"}, // deferred - must not crash, not injected
		},
	}

	env := m.pluginRunEnv(contract)

	kubeconfig, ok := envValue(env, "KUBECONFIG")
	assert.True(t, ok, "KUBECONFIG is injected when requested")
	assert.NotEmpty(t, kubeconfig)

	caller, ok := envValue(env, "PLUGINS_CALLER")
	assert.True(t, ok, "PLUGINS_CALLER is injected when requested")
	assert.NotEmpty(t, caller, "PLUGINS_CALLER points at the d8 executable")

	_, ok = envValue(env, "MODULE_CONFIG_INFO")
	assert.False(t, ok, "MODULE_CONFIG_INFO is deferred, not injected")
}

func TestPluginRunEnvNilContractIsInherited(t *testing.T) {
	m := testManager()
	env := m.pluginRunEnv(nil)
	assert.NotEmpty(t, env, "a nil contract yields the inherited environment")
}

func TestPluginRunEnvOnlyRequestedVars(t *testing.T) {
	m := testManager()
	// A contract that requests nothing must not inject PLUGINS_CALLER/KUBECONFIG.
	env := m.pluginRunEnv(&internal.Plugin{Name: "p"})
	_, ok := envValue(env, "PLUGINS_CALLER")
	assert.False(t, ok, "PLUGINS_CALLER is injected only when the contract requests it")
}

func TestIsLocalPluginInvocation(t *testing.T) {
	for _, args := range [][]string{
		{"--help"}, {"-h"}, {"--version"}, {"-v"}, {"help"}, {"completion", "bash"}, {"__complete"},
		// `--help` after a subcommand is still a help query.
		{"server", "--help"}, {"status", "-h"},
	} {
		assert.True(t, isLocalPluginInvocation(args), "%v is local", args)
	}

	for _, args := range [][]string{
		{}, {"secret", "put"},
		// past a literal `--` a help token is plugin payload, not a flag.
		{"run", "--", "--help"},
	} {
		assert.False(t, isLocalPluginInvocation(args), "%v needs the gate", args)
	}
}

func TestEnsurePluginRequirementsNoRequirements(t *testing.T) {
	m := testManager()
	m.pluginDirectory = t.TempDir()

	// A contract with no cluster/plugin requirements passes without cluster access.
	require.NoError(t, m.ensurePluginRequirements(context.Background(), &internal.Plugin{Name: "p"}))
}

func TestEnsurePluginRequirementsBlocksOnViolation(t *testing.T) {
	m := testManager()
	m.pluginDirectory = t.TempDir()
	m.clusterStateCache = &requirements.ClusterState{Kubernetes: semver.MustParse("v1.28.3")}

	contract := &internal.Plugin{
		Name:         "p",
		Requirements: internal.Requirements{Kubernetes: internal.KubernetesRequirement{Constraint: ">= 1.30"}},
	}

	err := m.ensurePluginRequirements(context.Background(), contract)
	require.Error(t, err, "an unsatisfied Kubernetes requirement blocks the run")
	assert.Contains(t, err.Error(), "1.30")
}

func TestEnsurePluginRequirementsReportsMissingDependency(t *testing.T) {
	m := testManager()
	m.pluginDirectory = t.TempDir()

	contract := &internal.Plugin{
		Name: "p",
		Requirements: internal.Requirements{
			Plugins: internal.PluginRequirementsGroup{
				Mandatory: []internal.PluginRequirement{{Name: "delivery", Constraint: ">= 1.0.0"}},
			},
		},
	}

	err := m.ensurePluginRequirements(context.Background(), contract)
	require.Error(t, err, "a missing mandatory plugin dependency blocks the run")

	var he *diagnostic.HelpfulError
	require.ErrorAs(t, err, &he)

	_, ok := findSuggestion(he, "delivery is not installed")
	assert.True(t, ok, "the run-time gate names the missing dependency")
}

func TestEnsurePluginRequirementsPassesWhenSatisfied(t *testing.T) {
	m := testManager()
	m.pluginDirectory = t.TempDir()
	m.clusterStateCache = &requirements.ClusterState{Kubernetes: semver.MustParse("v1.31.0")}

	contract := &internal.Plugin{
		Name:         "p",
		Requirements: internal.Requirements{Kubernetes: internal.KubernetesRequirement{Constraint: ">= 1.30"}},
	}

	assert.NoError(t, m.ensurePluginRequirements(context.Background(), contract))
}

func TestRunInstalledFetchesOnceAndRuns(t *testing.T) {
	m := testManager()
	m.pluginDirectory = t.TempDir()
	output := filepath.Join(m.pluginDirectory, "output")
	t.Setenv("PLUGIN_OUTPUT", output)
	src := &fakeInstallSource{
		tags:     []string{"v1.0.0"},
		contract: &internal.Plugin{Name: "my-tool", Version: "v1.0.0"},
		extract: func(dest string) error {
			return os.WriteFile(dest, []byte(`#!/bin/sh
if [ "$1" = "--version" ]; then echo v1.0.0; else echo "$1" >> "$PLUGIN_OUTPUT"; fi
`), 0o755)
		},
	}
	m.service = src
	require.NoError(t, m.RunInstalled(context.Background(), "my-tool", []string{"first"}))
	m = &Manager{pluginDirectory: m.pluginDirectory, logger: m.logger}
	require.NoError(t, m.RunInstalled(context.Background(), "my-tool", []string{"second"}))
	assert.Equal(t, []string{"my-tool"}, src.listedTags)
	got, err := os.ReadFile(output)
	require.NoError(t, err)
	assert.Equal(t, "first\nsecond\n", string(got))
}

type lookupFailure struct {
	fakeInstallSource
	err error
}

func (s lookupFailure) ListPluginTags(context.Context, string) ([]string, error) {
	return nil, s.err
}

func TestRunInstalledLookupErrors(t *testing.T) {
	for _, tc := range []struct{ lookup, want error }{
		{nil, ErrPluginNotFound},
		{rpp.ErrNotFound, ErrPluginNotFound},
		{rpp.ErrForbidden, rpp.ErrForbidden},
	} {
		m := testManager()
		m.pluginDirectory = t.TempDir()
		m.service = &lookupFailure{err: tc.lookup}
		require.ErrorIs(t, m.RunInstalled(context.Background(), "my-tool", nil), tc.want)
	}
}
