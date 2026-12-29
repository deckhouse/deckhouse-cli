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

package plugins

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	pkgerrors "github.com/pkg/errors"

	"github.com/deckhouse/deckhouse-cli/internal/plugins/layout"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

// UpdateAll updates every installed plugin to its newest cluster-compatible
// version within the current major. A per-plugin failure does not stop the
// others; the failures are reported together in the returned error.
//
// opts are forwarded to every plugin's install, so only options that make sense
// applied uniformly belong here - the command layer rejects the rest (an exact
// --version or a --use-major pin cannot mean anything across a whole set).
func (m *Manager) UpdateAll(ctx context.Context, opts ...InstallOption) error {
	plugins, err := m.InstalledPluginNames()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to read plugins directory: %w", err)
	}

	// A non-root install lives in the home fallback (~/.deckhouse-cli), so this
	// update must look there too when the configured root has nothing - otherwise
	// `d8 dist plugins install --all` would be a silent no-op for that install.
	if !m.directoryExplicit && len(plugins) == 0 && m.switchToFallbackRoot() {
		if plugins, err = m.InstalledPluginNames(); err != nil {
			return fmt.Errorf("failed to read plugins directory: %w", err)
		}
	}

	// Keep going on a per-plugin failure so one plugin (e.g. one gated by an
	// unreachable cluster requirement) does not block updating the rest;
	// report the failures together at the end.
	var failed []string

	for _, plugin := range plugins {
		if err := m.InstallPlugin(ctx, plugin, opts...); err != nil {
			// Render a child HelpfulError in full so the per-plugin failure keeps
			// its cause/solution detail instead of flattening to one line.
			var he *diagnostic.HelpfulError
			if errors.As(err, &he) {
				fmt.Printf("✗ %s:\n%s", plugin, he.Format())
			} else {
				fmt.Printf("✗ %s: %v\n", plugin, err)
			}

			failed = append(failed, plugin)
		}
	}

	if len(failed) > 0 {
		return fmt.Errorf("failed to update %d plugin(s): %s", len(failed), strings.Join(failed, ", "))
	}

	return nil
}

// switchToFallbackRoot retargets m to the home fallback root (~/.deckhouse-cli)
// when it differs from the configured root and actually holds an install.
// Reports whether the switch happened.
func (m *Manager) switchToFallbackRoot() bool {
	fallback, err := layout.HomeFallbackPath()
	if err != nil {
		return false
	}

	if fallback == m.pluginDirectory || !layout.RootHasInstall(fallback) {
		return false
	}

	m.pluginDirectory = fallback

	return true
}

// InstalledPluginNames returns the plugins that are actually installed under the
// plugins root - a directory with a `current` symlink. A leftover directory from a
// failed install has no symlink and is excluded, so it cannot become an install
// target for a plugin the user never had.
func (m *Manager) InstalledPluginNames() ([]string, error) {
	names, err := layout.InstalledNames(m.pluginDirectory)
	return names, pkgerrors.WithMessage(err, "list installed plugins")
}
