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

package dist

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse-cli/internal"
	pluginlayout "github.com/deckhouse/deckhouse-cli/internal/plugins/layout"
)

// resolvePlatform selects the plugins that ship with the platform. It runs whenever
// the platform phase mirrored something, independently of whether any module was
// mirrored: these plugins belong to the platform itself.
//
// A platform plugin missing from the registry is a warning, not a failure. The
// platform mirrored fine, older registries predate these plugins, and failing the
// whole pull over one absent repository would be worse than an incomplete bundle the
// operator is told about.
func (st *resolveState) resolvePlatform(ctx context.Context) error {
	for _, name := range PlatformPlugins {
		if st.in.NoCatalog {
			// No version listing to select from (--proxy-registry). An exact
			// --include-plugin pin is the only way in.
			st.warnings.add(fmt.Sprintf(
				"plugin %s ships with the platform but cannot be selected without a version listing; pin it with --include-plugin %s@=<version>",
				name, name))

			continue
		}

		versions, err := st.catalog.PluginVersions(ctx, name)
		if err != nil {
			if isUnavailable(err) {
				st.warnings.add(fmt.Sprintf(
					"plugin %s ships with the platform but is not available in this registry; the bundle will not contain it", name))

				continue
			}

			return fmt.Errorf("list versions of platform plugin %q: %w", name, err)
		}

		if len(versions) == 0 {
			st.warnings.add(fmt.Sprintf(
				"plugin %s ships with the platform but has no published versions; the bundle will not contain it", name))

			continue
		}

		failure, err := st.selectForPlatform(ctx, name, versions)
		if err != nil {
			return err
		}

		if failure != "" {
			st.skipped = append(st.skipped, SkippedPlugin{Name: name, Reason: failure})
		}
	}

	return nil
}

// selectForPlatform picks the newest version of a platform plugin the bundle
// satisfies and commits it with its dependency closure. It mirrors
// selectForModuleVersion, except the gate is the bundle alone: a platform plugin is
// paired with no module, so there is no pairingGate to pass.
func (st *resolveState) selectForPlatform(ctx context.Context, name string, versions []*semver.Version) (string, error) {
	var firstReject string

	for _, candidate := range versions {
		contract, err := st.catalog.Contract(ctx, name, candidate)
		if err != nil {
			if errors.Is(err, ErrInvalidContract) {
				noteReject(&firstReject, candidate.Original()+": broken published contract")

				continue
			}

			return "", fmt.Errorf("read plugin contract: %w", err)
		}

		if why := st.bundleGate(contract, ""); why != "" {
			noteReject(&firstReject, fmt.Sprintf("%s: %s", candidate.Original(), why))

			continue
		}

		reason := Reason{Kind: ReasonPlatform, Subject: PlatformSubject}

		if sv := st.selected.version(name, candidate); sv != nil {
			addReason(sv, reason)

			return "", nil
		}

		delta := &selectionDelta{}

		why, err := st.resolveDeps(ctx, contract, delta,
			map[pluginName]bool{name: true}, []string{name + "@" + candidate.Original()}, 0, true)
		if err != nil {
			return "", err
		}

		if why != "" {
			noteReject(&firstReject, fmt.Sprintf("%s: %s", candidate.Original(), why))

			continue
		}

		st.selected.commit(name, candidate, contract, reason)
		st.applyDelta(delta)

		return "", nil
	}

	if firstReject == "" {
		firstReject = "no published versions"
	}

	return firstReject, nil
}

// resolveAuto selects plugins for the bundle's modules: every plugin in the
// catalog whose contract names a mirrored module is paired with each bundled
// version of that module.
func (st *resolveState) resolveAuto(ctx context.Context) error {
	names, err := st.catalog.PluginNames(ctx)
	if err != nil {
		if isUnavailable(err) {
			// The source registry has no plugins catalog (older registries,
			// self-hosted mirrors) or keeps it out of this identity's scope.
			// Nothing to auto-select; explicit includes still resolve
			// against their own repositories.
			st.logger.Debug("The registry has no plugins catalog or denies access to it, skipping plugin auto-selection")

			return nil
		}

		return fmt.Errorf("list plugins catalog: %w", err)
	}

	sort.Strings(names)

	for _, name := range names {
		// The catalog is registry data. A malformed entry cannot name a
		// published plugin, so it is dropped rather than failing the pull.
		if err := pluginlayout.ValidatePluginName(name); err != nil {
			st.logger.Debug(fmt.Sprintf("Skipping catalog entry: %v", err))

			continue
		}

		if err := st.resolveAutoPlugin(ctx, name); err != nil {
			return err
		}
	}

	return nil
}

func (st *resolveState) resolveAutoPlugin(ctx context.Context, name string) error {
	versions, err := st.catalog.PluginVersions(ctx, name)
	if err != nil {
		if isUnavailable(err) {
			// A name tag in the catalog index without a readable version
			// repo behind it.
			st.logger.Debug(fmt.Sprintf("Plugin %q is in the catalog index but has no accessible versions", name))

			return nil
		}

		return fmt.Errorf("list plugin versions: %w", err)
	}

	if len(versions) == 0 {
		return nil
	}

	// Relevance is judged by the newest readable contract: it is the plugin's
	// current self-description. Older contracts may reference abandoned
	// module integrations and must not resurrect them.
	top, err := st.newestReadableContract(ctx, name, versions)
	if err != nil {
		return err
	}

	if top == nil {
		// Every published version carries a broken contract - relevance
		// cannot be judged. Surface the broken publication to the operator.
		st.skipped = append(st.skipped, SkippedPlugin{Name: name, Reason: "no readable contract in any published version"})

		return nil
	}

	triggers := triggeringModules(top, st.bundle)
	if len(triggers) == 0 {
		return nil
	}

	var failures []string

	for _, module := range triggers {
		for _, moduleVersion := range st.bundle[module] {
			failure, err := st.selectForModuleVersion(ctx, name, versions, module, moduleVersion)
			if err != nil {
				return err
			}

			if failure != "" {
				failures = append(failures, fmt.Sprintf("for module %s %s: %s", module, moduleVersion.Original(), failure))
			}
		}
	}

	if len(failures) == 0 {
		return nil
	}

	detail := strings.Join(failures, "; ")

	// A plugin that still got some version into the bundle is not skipped:
	// the leftover per-module-version failures become advisories.
	if len(st.selected[name]) > 0 {
		st.warnings.add(fmt.Sprintf("plugin %s: %s", name, detail))

		return nil
	}

	st.skipped = append(st.skipped, SkippedPlugin{Name: name, Reason: detail})

	return nil
}

// newestReadableContract walks versions newest first and returns the first
// contract that decodes. Versions with broken published contracts are passed
// over; nil means no version has a readable contract.
func (st *resolveState) newestReadableContract(ctx context.Context, name string, versions []*semver.Version) (*internal.Plugin, error) {
	for _, version := range versions {
		contract, err := st.catalog.Contract(ctx, name, version)
		if err != nil {
			if errors.Is(err, ErrInvalidContract) {
				continue
			}

			return nil, fmt.Errorf("read plugin contract: %w", err)
		}

		return contract, nil
	}

	return nil, nil
}

// selectForModuleVersion picks the newest plugin version compatible with one
// bundled module version and commits it (with its dependency closure). An
// empty failure return means a version was selected; a non-empty one carries
// the newest candidate's rejection reason.
func (st *resolveState) selectForModuleVersion(ctx context.Context, name string, versions []*semver.Version, module string, moduleVersion *semver.Version) (string, error) {
	var firstReject string

	for _, candidate := range versions {
		contract, err := st.catalog.Contract(ctx, name, candidate)
		if err != nil {
			if errors.Is(err, ErrInvalidContract) {
				noteReject(&firstReject, candidate.Original()+": broken published contract")

				continue
			}

			return "", fmt.Errorf("read plugin contract: %w", err)
		}

		why := st.pairingGate(contract, module, moduleVersion)
		if why != "" {
			noteReject(&firstReject, fmt.Sprintf("%s: %s", candidate.Original(), why))

			continue
		}

		_, declaredConstraint := moduleConstraint(contract, module)
		reason := Reason{Kind: ReasonModule, Subject: module, Constraint: declaredConstraint}

		// The same version may win for several module versions: the first win
		// already resolved its dependencies, later wins only add provenance.
		if sv := st.selected.version(name, candidate); sv != nil {
			addReason(sv, reason)

			return "", nil
		}

		delta := &selectionDelta{}

		why, err = st.resolveDeps(ctx, contract, delta, map[pluginName]bool{name: true}, []string{name + "@" + candidate.Original()}, 0, true)
		if err != nil {
			return "", err
		}

		if why != "" {
			noteReject(&firstReject, fmt.Sprintf("%s: %s", candidate.Original(), why))

			continue
		}

		st.selected.commit(name, candidate, contract, reason)
		st.applyDelta(delta)

		return "", nil
	}

	if firstReject == "" {
		firstReject = "no published versions"
	}

	return firstReject, nil
}
