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
	"strings"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
	pluginlayout "github.com/deckhouse/deckhouse-cli/internal/plugins/layout"
)

// resolveExplicit applies --include-plugin entries on top of the module-driven
// selection. Failures here are the user's explicit request going unmet, so
// they are errors, not skips.
//
// Exact pins are all committed before any dependency is resolved: a
// dependency the user pinned is then reused by every other explicit plugin,
// whatever the name order.
func (st *resolveState) resolveExplicit(ctx context.Context) error {
	// Only a whitelist filter carries --include-plugin names; anything else
	// (including the empty filter, which is a blacklist) has none.
	if st.in.Filter == nil || !st.in.Filter.IsWhitelist() || st.in.Filter.Len() == 0 {
		return nil
	}

	names := st.in.Filter.ModuleNames()

	for _, name := range names {
		if err := pluginlayout.ValidatePluginName(name); err != nil {
			return fmt.Errorf("--include-plugin %s: %w", name, err)
		}
	}

	var pins []explicitPin

	for _, name := range names {
		constraint, _ := st.in.Filter.GetConstraint(name)

		// Exact tag pins bypass the stable-version list, so pre-releases stay
		// reachable - the mirror analog of `d8 plugins install --version`.
		for _, exact := range selection.ExactConstraintsOf(constraint) {
			pin, err := st.pinExplicitExact(ctx, name, exact.Tag())
			if err != nil {
				return err
			}

			pins = append(pins, pin)
		}
	}

	for _, pin := range pins {
		if err := st.resolvePinDeps(ctx, pin); err != nil {
			return err
		}
	}

	for _, name := range names {
		constraint, _ := st.in.Filter.GetConstraint(name)

		if err := st.resolveExplicitRanges(ctx, name, constraint); err != nil {
			return err
		}
	}

	return nil
}

// explicitPin is an exactly pinned --include-plugin entry, committed to the
// selection with its dependencies still to be resolved.
type explicitPin struct {
	name     pluginName
	tag      versionTag
	contract *internal.Plugin
}

// resolveExplicitRanges resolves the semver ranges of one --include-plugin
// entry (or "newest stable" for a bare name).
func (st *resolveState) resolveExplicitRanges(ctx context.Context, name string, constraint selection.VersionConstraint) error {
	subject := "--include-plugin " + name

	// Nothing ranged left when the pin was exact-only.
	ranges := selection.SemverConstraintsOf(constraint)
	if constraint != nil && len(ranges) == 0 {
		return nil
	}

	versions, err := st.catalog.PluginVersions(ctx, name)
	if err != nil {
		if isNotPublished(err) {
			return fmt.Errorf("--include-plugin %s: plugin is not published under deckhouse-cli/plugins", name)
		}

		return fmt.Errorf("list plugin versions: %w", err)
	}

	if constraint == nil {
		return st.selectExplicitRanged(ctx, name, versions, nil, subject)
	}

	// Every semver range the user declared must be met on its own: repeated
	// --include-plugin entries OR-combine into disjoint ranges, and one
	// picked version must not silently swallow another range.
	for _, sub := range ranges {
		if err := st.selectExplicitRanged(ctx, name, versions, sub, subject); err != nil {
			return err
		}
	}

	return nil
}

// selectExplicitRanged picks the newest version matching one semver range (or
// any version when sub is nil) whose contract is readable and dependencies
// resolve. Bundle-gate violations warn: the user's explicit choice wins, and
// modules are never auto-added for a plugin.
func (st *resolveState) selectExplicitRanged(ctx context.Context, name pluginName, versions []*semver.Version, sub *selection.SemanticVersionConstraint, subject string) error {
	var rejections []string

	for _, candidate := range versions {
		if sub != nil && !sub.Match(candidate) {
			continue
		}

		contract, err := st.catalog.Contract(ctx, name, candidate)
		if err != nil {
			if errors.Is(err, ErrInvalidContract) {
				rejections = append(rejections, candidate.Original()+": broken published contract")

				continue
			}

			return fmt.Errorf("read plugin contract: %w", err)
		}

		delta := &selectionDelta{}

		why, err := st.resolveDeps(ctx, contract, delta, map[pluginName]bool{name: true}, []string{name + "@" + candidate.Original()}, 0, false)
		if err != nil {
			return err
		}

		if why != "" {
			rejections = append(rejections, fmt.Sprintf("%s: %s", candidate.Original(), why))

			continue
		}

		st.selected.commit(name, candidate, contract, Reason{Kind: ReasonExplicit, Subject: subject})
		st.applyDelta(delta)

		if gateWarn := st.bundleGate(contract, ""); gateWarn != "" {
			st.warnings.add(fmt.Sprintf("plugin %s@%s (explicitly included): %s; the target cluster must provide it", name, candidate.Original(), gateWarn))
		}

		return nil
	}

	if len(rejections) == 0 {
		return fmt.Errorf("--include-plugin %s: no published version matches the requested constraint; pin an exact version with %s@=vX.Y.Z if it is a pre-release", name, name)
	}

	return fmt.Errorf("--include-plugin %s: no suitable version: %s", name, strings.Join(rejections, "; "))
}

// pinExplicitExact reads the contract of an exactly pinned version and
// commits the version to the selection. Dependencies are resolved later by
// resolvePinDeps, once every pin is in.
func (st *resolveState) pinExplicitExact(ctx context.Context, name, tag string) (explicitPin, error) {
	version, err := semver.NewVersion(tag)
	if err != nil {
		return explicitPin{}, fmt.Errorf("--include-plugin %s: %q is not a semver version tag", name, tag)
	}

	contract, err := st.catalog.Contract(ctx, name, version)
	if err != nil {
		if isNotPublished(err) {
			return explicitPin{}, fmt.Errorf("--include-plugin %s: version %s is not published", name, tag)
		}

		// Shipping an exactly pinned image whose requirements cannot be read
		// would break air-gapped installs silently, so this is fatal.
		return explicitPin{}, fmt.Errorf("--include-plugin %s: %w", name, err)
	}

	st.selected.commit(name, version, contract, Reason{Kind: ReasonExplicit, Subject: "--include-plugin " + name, Constraint: "=" + tag})

	return explicitPin{name: name, tag: tag, contract: contract}, nil
}

// resolvePinDeps resolves the mandatory plugin dependencies of one exact pin.
// Unmet dependencies are the user's explicit request going unmet: an error.
func (st *resolveState) resolvePinDeps(ctx context.Context, pin explicitPin) error {
	delta := &selectionDelta{}

	why, err := st.resolveDeps(ctx, pin.contract, delta, map[pluginName]bool{pin.name: true}, []string{pin.name + "@" + pin.tag}, 0, false)
	if err != nil {
		return err
	}

	if why != "" {
		return fmt.Errorf("--include-plugin %s@=%s: unresolved dependencies: %s", pin.name, pin.tag, why)
	}

	st.applyDelta(delta)

	if gateWarn := st.bundleGate(pin.contract, ""); gateWarn != "" {
		st.warnings.add(fmt.Sprintf("plugin %s@%s (explicitly included): %s; the target cluster must provide it", pin.name, pin.tag, gateWarn))
	}

	return nil
}
