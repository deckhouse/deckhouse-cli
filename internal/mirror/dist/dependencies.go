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
	pluginlayout "github.com/deckhouse/deckhouse-cli/internal/plugins/layout"
)

// resolveDeps resolves the contract's mandatory plugin dependencies into
// delta, recursively. A non-empty reject reason means the candidate that
// declared these dependencies must be passed over; an error is operational
// and fails the resolution. enforceGate tells whether a dependency failing
// the bundle gate rejects it (auto-selected chains) or only warns (chains of
// an explicitly included plugin - the user's choice wins there).
func (st *resolveState) resolveDeps(ctx context.Context, contract *internal.Plugin, delta *selectionDelta, visited map[pluginName]bool, path []string, depth int, enforceGate bool) (string, error) {
	if depth > maxResolveDepth {
		return fmt.Sprintf("dependency chain deeper than %d: %s", maxResolveDepth, strings.Join(path, " -> ")), nil
	}

	for _, req := range contract.Requirements.Plugins.Mandatory {
		reject, err := st.resolveDep(ctx, req, delta, visited, path, depth, enforceGate)
		if err != nil {
			return "", err
		}

		if reject == "" {
			continue
		}

		// A built-in d8 command of the same name satisfies the dependency by its
		// mere presence, so it can never block the bundle. Mirroring the real
		// plugin is still preferred - once installed it takes the command over,
		// and an air-gapped cluster has no other way to get it - so the pull is
		// attempted first and only its failure degrades to a note.
		if _, builtin := st.in.Builtins[req.Name]; builtin {
			st.warnings.add(fmt.Sprintf(
				"%s depends on %s, which was not mirrored (%s); the built-in d8 command satisfies it",
				path[len(path)-1], req.Name, reject))

			continue
		}

		return reject, nil
	}

	return "", nil
}

// resolveDep resolves one mandatory dependency: guard the name and the cycle,
// reuse an already-picked satisfying version, otherwise pick a fresh one. A
// non-empty return is the reason this dependency could not be satisfied from the
// registry; the caller decides whether that is fatal.
func (st *resolveState) resolveDep(ctx context.Context, req internal.PluginRequirement, delta *selectionDelta, visited map[pluginName]bool, path []string, depth int, enforceGate bool) (string, error) {
	// The dependency name comes from a published contract - external data with
	// no grammar of its own - and becomes a registry route and a filesystem path.
	if err := pluginlayout.ValidatePluginName(req.Name); err != nil {
		return fmt.Sprintf("dependency of %s: %v", path[len(path)-1], err), nil
	}

	if visited[req.Name] {
		return fmt.Sprintf("dependency cycle: %s -> %s", strings.Join(path, " -> "), req.Name), nil
	}

	var constraint *semver.Constraints

	if req.Constraint != "" {
		parsed, err := semver.NewConstraint(req.Constraint)
		if err != nil {
			return fmt.Sprintf("invalid constraint %q for dependency %q", req.Constraint, req.Name), nil
		}

		constraint = parsed
	}

	reason := Reason{Kind: ReasonDependency, Subject: path[len(path)-1], Constraint: req.Constraint}

	// Union-reuse: a version already picked for the bundle that satisfies this
	// constraint is shared instead of adding another one.
	if reused := st.findSatisfying(delta, req.Name, constraint); reused != "" {
		delta.reasons = append(delta.reasons, deltaReason{name: req.Name, version: reused, reason: reason})

		return "", nil
	}

	return st.resolveDepFresh(ctx, req, constraint, reason, delta, visited, path, depth, enforceGate)
}

// resolveDepFresh picks the newest version of one dependency that satisfies
// the constraint, passes the bundle gate, and resolves its own dependencies.
func (st *resolveState) resolveDepFresh(ctx context.Context, req internal.PluginRequirement, constraint *semver.Constraints, reason Reason, delta *selectionDelta, visited map[pluginName]bool, path []string, depth int, enforceGate bool) (string, error) {
	if st.in.NoCatalog {
		// Nothing to pick a version from: only a pinned version could have
		// satisfied this dependency, and none did.
		return fmt.Sprintf("dependency %q (constraint %q): no pinned version satisfies it; with --proxy-registry pin it explicitly: --include-plugin %s@=<version>", req.Name, req.Constraint, req.Name), nil
	}

	versions, err := st.catalog.PluginVersions(ctx, req.Name)
	if err != nil {
		if isUnavailable(err) {
			return fmt.Sprintf("dependency %q is not published in the plugins catalog", req.Name), nil
		}

		return "", fmt.Errorf("list plugin versions: %w", err)
	}

	var firstReject string

	for _, version := range versions {
		if constraint != nil && !constraint.Check(version) {
			continue
		}

		contract, err := st.catalog.Contract(ctx, req.Name, version)
		if err != nil {
			if errors.Is(err, ErrInvalidContract) {
				noteReject(&firstReject, version.Original()+": broken published contract")

				continue
			}

			return "", fmt.Errorf("read plugin contract: %w", err)
		}

		if why := st.bundleGate(contract, ""); why != "" {
			if enforceGate {
				noteReject(&firstReject, fmt.Sprintf("%s: %s", version.Original(), why))

				continue
			}

			st.warnings.add(fmt.Sprintf("dependency %s@%s of an explicitly included plugin: %s; the target cluster must provide it", req.Name, version.Original(), why))
		}

		childPath := append(append(make([]string, 0, len(path)+1), path...), req.Name+"@"+version.Original())

		mark := delta.checkpoint()
		visited[req.Name] = true

		why, err := st.resolveDeps(ctx, contract, delta, visited, childPath, depth+1, enforceGate)

		delete(visited, req.Name)

		if err != nil {
			return "", err
		}

		if why != "" {
			delta.rollback(mark)
			noteReject(&firstReject, fmt.Sprintf("%s: %s", version.Original(), why))

			continue
		}

		delta.adds = append(delta.adds, deltaAdd{name: req.Name, version: version, contract: contract, reason: reason})

		return "", nil
	}

	detail := "no published version satisfies it"
	if firstReject != "" {
		detail = firstReject
	}

	return fmt.Sprintf("dependency %q (constraint %q): %s", req.Name, req.Constraint, detail), nil
}

// selectionDelta accumulates tentative dependency picks while one candidate
// version is evaluated. It is committed only when the whole candidate
// resolves; checkpoints let a failed dependency branch roll back its own
// additions without touching sibling branches.
type selectionDelta struct {
	adds    []deltaAdd
	reasons []deltaReason
}

type deltaAdd struct {
	name     pluginName
	version  *semver.Version
	contract *internal.Plugin
	reason   Reason
}

type deltaReason struct {
	name    pluginName
	version versionTag
	reason  Reason
}

type deltaMark struct {
	adds    int
	reasons int
}

func (d *selectionDelta) checkpoint() deltaMark {
	return deltaMark{adds: len(d.adds), reasons: len(d.reasons)}
}

func (d *selectionDelta) rollback(m deltaMark) {
	d.adds = d.adds[:m.adds]
	d.reasons = d.reasons[:m.reasons]
}

func (st *resolveState) applyDelta(delta *selectionDelta) {
	for _, add := range delta.adds {
		st.selected.commit(add.name, add.version, add.contract, add.reason)
	}

	for _, dr := range delta.reasons {
		if sv := st.selected.at(dr.name, dr.version); sv != nil {
			addReason(sv, dr.reason)
		}
	}
}

// findSatisfying returns the newest already-picked version of the plugin
// (committed or pending in delta) that satisfies the constraint, "" if none.
func (st *resolveState) findSatisfying(delta *selectionDelta, name pluginName, constraint *semver.Constraints) versionTag {
	var best *semver.Version

	consider := func(v *semver.Version) {
		if constraint != nil && !constraint.Check(v) {
			return
		}

		if best == nil || v.GreaterThan(best) {
			best = v
		}
	}

	for _, sv := range st.selected[name] {
		consider(sv.Version)
	}

	for _, add := range delta.adds {
		if add.name == name {
			consider(add.version)
		}
	}

	if best == nil {
		return ""
	}

	return best.Original()
}
