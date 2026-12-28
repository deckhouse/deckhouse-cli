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
	"fmt"
	"sort"

	"github.com/Masterminds/semver/v3"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/requirements"
)

// pairingGate checks one candidate contract against one bundled module
// version: the contract must integrate the module, the module version must
// satisfy the declared constraint, and the rest of the contract must be
// satisfiable by the bundle. Empty return means the gate passes.
func (st *resolveState) pairingGate(contract *internal.Plugin, module string, moduleVersion *semver.Version) string {
	declared, constraintStr := moduleConstraint(contract, module)
	if !declared {
		return fmt.Sprintf("does not integrate module %q", module)
	}

	if constraintStr != "" {
		constraint, err := semver.NewConstraint(constraintStr)
		if err != nil {
			return fmt.Sprintf("invalid constraint %q for module %q", constraintStr, module)
		}

		// Same normalization as install-time: CI/build markers on the module
		// version are stripped, so ">=1.0" matches "v1.2.3-dev".
		if !constraint.Check(requirements.NormalizedForConstraint(moduleVersion)) {
			return fmt.Sprintf("requires module %q %s", module, constraintStr)
		}
	}

	return st.bundleGate(contract, module)
}

// bundleGate checks the bundle-verifiable requirements of a contract, apart
// from the paired module (already checked by pairingGate; empty when there is
// no pairing). Kubernetes and noneOf requirements are cluster-side and are
// left to install-time validation. Empty return means the gate passes.
func (st *resolveState) bundleGate(contract *internal.Plugin, pairedModule string) string {
	for _, req := range contract.Requirements.Modules.Mandatory {
		if req.Name == pairedModule {
			continue
		}

		versions, inBundle := st.bundle[req.Name]
		if !inBundle || len(versions) == 0 {
			return fmt.Sprintf("requires module %q which is not in the bundle", req.Name)
		}

		if ok := anySatisfies(versions, req.Constraint); !ok {
			return fmt.Sprintf("requires module %q %s, bundle has %s", req.Name, req.Constraint, formatVersions(versions))
		}
	}

	// anyOf groups are checked in full even when they contain the paired
	// module: the pairing may have matched a weaker constraint from the
	// mandatory bucket, while the group's own member constraint is stricter.
	// When the pairing did satisfy the group's member, anyOfSatisfied is true
	// anyway (the paired version is one of the bundled ones).
	for _, group := range contract.Requirements.Modules.AnyOf {
		if !st.anyOfSatisfied(group) {
			return fmt.Sprintf("no module of group %q is in the bundle at a satisfying version", group.Name)
		}
	}

	if constraint := contract.Requirements.Deckhouse.Constraint; constraint != "" && len(st.in.PlatformVersions) > 0 {
		if ok := anySatisfies(st.in.PlatformVersions, constraint); !ok {
			return fmt.Sprintf("requires Deckhouse %q, bundle platform versions: %s", constraint, formatVersions(st.in.PlatformVersions))
		}
	}

	return ""
}

func (st *resolveState) anyOfSatisfied(group internal.ModuleGroup) bool {
	for _, member := range group.Modules {
		versions, inBundle := st.bundle[member.Name]
		if !inBundle || len(versions) == 0 {
			continue
		}

		if anySatisfies(versions, member.Constraint) {
			return true
		}
	}

	return false
}

// triggeringModules returns the mirrored modules the contract names in its
// mandatory or anyOf requirements - the modules this plugin exists for.
// Conditional mentions do not trigger: install never auto-installs on a
// conditional, so mirror does not auto-pull on one either.
func triggeringModules(contract *internal.Plugin, bundle map[string][]*semver.Version) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, 1)

	add := func(name string) {
		if len(bundle[name]) == 0 {
			return
		}

		if _, dup := seen[name]; dup {
			return
		}

		seen[name] = struct{}{}
		out = append(out, name)
	}

	for _, req := range contract.Requirements.Modules.Mandatory {
		add(req.Name)
	}

	for _, group := range contract.Requirements.Modules.AnyOf {
		for _, member := range group.Modules {
			add(member.Name)
		}
	}

	sort.Strings(out)

	return out
}

// moduleConstraint reports whether the contract declares the module (in
// mandatory or anyOf) and the constraint it declares for it.
func moduleConstraint(contract *internal.Plugin, module string) (bool, string) {
	for _, req := range contract.Requirements.Modules.Mandatory {
		if req.Name == module {
			return true, req.Constraint
		}
	}

	for _, group := range contract.Requirements.Modules.AnyOf {
		for _, member := range group.Modules {
			if member.Name == module {
				return true, member.Constraint
			}
		}
	}

	return false, ""
}
