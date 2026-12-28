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
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"

	dkpclient "github.com/deckhouse/deckhouse/pkg/registry/client"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/errmatch"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/requirements"
)

// result assembles the final Resolution: plugins sorted by name, versions
// newest first, plus co-installation advisories over the selected set.
func (st *resolveState) result() *Resolution {
	res := &Resolution{}

	// A plugin the auto path passed over but --include-plugin then selected is
	// in the bundle: reporting it as skipped too would contradict the summary
	// (the explicit path already warns about the unmet module requirement).
	for _, skip := range st.skipped {
		if len(st.selected[skip.Name]) > 0 {
			continue
		}

		res.Skipped = append(res.Skipped, skip)
	}

	names := make([]string, 0, len(st.selected))
	for name := range st.selected {
		names = append(names, name)
	}

	sort.Strings(names)

	for _, name := range names {
		byVersion := st.selected[name]

		versions := make([]SelectedVersion, 0, len(byVersion))
		for _, sv := range byVersion {
			versions = append(versions, *sv)
		}

		sort.Slice(versions, func(i, j int) bool { return versions[i].Version.GreaterThan(versions[j].Version) })

		res.Plugins = append(res.Plugins, PluginToMirror{Name: name, Versions: versions})
	}

	for _, plugin := range res.Plugins {
		for _, sv := range plugin.Versions {
			st.advisories(plugin.Name, sv)
		}
	}

	res.Warnings = st.warnings.messages

	return res
}

// advisories emits non-blocking warnings about conditional requirements the
// bundle cannot satisfy. Conditional requirements never gate mirroring (the
// module or plugin may simply not be enabled on the target cluster), but the
// operator should know about the co-installation hazard.
func (st *resolveState) advisories(name string, sv SelectedVersion) {
	for _, req := range sv.Contract.Requirements.Modules.Conditional {
		versions, inBundle := st.bundle[req.Name]
		if !inBundle || len(versions) == 0 || req.Constraint == "" {
			continue
		}

		if !anySatisfies(versions, req.Constraint) {
			st.warnings.add(fmt.Sprintf("plugin %s@%s: module %q is in the bundle, but no bundled version satisfies its conditional constraint %q",
				name, sv.Version.Original(), req.Name, req.Constraint))
		}
	}

	for _, req := range sv.Contract.Requirements.Plugins.Conditional {
		byVersion := st.selected[req.Name]
		if len(byVersion) == 0 || req.Constraint == "" {
			continue
		}

		satisfied := false

		for _, other := range byVersion {
			if anySatisfies([]*semver.Version{other.Version}, req.Constraint) {
				satisfied = true

				break
			}
		}

		if !satisfied {
			st.warnings.add(fmt.Sprintf("plugins %s@%s and %s cannot be installed together: no bundled version of %q satisfies the conditional constraint %q",
				name, sv.Version.Original(), req.Name, req.Name, req.Constraint))
		}
	}
}

func addReason(sv *SelectedVersion, reason Reason) {
	for _, existing := range sv.Reasons {
		if existing == reason {
			return
		}
	}

	sv.Reasons = append(sv.Reasons, reason)
}

// noteReject keeps the first (newest candidate's) rejection reason - the most
// useful one for the user, since newer versions are preferred.
func noteReject(dst *string, reason string) {
	if *dst == "" {
		*dst = reason
	}
}

// anySatisfies reports whether at least one version satisfies the constraint.
// An empty constraint is satisfied by anything; an unparseable one by nothing.
// Versions are normalized the same way install-time checks normalize them, so
// CI/build markers (e.g. "-dev") do not fail plain constraints.
func anySatisfies(versions []*semver.Version, constraintStr string) bool {
	if constraintStr == "" {
		return true
	}

	constraint, err := semver.NewConstraint(constraintStr)
	if err != nil {
		return false
	}

	for _, version := range versions {
		if constraint.Check(requirements.NormalizedForConstraint(version)) {
			return true
		}
	}

	return false
}

func formatVersions(versions []*semver.Version) string {
	parts := make([]string, 0, len(versions))
	for _, version := range versions {
		parts = append(parts, version.Original())
	}

	return strings.Join(parts, ", ")
}

// isNotPublished tells a missing repository or tag apart from other registry
// errors: absence is content information ("not published"), everything else
// is operational.
func isNotPublished(err error) bool {
	return errors.Is(err, dkpclient.ErrImageNotFound) || errmatch.IsRepoNotFound(err) || errmatch.IsImageNotFound(err)
}

// isUnavailable widens isNotPublished with access denial for the automatic
// selection: a token-auth registry refuses any path outside the identity's
// scope, published or not, and an optional plugin behind such a path is no
// different from an unpublished one. Explicit includes keep the strict
// check: the user asked for them by name, so a refusal must be reported.
func isUnavailable(err error) bool {
	return isNotPublished(err) || errmatch.IsAccessDenied(err)
}
