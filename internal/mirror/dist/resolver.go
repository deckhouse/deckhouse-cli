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

	"github.com/Masterminds/semver/v3"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal"
)

// maxResolveDepth caps plugin dependency recursion, same as the install-time
// planner: deeper chains are a contract-authoring error, not a real graph.
const maxResolveDepth = 16

// PlatformSubject is the Reason.Subject of a ReasonPlatform edge - the plugin was
// pulled because the platform was mirrored, not because any module asked for it.
const PlatformSubject = "platform"

// PlatformPlugins ship with the Deckhouse platform rather than with a module, so
// mirroring the platform mirrors them too - unconditionally, with no module pairing
// and regardless of --include-plugin. Without them a bundle can install the platform
// but not operate it.
//
// The names match the built-in commands of the same name (see SystemPluginName and
// PackagePluginName in internal/plugins/cmd): a plugin takes the command over once
// installed, so the bundle must carry it.
var PlatformPlugins = []string{"package", "system"}

// resolver implements Resolver: for every bundled version of every mirrored
// module it picks the newest plugin version the bundle satisfies, resolves
// transitive mandatory plugin dependencies, and applies --include-plugin on
// top. Content problems (no compatible version, broken published contract)
// skip a plugin with a recorded reason; transport errors fail the whole
// resolution. An explicitly included plugin that cannot be resolved is an
// error, not a skip.
type resolver struct {
	catalog Catalog
	logger  *dkplog.Logger
}

// NewResolver creates a resolver over the given catalog.
func NewResolver(catalog Catalog, logger *dkplog.Logger) Resolver {
	return &resolver{catalog: catalog, logger: logger}
}

func (r *resolver) Resolve(ctx context.Context, in ResolveInput) (*Resolution, error) {
	st := &resolveState{
		catalog:  r.catalog,
		in:       in,
		bundle:   make(map[moduleName][]*semver.Version, len(in.Modules)),
		selected: make(selectionSet),
		warnings: newWarningLog(),
		logger:   r.logger,
	}

	for _, module := range in.Modules {
		st.bundle[module.Name] = module.Versions
	}

	// Platform plugins first: they are unconditional, so a later module- or
	// dependency-driven edge lands on an already-selected version as extra
	// provenance rather than selecting a second one.
	if len(in.PlatformVersions) > 0 {
		if err := st.resolvePlatform(ctx); err != nil {
			return nil, err
		}
	}

	if len(st.bundle) > 0 {
		if err := st.resolveAuto(ctx); err != nil {
			return nil, err
		}
	}

	if err := st.resolveExplicit(ctx); err != nil {
		return nil, err
	}

	return st.result(), nil
}

// resolveState is the working state of one Resolve call.
type resolveState struct {
	catalog Catalog
	in      ResolveInput
	// bundle maps a mirrored module to its bundled versions.
	bundle map[moduleName][]*semver.Version

	selected selectionSet
	skipped  []SkippedPlugin
	warnings *warningLog

	logger *dkplog.Logger
}

// selectionSet accumulates the resolution outcome: which versions of which
// plugins enter the bundle, with provenance on every version.
type selectionSet map[pluginName]map[versionTag]*SelectedVersion

// commit adds a plugin version to the set; when the version is already
// selected, only the provenance edge is appended.
func (s selectionSet) commit(name pluginName, version *semver.Version, contract *internal.Plugin, reason Reason) {
	byVersion, ok := s[name]
	if !ok {
		byVersion = make(map[versionTag]*SelectedVersion)
		s[name] = byVersion
	}

	tag := version.Original()

	sv, ok := byVersion[tag]
	if !ok {
		sv = &SelectedVersion{Version: version, Contract: contract}
		byVersion[tag] = sv
	}

	addReason(sv, reason)
}

// at returns the selection stored under exact (name, tag), nil if absent.
func (s selectionSet) at(name pluginName, tag versionTag) *SelectedVersion {
	return s[name][tag]
}

// version is at() keyed by a parsed version.
func (s selectionSet) version(name pluginName, version *semver.Version) *SelectedVersion {
	return s.at(name, version.Original())
}

// warningLog collects user-facing warnings in emission order, deduplicated.
type warningLog struct {
	seen     map[string]struct{}
	messages []string
}

func newWarningLog() *warningLog {
	return &warningLog{seen: make(map[string]struct{})}
}

func (w *warningLog) add(msg string) {
	if _, dup := w.seen[msg]; dup {
		return
	}

	w.seen[msg] = struct{}{}
	w.messages = append(w.messages, msg)
}
