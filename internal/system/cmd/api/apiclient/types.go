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

package apiclient

// RequirementsDump is the answer of GET /api/v1/requirements/dump: the values hooks
// store for the release requirement checks, keyed by requirement.
type RequirementsDump map[string]any

// GlobalModule holds the global hook data in the private package response.
type GlobalModule struct {
	Info *GlobalInfo `json:"info"`
}

type GlobalInfo struct {
	Name    string          `json:"name"`
	Path    string          `json:"path"`
	Values  map[string]any  `json:"values,omitempty"`
	Hooks   []string        `json:"hooks,omitempty"`
	Dynamic map[string]bool `json:"dynamic,omitempty"`
}

// Snapshots is the answer of GET /api/v1/packages/snapshots/{name}: a hook name to
// its Kubernetes bindings. A hook without Kubernetes bindings maps to null.
type Snapshots map[string]map[string]BindingSnapshot

// BindingSnapshot is what a Kubernetes binding of a hook currently holds.
type BindingSnapshot struct {
	Snapshot   []SnapshotObject   `json:"snapshot"`
	Operations SnapshotOperations `json:"operations"`
}

// SnapshotObject is one object of a binding snapshot. Object is missing when the
// binding keeps only filter results in memory; FilterResult is missing when the
// binding has no jqFilter.
type SnapshotObject struct {
	Object       map[string]any `json:"object,omitempty"`
	FilterResult any            `json:"filterResult,omitempty"`
}

// SnapshotOperations counts the informer cache operations of a binding.
type SnapshotOperations struct {
	SinceStart         CachedObjectsInfo `json:"sinceStart"`
	SinceLastExecution CachedObjectsInfo `json:"sinceLastExecution"`
}

// CachedObjectsInfo is a set of informer cache counters.
type CachedObjectsInfo struct {
	Count    uint64 `json:"count"`
	Added    uint64 `json:"added"`
	Deleted  uint64 `json:"deleted"`
	Modified uint64 `json:"modified"`
	Cleaned  uint64 `json:"cleaned"`
}

// Endpoint is one line of GET /endpoints. The pprof subtree is listed as a single
// "GET /debug/pprof/*" line.
type Endpoint struct {
	Method string
	Path   string
}

// Readiness is the answer of GET /readyz. A leader is ready once its startup
// converge is done; a standby replica is ready while the leader is.
type Readiness struct {
	Ready   bool
	Message string
}
