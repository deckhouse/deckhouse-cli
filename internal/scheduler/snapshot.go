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

// Package scheduler describes scheduling decisions for Module v2 packages.
package scheduler

// Snapshot is the full scheduler dump. A named lookup returns only the Node.
// Missing flags are unknown. An explicit false is a scheduling result.
type Snapshot struct {
	Paused *bool           `json:"paused"`
	Nodes  map[string]Node `json:"nodes"`
}

// Node describes one registered package and the scheduler's last computation.
type Node struct {
	Version        string                `json:"version"`
	Module         bool                  `json:"module"`
	Order          uint                  `json:"order"`
	EffectiveOrder uint                  `json:"effectiveOrder"`
	Decision       Decision              `json:"decision"`
	Dependencies   map[string]Dependency `json:"dependencies,omitempty"`
	Subscriptions  []string              `json:"subscriptions,omitempty"`
	Published      bool                  `json:"published"`
	OwnInputs      string                `json:"ownInputs,omitempty"`
	Applied        string                `json:"applied,omitempty"`
	Output         string                `json:"output,omitempty"`
	Inputs         string                `json:"inputs"`
	// Gate permits a new run. An open gate does not imply a run is in progress.
	Gate *bool `json:"gate"`
	// Disabled packages also count as converged.
	Converged *bool `json:"converged"`
}

// Decision explains the verdict on enabling a package.
type Decision struct {
	Kind    DecisionKind `json:"kind"`
	Reason  string       `json:"reason,omitempty"`
	Message string       `json:"message,omitempty"`
}

type DecisionKind string

const (
	Undefined DecisionKind = "Undefined"
	Enable    DecisionKind = "Enable"
	Disable   DecisionKind = "Disable"
	Forbid    DecisionKind = "Forbid"
)

// Dependency constrains the version of another package. A null constraint accepts any version.
type Dependency struct {
	Constraint string `json:"constraint"`
	Optional   bool   `json:"optional"`
}
