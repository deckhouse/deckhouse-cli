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

// Package converge describes the progress of global hooks and modules.
package converge

// Snapshot captures one controller response. Only Converged indicates completion.
type Snapshot struct {
	Converged bool `json:"converged"`
	Paused    bool `json:"paused,omitempty"`
	// A missing duration differs from a convergence that just started.
	DurationSeconds *float64           `json:"durationSeconds,omitempty"`
	Packages        map[string]Package `json:"packages,omitempty"`
}

// Package describes an unfinished module or the global hooks.
type Package struct {
	Version         string   `json:"version,omitempty"`
	Step            string   `json:"step,omitempty"`
	WaitsFor        []string `json:"waitsFor,omitempty"`
	WaitingForHooks bool     `json:"waitingForHooks,omitempty"`
	Error           string   `json:"error,omitempty"`
	RetryInSeconds  int64    `json:"retryInSeconds,omitempty"`
}

// State is the current activity of one pending package.
type State uint8

const (
	Failed State = iota
	// Running includes packages allowed to run before a worker reports a step.
	Running
	Waiting
)

// State gives an active step priority over a previous failure.
// A pending retry keeps the error visible even when a dependency blocks the next run.
func (p Package) State() State {
	switch {
	case p.Step != "":
		return Running
	case p.Error != "" && (p.RetryInSeconds > 0 || len(p.WaitsFor) == 0):
		return Failed
	case len(p.WaitsFor) > 0 || p.WaitingForHooks:
		return Waiting
	default:
		return Running
	}
}

// Counts groups pending packages by their current activity.
type Counts struct {
	Running int
	Waiting int
	Failed  int
}

func (s Snapshot) Counts() Counts {
	var counts Counts

	for _, pkg := range s.Packages {
		switch pkg.State() {
		case Running:
			counts.Running++
		case Waiting:
			counts.Waiting++
		case Failed:
			counts.Failed++
		}
	}

	return counts
}

const (
	PhaseConverged  = "Converged"
	PhaseConverging = "Converging"
	PhasePaused     = "Paused"
	PhaseBlocked    = "Blocked"
)

// Progress reports the controller verdict and the activity of unfinished packages.
// A failed package only blocks convergence when no other package is running.
func (s Snapshot) Progress() (string, Counts) {
	if s.Converged {
		return PhaseConverged, Counts{}
	}

	counts := s.Counts()
	switch {
	case s.Paused:
		return PhasePaused, counts
	case counts.Running == 0 && counts.Failed > 0:
		return PhaseBlocked, counts
	default:
		return PhaseConverging, counts
	}
}
