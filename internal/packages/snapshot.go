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

// Package packages describes the diagnostic fields of the Module v2 packages dump.
// Full JSON and YAML responses can contain release values and registry credentials.
package packages

// Snapshot groups the packages known to the controller. Application keys include their namespace.
type Snapshot struct {
	Apps    map[string]Package `json:"apps"`
	Modules map[string]Package `json:"modules"`
}

// Package has no Info until the controller activates a revision.
type Package struct {
	Report   *Report     `json:"report"`
	Observed Observation `json:"observed"`
	Info     *Info       `json:"info"`
	Lanes    []Lane      `json:"lanes,omitempty"`
}

type Info struct {
	Namespace string   `json:"namespace,omitempty"`
	Running   *bool    `json:"running"`
	Hooks     []string `json:"hooks,omitempty"`
}

type Report struct {
	CurrentVersion string    `json:"currentVersion"`
	Current        Current   `json:"current"`
	Candidate      Candidate `json:"candidate"`
	Removed        bool      `json:"removed"`
	RemoveError    string    `json:"removeError"`
}

type Current struct {
	// Version identifies the last operation. It can lag behind the activated CurrentVersion.
	Version          string    `json:"version"`
	Decision         *Decision `json:"decision"`
	Maintenance      string    `json:"maintenance"`
	Configured       Condition `json:"configured"`
	HooksProcessed   Condition `json:"hooksProcessed"`
	ManifestsApplied Condition `json:"manifestsApplied"`
	Installed        Condition `json:"installed"`
	DeleteFailed     bool      `json:"deleteFailed,omitempty"`
}

type Decision struct {
	Enabled bool   `json:"enabled"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type Condition struct {
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// Candidate describes an update waiting on a condition (Blocked) or a failed preparation step (Step).
type Candidate struct {
	Version string `json:"version"`
	DevTag  string `json:"devTag,omitempty"`
	Blocked string `json:"blocked"`
	Step    string `json:"step"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type Observation struct {
	Health      Health       `json:"health"`
	NoWorkloads bool         `json:"noWorkloads"`
	Probe       *Probe       `json:"probe"`
	Tracking    Tracking     `json:"tracking"`
	HookFailure *HookFailure `json:"hookFailure"`
}

type Health struct {
	State   string `json:"state"`
	Message string `json:"message"`
}

type Probe struct {
	Ready   bool   `json:"ready"`
	Message string `json:"message"`
}

type Tracking struct {
	Completed int `json:"completed"`
	Remaining int `json:"remaining"`
}

type HookFailure struct {
	Hook    string `json:"hook"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// Lane summarizes a hook queue. The queues endpoint supplies individual tasks.
type Lane struct {
	Queue   string `json:"queue"`
	State   string `json:"state"`
	Waiting int    `json:"waiting"`
	Failure string `json:"failure,omitempty"`
}
