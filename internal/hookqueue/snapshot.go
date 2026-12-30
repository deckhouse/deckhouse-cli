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

// Package hookqueue describes the queue dump returned by the Module v2 controller.
package hookqueue

// Snapshot identifies each queue by its owning package and its local name.
type Snapshot struct {
	Lanes map[string]map[string]Queue `json:"lanes"`
}

type Queue struct {
	State    string   `json:"state"`
	InFlight *Running `json:"inFlight,omitempty"`
	Waiting  Waiting  `json:"waiting"`
	Failure  *Failure `json:"failure,omitempty"`
	Stats    Stats    `json:"stats"`
}

// Running is outside the waiting list, even during a retry.
type Running struct {
	Hook       string   `json:"hook"`
	Kind       string   `json:"kind"`
	Bindings   []string `json:"bindings"`
	Batch      int      `json:"batch"`
	StartedAt  string   `json:"startedAt"`
	RunningFor string   `json:"runningFor"`
}

// Count includes a failed head during backoff. Items contains at most ten entries.
type Waiting struct {
	Count     int            `json:"count"`
	ByHook    map[string]int `json:"byHook,omitempty"`
	OldestAge string         `json:"oldestAge,omitempty"`
	Items     []Item         `json:"items,omitempty"`
}

type Item struct {
	Hook     string `json:"hook"`
	Kind     string `json:"kind"`
	Contexts int    `json:"contexts"`
	Age      string `json:"age"`
}

// Failure persists until a retry succeeds and can coexist with Running.
type Failure struct {
	Hook      string `json:"hook"`
	Error     string `json:"error"`
	Attempts  int    `json:"attempts"`
	NextRetry string `json:"nextRetry"`
}

type Stats struct {
	Runs               int    `json:"runs"`
	Failures           int    `json:"failures"`
	LastSuccess        string `json:"lastSuccess,omitempty"`
	AllowedFailures    int    `json:"allowedFailures,omitempty"`
	LastAllowedFailure string `json:"lastAllowedFailure,omitempty"`
}
