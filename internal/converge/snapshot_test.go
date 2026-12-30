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

package converge

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestState(t *testing.T) {
	for _, tc := range []struct {
		name string
		pkg  Package
		want State
	}{
		{"runnable", Package{}, Running},
		{"waiting for hooks", Package{WaitingForHooks: true}, Waiting},
		{"global hooks running", Package{WaitingForHooks: true, Step: "startHooks"}, Running},
		{"global hooks failed", Package{WaitingForHooks: true, Error: "timeout"}, Failed},
		{"retry in progress", Package{Step: "apply", Error: "old failure"}, Running},
		{"waiting to retry", Package{Error: "timeout", RetryInSeconds: 45}, Failed},
		{"blocked after failure", Package{WaitsFor: []string{"global"}, Error: "old failure"}, Waiting},
		{"step reported during scheduler update", Package{Step: "newStep", WaitsFor: []string{"global"}}, Running},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.pkg.State())
		})
	}
}

func TestCounts(t *testing.T) {
	s := Snapshot{Packages: map[string]Package{
		"operator-prometheus": {Error: "timeout"},
		"prometheus":          {WaitsFor: []string{"operator-prometheus"}, Error: "old failure"},
		"ingress-nginx":       {Step: "apply", Error: "old failure"},
		"cert-manager":        {},
	}}
	require.Equal(t, Counts{Running: 2, Waiting: 1, Failed: 1}, s.Counts())
}
