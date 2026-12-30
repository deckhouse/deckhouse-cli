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

package convergence

import (
	"context"
	"net/http"
	"testing"

	"github.com/muesli/termenv"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
)

func TestReport(t *testing.T) {
	elapsed := 134.9
	failed := converge.Package{Error: "ManifestsApplyFailed: upgrade failed\nfull details", RetryInSeconds: 45}
	running := converge.Package{Step: "apply", Error: "previous failure"}
	waiting := converge.Package{WaitsFor: []string{"node-manager"}}
	for _, tc := range []struct {
		name            string
		snapshot        converge.Snapshot
		state           statusresult.SummaryState
		summary, detail string
	}{
		{"controller verdict", converge.Snapshot{Converged: true, Packages: map[string]converge.Package{"old": failed}}, statusresult.SummaryOK, "Converged", "└ Converged\n"},
		{"empty, not converged", converge.Snapshot{}, statusresult.SummaryInfo, "Converging", "├ Converging\n└ Details: d8 system converge\n"},
		{"paused", converge.Snapshot{Paused: true}, statusresult.SummaryWarn, "Paused", "└ Paused\n"},
		{"paused during global hooks", converge.Snapshot{Paused: true, Packages: map[string]converge.Package{"global": {WaitingForHooks: true}}}, statusresult.SummaryWarn, "Paused · 1 waiting", "├ Paused\n└ Details: d8 system converge\n"},
		{"modules in progress", converge.Snapshot{Packages: map[string]converge.Package{
			"node-manager": running, "control-plane-manager": running, "kube-dns": waiting,
		}}, statusresult.SummaryInfo, "Converging · 2 running · 1 waiting",
			"├ Converging\n├ Running: control-plane-manager, node-manager\n└ Details: d8 system converge\n"},
		{"parallel failure", converge.Snapshot{Packages: map[string]converge.Package{
			"node-manager": failed, "control-plane-manager": running, "kube-dns": waiting,
		}}, statusresult.SummaryWarn, "Converging · 1 running · 1 waiting · 1 error",
			"├ Converging\n├ node-manager · ManifestsApplyFailed · retry in 45s\n└ Details: d8 system converge\n"},
		{"blocked", converge.Snapshot{DurationSeconds: &elapsed, Packages: map[string]converge.Package{
			"node-manager": failed, "kube-dns": waiting,
		}}, statusresult.SummaryWarn, "Blocked · 1 waiting · 1 error",
			"├ Blocked · 2m14s elapsed\n├ node-manager · ManifestsApplyFailed · retry in 45s\n└ Details: d8 system converge\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := report(tc.snapshot, statusstyle.Palette{})
			require.NoError(t, result.Err)
			require.Equal(t, statusresult.Summary{Label: "Convergence", State: tc.state, Text: tc.summary}, result.Summary)
			require.Equal(t, "┌ Deckhouse Convergence:\n"+tc.detail, result.Output)
		})
	}
}

func TestActivityIsBounded(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{}}
	for _, name := range []string{"d", "c", "a", "b"} {
		s.Packages[name] = converge.Package{Error: "\x1b[31mFailed\x1b[0m: detail"}
	}
	r := report(s, statusstyle.Palette{})
	require.Equal(t, "Blocked · 4 errors", r.Summary.Text)
	require.Contains(t, r.Output, "├ a · Failed\n├ b · Failed\n├ c · Failed\n├ … 1 more\n")
	s.Packages["a"] = converge.Package{Error: "Failed: detail", RetryInSeconds: 4}
	r = report(s, statusstyle.New(termenv.TrueColor, false))
	require.Contains(t, r.Output, "\x1b[31ma\x1b[0m · Failed · retry in 4s")
}

func TestCollectionError(t *testing.T) {
	for _, tc := range []struct {
		err              error
		summary, details string
	}{
		{context.DeadlineExceeded, "Request timed out", "did not respond in time"},
		{&apiclient.StatusError{Path: "/api/v1/converge", StatusCode: http.StatusForbidden, Body: "private"}, "Access denied", "access-to-deckhouse-debug"},
		{&apiclient.StatusError{Path: "/api/v1/converge", StatusCode: http.StatusNotFound, Body: "private"}, "Collection failed", "HTTP 404"},
	} {
		got := ErrorResult(tc.err, statusstyle.Palette{})
		require.ErrorIs(t, got.Err, tc.err)
		require.Equal(t, statusresult.Summary{Label: "Convergence", Text: tc.summary}, got.Summary)
		require.Contains(t, got.Output, tc.details)
		require.NotContains(t, got.Output, "private")
	}
}
