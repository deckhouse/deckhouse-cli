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

package view_test

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/converge/view"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func render(t *testing.T, s converge.Snapshot, opts termview.Options) string {
	t.Helper()
	text, err := view.Render(s, opts)
	require.NoError(t, err)
	return text
}

func TestConvergenceFrames(t *testing.T) {
	var frames []string
	capture := func(s converge.Snapshot, width int) {
		frames = append(frames, render(t, s, termview.Options{Width: width}))
	}

	operator := converge.Package{Version: "v1.0.12", Step: "beforeHelm"}
	s := converge.Snapshot{DurationSeconds: new(0.0), Packages: map[string]converge.Package{
		"operator-prometheus":     operator,
		"prometheus":              {Version: "v1.0.34", WaitsFor: []string{"operator-prometheus"}},
		"monitoring-applications": {Version: "v1.0.5", WaitsFor: []string{"prometheus"}},
		"monitoring-kubernetes":   {Version: "v1.0.13", WaitsFor: []string{"prometheus"}},
		"monitoring-ping":         {Version: "v1.0.8", WaitsFor: []string{"monitoring-kubernetes"}},
		"ingress-nginx":           {Version: "v1.3.7", Step: "apply"},
	}}
	capture(s, 72)

	operator.Step = ""
	operator.Error = "HookFailed: beforeHelm failed to list CustomResourceDefinitions\n* watch stream closed while waiting for the API server\n* context deadline exceeded"
	operator.RetryInSeconds = 45
	s.Packages["operator-prometheus"] = operator
	s.DurationSeconds = new(15.7)
	capture(s, 40)

	delete(s.Packages, "ingress-nginx")
	operator.RetryInSeconds = 25
	s.Packages["operator-prometheus"] = operator
	s.DurationSeconds = new(35.0)
	capture(s, 72)

	operator.Step = "beforeHelm"
	operator.RetryInSeconds = 0
	s.Packages["operator-prometheus"] = operator
	s.DurationSeconds = new(60.0)
	capture(s, 72)

	capture(converge.Snapshot{Paused: true, Packages: map[string]converge.Package{
		"global": {WaitingForHooks: true, Step: "startHooks", Error: "previous failure"},
	}}, 72)
	capture(converge.Snapshot{Converged: true}, 72)

	want, err := os.ReadFile("testdata/frames.txt")
	require.NoError(t, err)
	require.Equal(t, string(want), strings.Join(frames, "\n---\n\n"))
}

func TestDeepestVisibleBlocker(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"a":        {Step: "apply", Error: "old failure"},
		"b":        {Error: "unavailable"},
		"mid":      {WaitsFor: []string{"b", "a"}, Error: "old failure"},
		"leaf":     {WaitsFor: []string{"b", "a", "mid", "b", "outside"}},
		"external": {WaitsFor: []string{"unlisted", "missing"}},
	}}
	text := render(t, s, termview.Options{})
	require.Equal(t, "Converging   ● 1 running   ○ 3 waiting   × 1 error\n\n"+
		"× b\n  unavailable\n\n"+
		"● a · applying manifests\n└─○ mid\n  └─○ leaf\n\n"+
		"○ external needs missing\n", text)
	require.Equal(t, []string{"b", "a", "mid", "b", "outside"}, s.Packages["leaf"].WaitsFor)
	require.Equal(t, text, render(t, s, termview.Options{}))

	s.Packages["a"] = converge.Package{WaitsFor: []string{"leaf"}}
	text, err := view.Render(s, termview.Options{})
	require.ErrorContains(t, err, "cycle")
	require.Empty(t, text)
}

func TestRunningModuleShowsOnlyOneBlocker(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"control-plane-manager": {},
		"node-manager":          {Error: "timeout", RetryInSeconds: 1},
		"kube-dns":              {Step: "apply", WaitsFor: []string{"node-manager", "control-plane-manager"}},
	}}

	for _, width := range []int{40, 100} {
		text := render(t, s, termview.Options{Width: width})
		require.Contains(t, text, "● control-plane-manager\n└─● kube-dns · applying manifests\n")
		require.Contains(t, text, "× node-manager · retry in 1s\n  timeout\n")
		require.Equal(t, 1, strings.Count(text, "node-manager"))
		require.NotContains(t, text, "+")
	}
}

func TestPendingRetryWhileWaitingForDependency(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"node-manager":   {Step: "apply"},
		"kube-dns":       {WaitsFor: []string{"node-manager"}, Error: "ManifestsApplyFailed: timeout", RetryInSeconds: 6},
		"node-local-dns": {WaitsFor: []string{"kube-dns"}},
	}}

	require.Equal(t, "Converging   ● 1 running   ○ 1 waiting   × 1 error\n\n"+
		"● node-manager · applying manifests\n"+
		"└─× kube-dns · retry in 6s\n"+
		"  │ ManifestsApplyFailed: timeout\n"+
		"  └─○ node-local-dns\n", render(t, s, termview.Options{}))
}

func TestErrorKeepsTreeConnected(t *testing.T) {
	const word = "👩‍💻界е\u0301"
	message := "cannot apply:\r\n* " + strings.Repeat(word, 35) + "\n* " + strings.Repeat("x", 900) + " end"
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"broken":  {Error: message, RetryInSeconds: 45},
		"child":   {WaitsFor: []string{"broken"}},
		"sibling": {WaitsFor: []string{"broken"}},
		"other":   {Step: "publish"},
	}}

	ansi := regexp.MustCompile(`\x1b\[[0-9;]*m`)
	for _, width := range []int{24, 32, 40, 60, 72, 80, 120} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			text := render(t, s, termview.Options{Width: width})
			require.NotContains(t, text, "\x1b")
			require.Contains(t, text, "├─○ child\n└─○ sibling\n\n● other")
			require.Equal(t, 35, strings.Count(text, "👩‍💻"))
			require.Equal(t, 35, strings.Count(text, "е\u0301"))

			_, details, ok := strings.Cut(text, "\n│ cannot apply:\n")
			require.True(t, ok)
			details, _, ok = strings.Cut(details, "\n├─○ child")
			require.True(t, ok)
			var full strings.Builder
			for line := range strings.SplitSeq(details, "\n") {
				require.True(t, strings.HasPrefix(line, "│ "), "%q", line)
				full.WriteString(strings.Join(strings.Fields(strings.TrimPrefix(line, "│ ")), ""))
			}
			require.Equal(t, "*"+strings.Repeat(word, 35)+"*"+strings.Repeat("x", 900)+"end", full.String())

			for line := range strings.SplitSeq(text, "\n") {
				require.LessOrEqual(t, uniseg.StringWidth(line), width, "%q", line)
			}
			for _, color := range []termview.Palette{termview.LimitedColor, termview.FullColor} {
				styled := render(t, s, termview.Options{Width: width, Color: color})
				require.Contains(t, styled, "\x1b[31m×")
				require.Contains(t, styled, "\x1b[0mretry in 45s\n")
				require.Contains(t, styled, "\x1b[31mcannot apply:\x1b[0m")
				require.Equal(t, text, ansi.ReplaceAllString(styled, ""))
			}
		})
	}
}

func TestControlSequencesStayOutOfFrame(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"broken":       {Error: "\x1b[2Jread\x1b[0m failed\r\n\x1b]8;;url\aexit\x1b]8;;\x1b\\\r\t\u202e"},
		"worker\nname": {Step: "future\x1b[31mStep", Version: "v1\x00"},
	}}
	text := render(t, s, termview.Options{})
	require.NotContains(t, text, "\x1b")
	require.Contains(t, text, "× broken\n  read failed\n  exit\n")
	require.Contains(t, text, "● worker name v1")
	require.Contains(t, text, "futureStep")
	require.NotRegexp(t, `[\x00-\x09\x0b-\x1f\x7f-\x{9f}\x{202e}]`, text)
}

func TestControllerSteps(t *testing.T) {
	for step, label := range map[string]string{
		"startHooks":     "synchronizing hooks",
		"onStartup":      "running hooks (onStartup)",
		"beforeHelm":     "running hooks (beforeHelm)",
		"afterHelm":      "running hooks (afterHelm)",
		"beforeAll":      "running hooks (beforeAll)",
		"apply":          "applying manifests",
		"reapply":        "reapplying manifests",
		"ensureCRDs":     "ensuring CRDs",
		"publish":        "publishing global values",
		"ensureWebhooks": "ensuring webhooks",
		"futureStep":     "futureStep",
	} {
		s := converge.Snapshot{Packages: map[string]converge.Package{"mod": {Step: step, Error: "stale", RetryInSeconds: 5}}}
		text := render(t, s, termview.Options{})
		require.Contains(t, text, "● mod · "+label+"\n")
		require.NotContains(t, text, "stale")
		require.NotContains(t, text, "retry")
	}
}

func TestRenderEmptyAndPaused(t *testing.T) {
	require.Equal(t, "Converging\n", render(t, converge.Snapshot{}, termview.Options{}))
	require.Equal(t, "Paused\n", render(t, converge.Snapshot{Paused: true}, termview.Options{}))

	s := converge.Snapshot{Paused: true, Packages: map[string]converge.Package{
		"global": {WaitingForHooks: true, Error: "timeout", RetryInSeconds: 3},
	}}
	require.Contains(t, render(t, s, termview.Options{}), "\n× global · retry in 3s\n  timeout\n")
	s.Packages["global"] = converge.Package{WaitingForHooks: true}
	require.Contains(t, render(t, s, termview.Options{}), "\n○ global hooks synchronization\n")
}

func TestDeepTreeStaysWithinWidth(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{"root": {}}}
	parent := "root"
	for i := range 40 {
		name := fmt.Sprintf("mod-%02d", i)
		s.Packages[name] = converge.Package{WaitsFor: []string{parent}, Version: "v1.0.0"}
		parent = name
	}
	text := render(t, s, termview.Options{Width: 24})
	for line := range strings.SplitSeq(text, "\n") {
		require.LessOrEqual(t, uniseg.StringWidth(line), 24, "%q", line)
	}
	require.Equal(t, 40, strings.Count(text, "○ mod-"))
}

func TestIndependentFailures(t *testing.T) {
	s := converge.Snapshot{Packages: map[string]converge.Package{
		"operator-long-module-name": {Error: "unavailable"},
		"dependent":                 {WaitsFor: []string{"operator-long-module-name"}},
		"other":                     {Error: "timeout"},
	}}
	text := render(t, s, termview.Options{Width: 24})
	require.Contains(t, text, "× 2 errors")
	require.Contains(t, text, "× operator-long-module-\n│ name\n│ unavailable\n└─○ dependent\n\n× other\n  timeout\n")
}

func TestLimitedColorLeavesNamesPlain(t *testing.T) {
	opts := termview.Options{Color: termview.LimitedColor}
	s := converge.Snapshot{Packages: map[string]converge.Package{"worker": {Version: "v2"}}}
	require.Contains(t, render(t, s, opts), "\x1b[32m●\x1b[0m worker ")
	require.Equal(t, "\x1b[32m✓\x1b[0m Converged\n", render(t, converge.Snapshot{Converged: true}, opts))
}
