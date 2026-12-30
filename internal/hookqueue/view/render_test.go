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
	"regexp"
	"strings"
	"testing"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/hookqueue"
	"github.com/deckhouse/deckhouse-cli/internal/hookqueue/view"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func snapshot(q hookqueue.Queue) hookqueue.Snapshot {
	return hookqueue.Snapshot{Lanes: map[string]map[string]hookqueue.Queue{"pkg": {"main": q}}}
}

func TestQueuePositions(t *testing.T) {
	s := hookqueue.Snapshot{Lanes: map[string]map[string]hookqueue.Queue{
		"other": {"main": {State: "idle"}},
		"pkg": {
			"main": {
				State:   "retrying",
				Failure: &hookqueue.Failure{Hook: "123-pkg/hooks/a.go", Error: "apply failed\n- timed out", Attempts: 2, NextRetry: "2.1s"},
				Waiting: hookqueue.Waiting{Count: 3, Items: []hookqueue.Item{
					{Hook: "123-pkg/hooks/a.go", Age: "12s"},
					{Hook: "pkg/hooks/b.go", Kind: "Event", Age: "8s"},
					{Hook: "123-pkg/hooks/a.go", Kind: "Event", Age: "1s"},
				}},
			},
			"secrets": {
				State:    "running",
				InFlight: &hookqueue.Running{Hook: "pkg/hooks/c.go", Kind: "Event", Bindings: []string{"users"}, RunningFor: "1.5s", Batch: 2},
			},
		},
	}}

	const expected = `Hook queues   ● 1 running   × 1 retrying   1 idle   2 tasks waiting

pkg
├─× main · 2 waiting
│   1. × a.go · retry in 3s · 2 failures
│        apply failed
│        - timed out
│   2. ○ b.go · waiting 8s · Event
│   3. ○ a.go · waiting 1s · Event
│
└─● secrets
    1. ● c.go · running 1s · Event (users) · 2 contexts
`
	require.Equal(t, expected, view.Render(s, termview.Options{}, false))
	require.Contains(t, view.Render(s, termview.Options{}, true), "other\n└─· main · idle")
}

func TestControllerSample(t *testing.T) {
	for _, tc := range []struct {
		total, listed int
		wantMore      string
	}{
		{14, 10, "… 4 more waiting"},
		{14, 3, "… 11 more waiting"},
		{14, 0, "… 14 more waiting"},
		{11, 11, ""},
	} {
		t.Run(fmt.Sprintf("%d of %d", tc.listed, tc.total), func(t *testing.T) {
			q := hookqueue.Queue{
				State:    "running",
				InFlight: &hookqueue.Running{Hook: "a", Kind: "Event", RunningFor: "3s"},
				Waiting:  hookqueue.Waiting{Count: tc.total},
			}
			for i := range tc.listed {
				q.Waiting.Items = append(q.Waiting.Items, hookqueue.Item{Hook: fmt.Sprintf("hook-%d", i+1), Kind: "Event", Age: "1s"})
			}
			text := view.Render(snapshot(q), termview.Options{}, false)
			require.Contains(t, text, fmt.Sprintf("%d tasks waiting", tc.total))
			require.Equal(t, tc.listed, strings.Count(text, ". ○ "))
			if tc.listed > 0 {
				require.Contains(t, text, fmt.Sprintf("%d. ○ hook-%d", tc.listed+1, tc.listed))
			}
			if tc.wantMore == "" {
				require.NotContains(t, text, "more waiting")
			} else {
				require.Contains(t, text, tc.wantMore)
			}

			q.InFlight, q.State = nil, "retrying"
			q.Failure = &hookqueue.Failure{Hook: "hook-1", Attempts: 1, NextRetry: "-1s"}
			text = view.Render(snapshot(q), termview.Options{}, false)
			require.Contains(t, text, "1. × hook-1")
			require.Contains(t, text, "retry due")
			require.Contains(t, text, fmt.Sprintf("%d tasks waiting", tc.total-1))
			if tc.listed > 0 && tc.wantMore != "" {
				require.Contains(t, text, tc.wantMore)
			}
		})
	}
}

func TestRetryInFlight(t *testing.T) {
	q := hookqueue.Queue{
		State:    "running",
		InFlight: &hookqueue.Running{Hook: "a", RunningFor: "2s", Kind: "Event"},
		Failure:  &hookqueue.Failure{Hook: "a", Error: "failure", Attempts: 1, NextRetry: "-1s"},
		Waiting:  hookqueue.Waiting{Count: 1, Items: []hookqueue.Item{{Hook: "a", Age: "1s", Kind: "Event"}}},
	}
	text := view.Render(snapshot(q), termview.Options{}, false)
	require.Contains(t, text, "1. ● a · running 2s · retry #1 · Event")
	require.Contains(t, text, "Last error: failure")
	require.Contains(t, text, "2. ○ a · waiting 1s")
	require.Contains(t, text, "1 task waiting")
	require.NotContains(t, text, "retry due")
}

func TestQueueStates(t *testing.T) {
	render := func(q hookqueue.Queue) string {
		return view.Render(snapshot(q), termview.Options{}, false)
	}

	require.Equal(t, "No hook queues\n", view.Render(hookqueue.Snapshot{}, termview.Options{}, true))
	require.Equal(t, "All hook queues idle (1)\n", render(hookqueue.Queue{State: "idle"}))
	q := hookqueue.Queue{State: "throttled", Waiting: hookqueue.Waiting{Count: 1, OldestAge: "3s", Items: []hookqueue.Item{{Hook: "h", Age: "3s"}}}}
	require.Contains(t, render(q), "1. ○ h · throttled · waiting 3s")
	require.Contains(t, render(q), "0 tasks waiting")
	q.State = "idle"
	require.Contains(t, render(q), "1. ○ h · waiting 3s")
	require.Contains(t, render(q), "1 task waiting")
	require.Contains(t, render(hookqueue.Queue{State: "stopping"}), "main · stopping")
}

func TestWrappedErrorsKeepQueueGuides(t *testing.T) {
	failure := &hookqueue.Failure{Hook: "some/very-long_hook_name.go", Error: "\x1b[2JОшибка: " + strings.Repeat("е́🎯", 55) + "\n- API не отвечает", NextRetry: "44.1s"}
	s := snapshot(hookqueue.Queue{State: "retrying", Waiting: hookqueue.Waiting{Count: 1}, Failure: failure})
	s.Lanes["pkg"]["second"] = hookqueue.Queue{State: "idle"}
	ansi := regexp.MustCompile(`\x1b\[[\d;]*m`)
	for _, width := range []int{32, 40, 64, 80, 100, 120, 160} {
		text := view.Render(s, termview.Options{Width: width}, true)
		require.NotContains(t, text, "\x1b")
		require.Equal(t, 55, strings.Count(text, "е́"))
		require.Equal(t, 55, strings.Count(text, "🎯"))
		require.Contains(t, text, "retry in 45s")
		for _, line := range strings.Split(text, "\n") {
			require.LessOrEqual(t, uniseg.StringWidth(line), width, "%q", line)
		}
		for _, color := range []termview.Palette{termview.LimitedColor, termview.FullColor} {
			styled := view.Render(s, termview.Options{Width: width, Color: color}, true)
			require.NotContains(t, styled, "\x1b[31mretry in")
			require.Equal(t, text, ansi.ReplaceAllString(styled, ""))
		}
	}
}
