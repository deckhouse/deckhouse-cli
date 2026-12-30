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
	"regexp"
	"strings"
	"testing"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/scheduler"
	"github.com/deckhouse/deckhouse-cli/internal/scheduler/view"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func TestTableWidths(t *testing.T) {
	snapshot := scheduler.Snapshot{Nodes: map[string]scheduler.Node{
		"report": {Order: 5, EffectiveOrder: 999, Decision: scheduler.Decision{Kind: scheduler.Enable}, Gate: new(false), Converged: new(true)},
	}}
	for _, tc := range []struct {
		width   int
		columns string
		row     string
	}{
		{80, "NAME VERSION EFF DECISION GATE CONV REASON", "report - 999 Enable Closed Yes -"},
		{100, "NAME VERSION ORDER EFF DECISION GATE CONVERGED REASON", "report - 5 999 Enable Closed Yes -"},
		{120, "NAME VERSION ORDER EFFECTIVE DECISION GATE CONVERGED REASON", "report - 5 999 Enable Closed Yes -"},
	} {
		got := view.Render(snapshot, termview.Options{Width: tc.width})
		lines := strings.Split(strings.TrimSpace(got), "\n")
		require.Len(t, lines, 4)
		require.Equal(t, "Scheduler  ·  1 entry  ·  Paused -", lines[0])
		require.Equal(t, strings.Fields(tc.columns), strings.Fields(lines[2]))
		require.Equal(t, strings.Fields(tc.row), strings.Fields(lines[3]))
	}

	require.Equal(t, view.Render(snapshot, termview.Options{Width: 100}), view.Render(snapshot, termview.Options{}))
	require.Equal(t, "Scheduler  ·  0 entries  ·  Paused No\n", view.Render(scheduler.Snapshot{Paused: new(false)}, termview.Options{}))
}

func TestPendingAndUnknownDecisions(t *testing.T) {
	snapshot := scheduler.Snapshot{Paused: new(true), Nodes: map[string]scheduler.Node{
		"pending":   {Gate: new(false), Converged: new(false)},
		"undefined": {Decision: scheduler.Decision{Kind: scheduler.Undefined}, Gate: new(false), Converged: new(false)},
		"unknown":   {Decision: scheduler.Decision{Kind: scheduler.Disable}},
	}}
	out := view.Render(snapshot, termview.Options{})
	require.Contains(t, out, "Paused Yes")
	require.Equal(t, strings.Fields("pending - 0 0 - - - - undefined - 0 0 Undefined Closed No - unknown - 0 0 Disable - - -"),
		strings.Fields(strings.SplitN(out, "\n", 4)[3]))

	details := view.RenderNode("pending", snapshot.Nodes["pending"], termview.Options{})
	require.Contains(t, details, "No decision yet.")
	require.NotContains(t, details, "Paused")
	require.NotContains(t, details, "Closed")
	require.Contains(t, details, "Dependencies  none")
	require.NotContains(t, details, "Subscriptions")
}

func TestPackageDetails(t *testing.T) {
	node := scheduler.Node{
		Decision: scheduler.Decision{Kind: scheduler.Forbid, Reason: "DisabledByScript", Message: "Unsupported network plugin"},
		Dependencies: map[string]scheduler.Dependency{
			"upmeter":    {Optional: true, Constraint: ">=1.0.13"},
			"prometheus": {},
		},
		Subscriptions: []string{"prompp", "global"},
	}

	got := view.RenderNode("example", node, termview.Options{})
	require.Contains(t, got, "  Decision          Forbid\n  Reason            DisabledByScript\n  Message           Unsupported network plugin\n")
	require.Contains(t, got, "  ├─ prometheus  any version  required\n  └─ upmeter  >=1.0.13  optional\n")
	require.Contains(t, got, "  Subscriptions     global, prompp\n")
	require.Equal(t, []string{"prompp", "global"}, node.Subscriptions)
}

func TestWrappedTerminalOutput(t *testing.T) {
	name := strings.Repeat("node-manager-", 4) + "集群"
	node := scheduler.Node{
		Version: "v1.2.3\x1b[2J",
		Decision: scheduler.Decision{
			Kind:    scheduler.Disable,
			Reason:  "Dependency" + strings.Repeat("e\u0301", 36) + "Unavailable",
			Message: "\x1b]0;title\x07Отсутствует\n" + strings.Repeat("🧑‍💻", 48) + "\u202efinish",
		},
		Dependencies: map[string]scheduler.Dependency{
			"first":  {Constraint: strings.Repeat(">=1.0.0 ", 20)},
			"second": {Optional: true},
		},
	}
	snapshot := scheduler.Snapshot{Nodes: map[string]scheduler.Node{name: node}}
	styles := regexp.MustCompile(`\x1b\[[0-9;]*m`)
	for _, width := range []int{24, 42, 60, 80, 100, 120} {
		opts := termview.Options{Width: width}
		table, details := view.Render(snapshot, opts), view.RenderNode(name, node, opts)
		require.Equal(t, 36, strings.Count(table, "e\u0301"))
		require.Equal(t, 48, strings.Count(details, "🧑‍💻"))
		require.Contains(t, details, "  │  ")
		require.Contains(t, details, "  └─ second")
		require.NotContains(t, details, "title")
		require.NotContains(t, details, "\u202e")
		require.NotContains(t, table+details, "\x1b")
		for line := range strings.SplitSeq(table+details, "\n") {
			require.LessOrEqual(t, uniseg.StringWidth(line), width, "%q", line)
		}

		opts.Color = termview.FullColor
		colored := view.Render(snapshot, opts) + view.RenderNode(name, node, opts)
		require.Contains(t, colored, "\x1b[")
		require.Equal(t, table+details, styles.ReplaceAllString(colored, ""))
	}
}
