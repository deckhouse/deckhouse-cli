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

// Package view formats Module v2 scheduler snapshots for a terminal.
package view

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/scheduler"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

const (
	nameCol = iota
	versionCol
	orderCol
	effectiveCol
	decisionCol
	gateCol
	convergedCol
	reasonCol
)

func value(text string) string {
	if s := termview.Plain(text); s != "" {
		return s
	}

	return "-"
}

func flag(v *bool, yes, no string) string {
	if v == nil {
		return "-"
	}

	if *v {
		return yes
	}

	return no
}

func describe(name string, n scheduler.Node) []termview.Cell {
	r := []termview.Cell{
		nameCol:      {Text: value(name)},
		versionCol:   {Text: value(n.Version), Style: termview.Accent},
		orderCol:     {Text: strconv.FormatUint(uint64(n.Order), 10), Style: termview.Muted},
		effectiveCol: {Text: strconv.FormatUint(uint64(n.EffectiveOrder), 10)},
		decisionCol:  {Text: value(string(n.Decision.Kind)), Style: termview.Muted},
		gateCol:      {Text: flag(n.Gate, "Open", "Closed"), Style: termview.Muted},
		convergedCol: {Text: flag(n.Converged, "Yes", "No"), Style: termview.Muted},
		reasonCol:    {Text: value(n.Decision.Reason), Style: termview.Muted},
	}
	if n.Order != n.EffectiveOrder {
		r[effectiveCol].Style = termview.Accent
	}

	switch n.Decision.Kind {
	case "":
		// Before the first decision the controller emits zero values for both flags.
		r[gateCol].Text = "-"
		r[convergedCol].Text = "-"
	case scheduler.Enable:
		r[decisionCol].Style = termview.Green
		r[gateCol].Style = ""

		if n.Converged != nil && !*n.Converged {
			r[convergedCol].Style = termview.Yellow
			if n.Gate != nil && !*n.Gate {
				r[gateCol].Style = termview.Yellow
			}
		}
	case scheduler.Forbid:
		r[decisionCol].Style = "35"
	}

	return r
}

// Render orders packages by effective level, then by name within a level.
func Render(snapshot scheduler.Snapshot, opts termview.Options) string {
	if opts.Width <= 0 {
		opts.Width = 100
	}

	names := slices.SortedFunc(maps.Keys(snapshot.Nodes), func(a, b string) int {
		return cmp.Or(cmp.Compare(snapshot.Nodes[a].EffectiveOrder, snapshot.Nodes[b].EffectiveOrder), cmp.Compare(a, b))
	})

	var out strings.Builder

	heading := opts.Row(&out, "", 0)
	heading.Field("", "1", "Scheduler")

	count := fmt.Sprintf("%d entries", len(names))
	if len(names) == 1 {
		count = "1 entry"
	}

	heading.Field("  ·  ", "", count)

	paused := flag(snapshot.Paused, "Yes", "No")

	style := ""
	if snapshot.Paused != nil && *snapshot.Paused {
		style = termview.Yellow
	}

	heading.Field("  ·  ", termview.Muted, "Paused")
	heading.Field(" ", style, paused)
	out.WriteByte('\n')

	if len(names) == 0 {
		return out.String()
	}

	rows := make([][]termview.Cell, 0, len(names))
	for _, name := range names {
		rows = append(rows, describe(name, snapshot.Nodes[name]))
	}

	labels := []string{"NAME", "VERSION", "ORDER", "EFFECTIVE", "DECISION", "GATE", "CONVERGED", "REASON"}
	if opts.Width < 120 {
		labels[effectiveCol] = "EFF"
	}

	if opts.Width < 100 {
		labels[orderCol] = ""
		labels[convergedCol] = "CONV"
	}

	table := termview.Table{
		Labels:     labels,
		RightAlign: []int{orderCol, effectiveCol},
		SpaceAfter: []int{nameCol, convergedCol, orderCol, versionCol, effectiveCol, decisionCol, gateCol},
	}

	out.WriteByte('\n')

	if !table.Write(&out, opts, rows) {
		for i, name := range names {
			if i > 0 {
				out.WriteByte('\n')
			}

			out.WriteString(RenderNode(name, snapshot.Nodes[name], opts))
		}
	}

	return out.String()
}
