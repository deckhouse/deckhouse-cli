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

package view

import (
	"maps"
	"slices"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/scheduler"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

// RenderNode shows one package. The named endpoint has no global pause flag or live blocker list.
func RenderNode(name string, n scheduler.Node, opts termview.Options) string {
	if opts.Width <= 0 {
		opts.Width = 100
	}

	var out strings.Builder

	r := describe(name, n)
	line := opts.Row(&out, "", 0)
	line.Field("", "1", r[nameCol].Text)
	line.Field(" ", termview.Accent, r[versionCol].Text)
	out.WriteString("\n\n")

	field := func(label string, v termview.Cell) { opts.Detail(&out, 20, label, v) }
	field("Decision", r[decisionCol])

	if s := termview.Plain(n.Decision.Reason); s != "" {
		field("Reason", termview.Cell{Text: s})
	}

	if s := termview.Plain(n.Decision.Message); s != "" {
		field("Message", termview.Cell{Text: s})
	}

	if n.Decision.Kind == "" {
		out.WriteString("  ")
		line = opts.Row(&out, "  ", 2)
		line.Field("", termview.Yellow, "No decision yet. Check the full dump for scheduler state.")
		out.WriteByte('\n')
	}

	out.WriteByte('\n')
	field("Order", r[orderCol])
	field("Effective order", r[effectiveCol])
	field("Gate", r[gateCol])
	field("Converged", r[convergedCol])

	out.WriteString("\n  ")
	line = opts.Row(&out, "  ", 2)
	line.Field("", "1", "Dependencies")

	if len(n.Dependencies) == 0 {
		line.Field("  ", termview.Muted, "none")
	}

	out.WriteByte('\n')

	for i, dep := range slices.Sorted(maps.Keys(n.Dependencies)) {
		spec := n.Dependencies[dep]

		edge, pad := "  ├─ ", "  │  "
		if i == len(n.Dependencies)-1 {
			edge, pad = "  └─ ", "     "
		}

		constraint := termview.Plain(spec.Constraint)
		if constraint == "" {
			constraint = "any version"
		}

		kind := "required"
		if spec.Optional {
			kind = "optional"
		}

		out.WriteString(opts.Color.Paint(termview.Muted, edge))
		line = opts.Row(&out, pad, 5)
		line.Field("", "", value(dep))
		line.Field("  ", termview.Accent, constraint)
		line.Field("  ", termview.Muted, kind)
		out.WriteByte('\n')
	}

	if len(n.Subscriptions) > 0 {
		subs := slices.Clone(n.Subscriptions)
		slices.Sort(subs)
		out.WriteByte('\n')
		field("Subscriptions", termview.Cell{Text: termview.Plain(strings.Join(subs, ", "))})
	}

	return out.String()
}
