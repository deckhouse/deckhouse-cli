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

// Package view renders a snapshot of the Module v2 hook queues.
package view

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/rivo/uniseg"

	"github.com/deckhouse/deckhouse-cli/internal/hookqueue"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

// Render keeps package and queue names stable during a watch. Tasks follow the controller's order.
func Render(snapshot hookqueue.Snapshot, opts termview.Options, showEmpty bool) string {
	if opts.Width <= 0 {
		opts.Width = 100
	}

	r := renderer{Options: opts}

	var rows []queue

	counts := make(map[string]int)
	total, waiting := 0, 0

	for _, owner := range slices.Sorted(maps.Keys(snapshot.Lanes)) {
		queues := snapshot.Lanes[owner]
		for _, name := range slices.Sorted(maps.Keys(queues)) {
			q := describe(owner, name, queues[name])
			total++
			counts[q.state]++

			waiting += q.waiting
			if q.state != "idle" || showEmpty {
				rows = append(rows, q)
			}
		}
	}

	r.heading(counts, total, waiting)

	for i, q := range rows {
		if i == 0 || q.owner != rows[i-1].owner {
			r.out.WriteByte('\n')
			line := r.Options.Row(&r.out, "  ", 0)
			line.Field("", "1", q.owner)
			r.out.WriteByte('\n')
		} else {
			r.out.WriteString(r.Color.Paint(termview.Muted, "│") + "\n")
		}

		last := i+1 == len(rows) || rows[i+1].owner != q.owner
		r.branch(q, last)
	}

	return r.out.String()
}

type renderer struct {
	termview.Options
	out strings.Builder
}

func (r *renderer) heading(counts map[string]int, total, waiting int) {
	line := r.Options.Row(&r.out, "", 0)

	switch {
	case total == 0:
		line.Field("", "1", "No hook queues")
	case counts["idle"] == total:
		line.Field("", "1", "All hook queues idle")
		line.Field(" ", termview.Muted, fmt.Sprintf("(%d)", total))
	default:
		line.Field("", "1", "Hook queues")

		add := func(n int, style, format string) {
			if n > 0 {
				line.Field("   ", style, fmt.Sprintf(format, n))
			}
		}

		add(counts["running"], termview.Green, "● %d running")
		add(counts["retrying"], termview.Red, "× %d retrying")
		add(counts["throttled"], termview.Yellow, "○ %d throttled")
		add(counts["stopping"], termview.Muted, "%d stopping")
		add(counts["queued"], termview.Yellow, "%d queued")
		add(counts["idle"], termview.Muted, "%d idle")
		line.Field("   ", termview.Yellow, count(waiting, "task")+" waiting")
	}

	r.out.WriteByte('\n')
}

func (r *renderer) branch(q queue, last bool) {
	edge, pad := "├─", "│   "
	if last {
		edge, pad = "└─", "    "
	}

	mark, style := q.marker()
	line := r.marked(edge, pad, mark, style)
	line.Field("", style, q.name)

	switch {
	case q.state == "idle":
		line.Field(" · ", termview.Muted, "idle")
	case q.waiting > 0:
		line.Field(" · ", termview.Muted, strconv.Itoa(q.waiting)+" waiting")
	case len(q.tasks) == 0:
		line.Field(" · ", termview.Muted, q.state)
	}

	r.out.WriteByte('\n')

	longest := 0
	for _, t := range q.tasks {
		longest = max(longest, uniseg.StringWidth(t.hook))
	}

	digits := len(strconv.Itoa(len(q.tasks)))

	indent := pad + strings.Repeat(" ", digits+4)
	for i, t := range q.tasks {
		prefix := pad + fmt.Sprintf("%*d. ", digits, i+1)
		line := r.marked(prefix, indent, t.mark, t.style)

		hook := t.hook
		if uniseg.StringWidth(indent)+longest+3+uniseg.StringWidth(t.status) <= r.Width {
			hook += strings.Repeat(" ", longest-uniseg.StringWidth(hook))
		}

		line.Field("", t.style, hook)
		line.Field(" · ", "", t.status)
		line.Field(" · ", termview.Muted, t.detail)
		r.out.WriteByte('\n')

		if i == 0 && q.diagnostic != "" {
			r.Diagnostic(&r.out, indent, q.diagnostic)
		}
	}

	if q.more > 0 {
		r.out.WriteString(r.Color.Paint(termview.Muted, pad))
		line := r.Options.Row(&r.out, pad, uniseg.StringWidth(pad))
		line.Field("", termview.Muted, fmt.Sprintf("… %d more waiting", q.more))
		r.out.WriteByte('\n')
	}
}

func (r *renderer) marked(prefix, pad, mark, style string) termview.Row {
	r.out.WriteString(r.Color.Paint(termview.Muted, prefix))
	r.out.WriteString(r.Color.Paint(style, mark+" "))

	return r.Options.Row(&r.out, pad, uniseg.StringWidth(prefix)+2)
}
