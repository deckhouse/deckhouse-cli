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

package termview

import (
	"cmp"
	"slices"
	"strings"

	"github.com/rivo/uniseg"
)

// Cell holds plain text and a trusted style. Widths are measured before coloring.
type Cell struct {
	Text  string
	Style string
}

// Table describes a terminal table. Empty labels hide columns on narrow screens.
type Table struct {
	Labels     []string
	RightAlign []int
	// SpaceAfter lists columns in order of preference for an extra space.
	SpaceAfter []int
}

// Write appends a table, or returns false if even the headings would not fit.
// The final column groups all remaining cells as a comma-separated list.
// Its entries move to the next line as a whole when possible.
func (spec Table) Write(out *strings.Builder, opts Options, rows [][]Cell) bool {
	cols, ok := spec.layout(rows, opts.Width)
	if !ok {
		return false
	}

	header := make([]Cell, len(cols))
	for i, col := range cols {
		header[i] = Cell{Text: col.label, Style: Muted}
	}

	cols.write(out, opts.Color, header)

	for _, r := range rows {
		cols.write(out, opts.Color, slices.Clone(r))
	}

	return true
}

type column struct {
	label string
	width int
	gap   int
	right bool
}

type layout []column

// Each visible column needs at least its label and one space before the next column.
func (spec Table) layout(rows [][]Cell, width int) (layout, bool) {
	labels := spec.Labels
	t := make(layout, len(labels))

	var grow []int

	spare := width

	for i, label := range labels {
		if label == "" {
			continue
		}

		col := column{label: label, width: len(label)}

		col.right = slices.Contains(spec.RightAlign, i)
		if i != len(labels)-1 {
			col.gap = 1
		}

		spare -= col.width + col.gap

		for _, r := range rows {
			cells := uniseg.StringWidth(r[i].Text)
			if i == len(labels)-1 {
				for _, extra := range r[i+1:] {
					cells += 2 + uniseg.StringWidth(extra.Text)
				}
			}

			col.width = max(col.width, cells)
		}

		if col.width > len(label) {
			grow = append(grow, i)
		}

		t[i] = col
	}

	if spare < 0 {
		return t, false
	}

	// Fit short values first. Long names and reasons share the remaining space.
	extra := func(i int) int { return t[i].width - len(t[i].label) }

	slices.SortFunc(grow, func(a, b int) int { return cmp.Compare(extra(a), extra(b)) })

	for pos, i := range grow {
		grant := min(extra(i), spare/(len(grow)-pos))
		t[i].width = len(t[i].label) + grant
		spare -= grant
	}

	for _, i := range spec.SpaceAfter {
		if spare > 0 && t[i].gap != 0 {
			t[i].gap++
			spare--
		}
	}

	return t, true
}

func (t layout) write(out *strings.Builder, palette Palette, r []Cell) {
	last := len(t) - 1

	var suffix strings.Builder

	lineOpts := Options{Width: t[last].width, Color: palette}
	tail := lineOpts.Row(&suffix, "", 0)

	separator := ""
	for _, c := range r[last:] {
		tail.Field(separator, c.Style, c.Text)
		separator = ", "
	}

	remaining := suffix.String()

	for {
		var line strings.Builder

		more := false

		for i, col := range t[:last] {
			if col.width == 0 {
				continue
			}

			part, rest := SplitLine(r[i].Text, col.width)
			r[i].Text = rest
			more = more || rest != ""
			pad := strings.Repeat(" ", max(0, col.width-uniseg.StringWidth(part)))

			text := palette.Paint(r[i].Style, part)
			if col.right {
				line.WriteString(pad + text)
			} else {
				line.WriteString(text + pad)
			}

			line.WriteString(strings.Repeat(" ", col.gap))
		}

		part, rest, _ := strings.Cut(remaining, "\n")
		remaining = rest

		line.WriteString(part)
		out.WriteString(strings.TrimRight(line.String(), " "))
		out.WriteByte('\n')

		if !more && remaining == "" {
			return
		}
	}
}

// Detail aligns a label with its wrapped value. Narrow terminals use a single indent.
func (o Options) Detail(out *strings.Builder, start int, label string, v Cell) {
	indent := "  "
	l := o.Row(out, indent, len(indent))
	out.WriteString(indent)
	l.Field("", Muted, label)

	if o.Width >= start+12 && start >= len(indent)+len(label) {
		out.WriteString(strings.Repeat(" ", start-len(indent)-len(label)))
		l = o.Row(out, strings.Repeat(" ", start), start)
		l.Field("", v.Style, v.Text)
	} else {
		l.Field("  ", v.Style, v.Text)
	}

	out.WriteByte('\n')
}
