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

// Package view renders one convergence snapshot as a terminal tree.
package view

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rivo/uniseg"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

type renderer struct {
	termview.Options
	out strings.Builder
}

// Render leaves the snapshot intact. Width and color come from the caller.
func Render(s converge.Snapshot, opts termview.Options) (string, error) {
	if opts.Width <= 0 {
		opts.Width = 100
	}

	r := renderer{Options: opts}

	title, counts := s.Progress()
	if title == converge.PhaseConverged {
		if opts.Color == termview.LimitedColor {
			return opts.Color.Paint(termview.Green, "✓") + " " + title + "\n", nil
		}

		return opts.Color.Paint("1;32", "✓ "+title) + "\n", nil
	}

	roots, err := forest(s.Packages)
	if err != nil {
		return "", err
	}

	r.heading(s, title, counts)

	for i, root := range roots {
		if i == 0 || root.height > 0 || roots[i-1].height > 0 || root.pkg.State() != roots[i-1].pkg.State() {
			r.out.WriteByte('\n')
		}

		r.branch(root, "", "")
	}

	return r.out.String(), nil
}

func (r *renderer) heading(s converge.Snapshot, title string, counts converge.Counts) {
	style := "1"

	switch title {
	case converge.PhasePaused:
		style = "1;33"
	case converge.PhaseBlocked:
		style = "1;31"
	}

	r.out.WriteString(r.Color.Paint(style, title))
	used := len(title)

	if s.DurationSeconds != nil {
		elapsed := (time.Duration(*s.DurationSeconds) * time.Second).String() + " elapsed"
		used = r.headingPart(used, len(elapsed), r.Color.Paint(termview.Muted, elapsed))
	}

	if len(s.Packages) > 0 {
		labels, width := r.counters(counts)
		r.headingPart(used, width, labels)
	}

	r.out.WriteByte('\n')
}

func (r *renderer) headingPart(used, width int, text string) int {
	if used+3+width > r.Width {
		r.out.WriteString("\n" + text)
		return width
	}

	r.out.WriteString("   " + text)

	return used + 3 + width
}

// Keep the counters together even when the heading needs a line of its own.
func (r *renderer) counters(counts converge.Counts) (string, int) {
	var labels []string

	width := 0

	add := func(state converge.State, count int) {
		style := styles[state]

		label := fmt.Sprintf("%d %s", count, style.label)
		if state == converge.Failed && count > 1 {
			label += "s"
		}

		width += 2 + len(label)
		if r.Color == termview.LimitedColor {
			labels = append(labels, r.Color.Paint(style.color, style.symbol)+" "+label)
		} else {
			labels = append(labels, r.Color.Paint(style.color, style.symbol+" "+label))
		}
	}

	add(converge.Running, counts.Running)
	add(converge.Waiting, counts.Waiting)

	if counts.Failed > 0 {
		add(converge.Failed, counts.Failed)
	}

	gap := "   "
	if width+3*(len(labels)-1) > r.Width {
		gap = " "
	}

	if width+len(labels)-1 > r.Width {
		return strings.Join(labels, "\n"), r.Width
	}

	return strings.Join(labels, gap), width + len(gap)*(len(labels)-1)
}

func (r *renderer) row(n *node, guide, pad string) {
	pkg := n.pkg
	state := pkg.State()
	style := styles[state]
	r.out.WriteString(r.Color.Paint(termview.Muted, guide) + r.Color.Paint(style.color, style.symbol) + " ")

	line := r.Options.Row(&r.out, pad, uniseg.StringWidth(guide)+2)
	line.Field("", nameStyle(r.Color, n), termview.Plain(n.name))
	line.Field(" ", termview.Accent, termview.Plain(pkg.Version))

	switch state {
	case converge.Running:
		line.Field(" · ", "", stepLabel(termview.Plain(pkg.Step)))
	case converge.Waiting:
		if pkg.WaitingForHooks {
			line.Field(" ", termview.Yellow, "hooks synchronization")
		}
	case converge.Failed:
		if pkg.RetryInSeconds > 0 {
			line.Field(" · ", "", fmt.Sprintf("retry in %ds", pkg.RetryInSeconds))
		}
	}

	// A root can still wait on modules absent from the snapshot.
	if n.depth == 0 && len(pkg.WaitsFor) > 0 && !pkg.WaitingForHooks {
		line.Field(" ", termview.Yellow, "needs "+termview.Plain(slices.Min(pkg.WaitsFor)))
	}

	r.out.WriteByte('\n')

	if state == converge.Failed {
		r.Diagnostic(&r.out, pad, pkg.Error)
	}
}

func stepLabel(step string) string {
	switch step {
	case "startHooks":
		return "synchronizing hooks"
	case "onStartup", "beforeHelm", "afterHelm", "beforeAll":
		return "running hooks (" + step + ")"
	case "apply":
		return "applying manifests"
	case "reapply":
		return "reapplying manifests"
	case "ensureCRDs":
		return "ensuring CRDs"
	case "publish":
		return "publishing global values"
	case "ensureWebhooks":
		return "ensuring webhooks"
	default:
		return step
	}
}
