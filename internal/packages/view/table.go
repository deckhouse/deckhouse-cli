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

// Package view formats package diagnostics without fetching controller data.
package view

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/packages"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

type entry struct {
	name      string
	kind      string
	pkg       packages.Package
	version   termview.Cell
	enabled   termview.Cell
	running   termview.Cell
	workloads termview.Cell
}

func cell(text, style string) termview.Cell {
	text = termview.Plain(text)
	if text == "" {
		return termview.Cell{Text: "-", Style: termview.Muted}
	}

	return termview.Cell{Text: text, Style: style}
}

func describe(kind, name string, p packages.Package) entry {
	if p.Report == nil {
		p.Report = &packages.Report{}
	}

	r := entry{
		name:      termview.Plain(name),
		kind:      kind,
		pkg:       p,
		version:   cell(p.Report.CurrentVersion, termview.Accent),
		enabled:   cell("", ""),
		running:   cell("", ""),
		workloads: cell(p.Observed.Health.State, ""),
	}

	decision := p.Report.Current.Decision
	if decision != nil {
		r.enabled = cell("No", termview.Muted)
		if decision.Enabled {
			r.enabled = cell("Yes", "")
		}
	}

	if p.Info != nil && p.Info.Running != nil {
		switch {
		case *p.Info.Running:
			r.running = cell("Yes", termview.Green)
		case decision != nil && decision.Enabled:
			r.running = cell("No", termview.Yellow)
		default:
			r.running = cell("No", termview.Muted)
		}
	}

	switch {
	case p.Observed.NoWorkloads:
		r.workloads = cell("None", termview.Muted)
	case p.Observed.Health.State == "Ready":
		r.workloads.Style = termview.Green
	case p.Observed.Health.State == "Progressing":
		r.workloads.Style = termview.Yellow
	case p.Observed.Health.State == "Degraded":
		r.workloads.Style = termview.Red
	}

	return r
}

func (r entry) row() []termview.Cell {
	notes := r.notes()
	fields := make([]termview.Cell, 0, 6+len(notes))
	fields = append(fields, cell(r.kind, termview.Muted), cell(r.name, ""), r.version, r.enabled, r.running, r.workloads)

	return append(fields, notes...)
}

func (r entry) changedRevision() bool {
	report := r.pkg.Report
	return report.Current.Version != "" && report.CurrentVersion != "" && report.Current.Version != report.CurrentVersion
}

func (r entry) waiting() int {
	total := 0
	for _, l := range r.pkg.Lanes {
		total += l.Waiting
	}

	return total
}

func (r entry) hookFailure() bool {
	return r.pkg.Observed.HookFailure != nil || slices.ContainsFunc(r.pkg.Lanes, func(l packages.Lane) bool {
		return l.State == "retrying" || l.Failure != ""
	})
}

func (r entry) conditionColor(c packages.Condition) string {
	decision := r.pkg.Report.Current.Decision
	switch {
	case c.Status == "True":
		return termview.Green
	case c.Status != "False" || c.Reason == "Disabled":
		return termview.Muted
	case c.Reason == "ApplyingManifests" || decision != nil && !decision.Enabled:
		return termview.Yellow
	default:
		return termview.Red
	}
}

func (r entry) notes() []termview.Cell {
	report, o := r.pkg.Report, r.pkg.Observed
	current, update := report.Current, report.Candidate

	var reasons []termview.Cell

	add := func(reason, color string) {
		v := cell(reason, color)
		if !slices.Contains(reasons, v) {
			reasons = append(reasons, v)
		}
	}

	if o.HookFailure != nil {
		add(cmp.Or(o.HookFailure.Reason, "HookFailed"), termview.Red)
	} else if r.hookFailure() {
		add("Queue failed", termview.Red)
	}

	if o.Probe != nil && !o.Probe.Ready {
		add("Probe failed", termview.Red)
	}

	if report.RemoveError != "" || current.DeleteFailed {
		add("ReleaseDeleteFailed", termview.Red)
	}

	if report.Removed {
		add("Removed", termview.Muted)
	}

	for _, c := range []packages.Condition{current.Configured, current.HooksProcessed, current.ManifestsApplied, current.Installed} {
		if c.Status != "False" || c.Reason == "Disabled" {
			continue
		}

		reason := cmp.Or(c.Reason, "Operation failed")
		if reason == "ApplyingManifests" && o.Tracking.Remaining > 0 {
			reason = fmt.Sprintf("Applying %d/%d", o.Tracking.Completed, o.Tracking.Completed+o.Tracking.Remaining)
		}

		add(reason, r.conditionColor(c))
	}

	if update.Step != "" {
		add(cmp.Or(update.Reason, "Update failed"), termview.Red)
	}

	if update.Blocked != "" {
		add(update.Blocked, termview.Yellow)
	}

	if current.Maintenance != "" {
		add("Maintenance", termview.Yellow)
	}

	if r.changedRevision() {
		add("Revision changed", termview.Accent)
	}

	if r.pkg.Info == nil && len(reasons) == 0 {
		add("No active version", termview.Muted)
	}

	if count := r.waiting(); count > 0 {
		add(fmt.Sprintf("%d waiting", count), termview.Accent)
	}

	if len(reasons) == 0 {
		add("-", termview.Muted)
	}

	return reasons
}

func count(n int, noun string) string {
	if n != 1 {
		noun += "s"
	}

	return fmt.Sprintf("%d %s", n, noun)
}

// Render lists applications first, then modules, with each group sorted by name.
func Render(snapshot packages.Snapshot, opts termview.Options) string {
	if opts.Width <= 0 {
		opts.Width = 100
	}

	entries := make([]entry, 0, len(snapshot.Modules)+len(snapshot.Apps))
	running := 0
	appendGroup := func(kind string, group map[string]packages.Package) {
		for _, name := range slices.Sorted(maps.Keys(group)) {
			p := group[name]

			entries = append(entries, describe(kind, name, p))
			if p.Info != nil && p.Info.Running != nil && *p.Info.Running {
				running++
			}
		}
	}
	appendGroup("app", snapshot.Apps)
	appendGroup("module", snapshot.Modules)

	var out strings.Builder

	heading := opts.Row(&out, "", 0)
	heading.Field("", "1", "Packages")
	heading.Field("  ·  ", "", count(len(snapshot.Modules), "module"))
	heading.Field("  ·  ", "", count(len(snapshot.Apps), "app"))
	heading.Field("  ·  ", termview.Green, fmt.Sprintf("%d running", running))
	out.WriteByte('\n')

	if len(entries) == 0 {
		return out.String()
	}

	table := termview.Table{
		Labels:     []string{"KIND", "NAME", "VERSION", "ENABLED", "RUNNING", "WORKLOADS", "NOTES"},
		SpaceAfter: []int{0, 1, 2, 3, 4, 5},
	}
	if opts.Width < 100 {
		table.Labels[3] = "ON"
		table.Labels[4] = "RUN"
		table.SpaceAfter = nil
	}

	rows := make([][]termview.Cell, 0, len(entries))
	for _, r := range entries {
		rows = append(rows, r.row())
	}

	out.WriteByte('\n')

	if !table.Write(&out, opts, rows) {
		for i, r := range entries {
			if i > 0 {
				out.WriteByte('\n')
			}

			out.WriteString(r.details(opts))
		}
	}

	return out.String()
}
