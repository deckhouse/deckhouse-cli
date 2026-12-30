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
	"cmp"
	"fmt"
	"strconv"
	"strings"

	"github.com/deckhouse/deckhouse-cli/internal/packages"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

// RenderPackage uses the single-package response. Without an activated object
// the controller does not identify whether the package is an application or a module.
func RenderPackage(name string, p packages.Package, opts termview.Options) string {
	kind := ""
	if p.Info != nil {
		kind = "module"
		if p.Info.Namespace != "" {
			kind = "app"
		}
	}

	if opts.Width <= 0 {
		opts.Width = 100
	}

	return describe(kind, name, p).details(opts)
}

type details struct {
	out  strings.Builder
	opts termview.Options
}

func (d *details) field(label string, v termview.Cell) {
	d.opts.Detail(&d.out, 22, label, v)
}

func (d *details) message(message, style string) {
	for line := range strings.SplitSeq(message, "\n") {
		if s := termview.Plain(line); s != "" {
			d.field("", termview.Cell{Text: s, Style: style})
		}
	}
}

func (d *details) section(title string) {
	d.out.WriteByte('\n')
	line := d.opts.Row(&d.out, "", 0)
	line.Field("", "1", title)
	d.out.WriteByte('\n')
}

func (r entry) details(opts termview.Options) string {
	d := details{opts: opts}
	o, c, u := r.pkg.Observed, r.pkg.Report.Current, r.pkg.Report.Candidate

	kind := "Package"
	switch r.kind {
	case "app":
		kind = "Application"
	case "module":
		kind = "Module"
	}

	heading := opts.Row(&d.out, "", 0)
	heading.Field("", termview.Muted, kind)
	heading.Field("  ", "1", r.name)
	heading.Field("  ", r.version.Style, r.version.Text)
	d.out.WriteString("\n\n")

	if c.Decision != nil && c.Decision.Reason != "" {
		r.enabled.Text += "  " + termview.Plain(c.Decision.Reason)
	}

	d.field("Enabled", r.enabled)

	if c.Decision != nil {
		d.message(c.Decision.Message, "")
	}

	if r.pkg.Info == nil {
		r.running.Text += "  No active version"
	}

	d.field("Running", r.running)

	if c.Maintenance != "" {
		d.field("Maintenance", cell(c.Maintenance, termview.Yellow))
	}

	d.field("Workloads", r.workloads)
	d.message(o.Health.Message, r.workloads.Style)

	if o.Probe != nil {
		probe := cell("Ready", termview.Green)
		if !o.Probe.Ready {
			probe = cell("Failed", termview.Red)
		}

		d.field("Readiness probe", probe)
		d.message(o.Probe.Message, probe.Style)
	}

	if u.Version != "" || u.DevTag != "" || u.Step != "" || u.Blocked != "" {
		d.section(strings.TrimSpace("Candidate  " + termview.Plain(cmp.Or(u.Version, u.DevTag))))

		color := ""

		if u.Blocked != "" {
			d.field("Blocked", cell(u.Blocked, termview.Yellow))
		}

		if u.Step != "" {
			color = termview.Red
			d.field("Failed step", cell(u.Step, color))
		}

		if u.Reason != "" && u.Reason != u.Blocked {
			d.field("Reason", cell(u.Reason, color))
		}

		d.message(u.Message, color)
	}

	failedHook := r.hookFailure()
	if failedHook {
		d.hooks(r)
	}

	d.lifecycle(r)

	if !failedHook && (r.pkg.Info != nil || len(r.pkg.Lanes) > 0) {
		d.hooks(r)
	}

	return d.out.String()
}

func (d *details) lifecycle(r entry) {
	d.section("Lifecycle")

	report := r.pkg.Report
	if report.Removed {
		d.field("Removed", cell("Yes", termview.Muted))
	}

	if report.RemoveError != "" || report.Current.DeleteFailed {
		d.field("Removal", cell("ReleaseDeleteFailed", termview.Red))
		d.message(report.RemoveError, termview.Red)
	}

	condition := func(label string, c packages.Condition) {
		status := cmp.Or(c.Status, "-")
		if c.Reason != "" {
			status += "  " + c.Reason
		}

		color := r.conditionColor(c)
		d.field(label, cell(status, color))
		d.message(c.Message, color)
	}

	current := report.Current
	condition("Configured", current.Configured)

	if r.changedRevision() {
		d.field("Last operation", cell(current.Version, termview.Accent))
	}

	condition("Hooks processed", current.HooksProcessed)
	condition("Manifests applied", current.ManifestsApplied)

	progress := r.pkg.Observed.Tracking
	if progress.Completed > 0 || progress.Remaining > 0 {
		d.field("Resource operations", cell(fmt.Sprintf("%d complete, %d remaining", progress.Completed, progress.Remaining), termview.Accent))
	}

	condition("Installed", current.Installed)
}

func (d *details) hooks(r entry) {
	d.section("Hooks and queues")

	p := r.pkg
	if p.Info != nil {
		d.field("Registered hooks", cell(strconv.Itoa(len(p.Info.Hooks)), ""))
	}

	idle := 0

	for _, l := range p.Lanes {
		if l.State == "idle" {
			idle++
		}
	}

	d.field("Queues", cell(fmt.Sprintf("%d total, %d idle, %d waiting", len(p.Lanes), idle, r.waiting()), ""))

	failure := p.Observed.HookFailure
	if failure != nil {
		d.field("Hook failure", cell(cmp.Or(failure.Reason, "Failed"), termview.Red))

		if failure.Hook != "" {
			d.field("Hook", cell(failure.Hook, ""))
		}
	}

	for _, l := range p.Lanes {
		if l.State == "idle" && l.Failure == "" {
			continue
		}

		d.field("Queue", cell(l.Queue, ""))

		color := termview.Accent
		if l.State == "retrying" || l.Failure != "" {
			color = termview.Yellow
		}

		d.field("State", cell(fmt.Sprintf("%s  ·  %d waiting", l.State, l.Waiting), color))
		d.message(l.Failure, termview.Red)

		if failure != nil && l.Failure == failure.Message {
			failure = nil
		}
	}

	if failure != nil {
		d.message(failure.Message, termview.Red)
	}
}
