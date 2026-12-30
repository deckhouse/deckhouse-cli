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

	"github.com/deckhouse/deckhouse-cli/internal/packages"
	"github.com/deckhouse/deckhouse-cli/internal/packages/view"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func ready() packages.Package {
	ok := packages.Condition{Status: "True"}
	return packages.Package{
		Info: &packages.Info{Running: new(true), Hooks: []string{"hooks/sync.go"}},
		Report: &packages.Report{
			CurrentVersion: "v1.0.34",
			Current: packages.Current{
				Version:    "v1.0.34",
				Decision:   &packages.Decision{Enabled: true},
				Configured: ok, HooksProcessed: ok, ManifestsApplied: ok, Installed: ok,
			},
		},
		Observed: packages.Observation{Health: packages.Health{State: "Ready"}},
	}
}

func TestPackageList(t *testing.T) {
	app := ready()
	app.Info.Namespace = "team-a"
	app.Report.Current.Maintenance = "NoResourceReconciliation"
	disabled := ready()
	disabled.Report.Current.Decision = &packages.Decision{Reason: "DisabledByBundle"}
	disabled.Info.Running = new(false)
	disabled.Report.Current.Configured = packages.Condition{Status: "False", Reason: "SettingsInvalid"}
	disabled.Report.Current.Installed = packages.Condition{Status: "False", Reason: "Disabled"}
	disabled.Observed = packages.Observation{}
	withoutInfo := packages.Package{Report: &packages.Report{Current: packages.Current{Decision: &packages.Decision{}}}}
	noWorkloads := ready()
	noWorkloads.Observed = packages.Observation{NoWorkloads: true}
	s := packages.Snapshot{
		Apps:    map[string]packages.Package{"team-a.app": app},
		Modules: map[string]packages.Package{"flant-integration": withoutInfo, "engine": noWorkloads, "csi-vsphere": disabled},
	}

	table := view.Render(s, termview.Options{})
	require.Equal(t, view.Render(s, termview.Options{Width: 100}), table)
	require.Equal(t, `Packages  ·  3 modules  ·  1 app  ·  2 running

KIND    NAME               VERSION  ENABLED  RUNNING  WORKLOADS  NOTES
app     team-a.app         v1.0.34  Yes      Yes      Ready      Maintenance
module  csi-vsphere        v1.0.34  No       No       -          SettingsInvalid
module  engine             v1.0.34  Yes      Yes      None       -
module  flant-integration  -        No       -        -          No active version
`, table)
	compact := view.Render(s, termview.Options{Width: 80})
	require.Equal(t, strings.Fields("KIND NAME VERSION ON RUN WORKLOADS NOTES"), strings.Fields(strings.Split(compact, "\n")[2]))
	require.Equal(t, "Packages  ·  0 modules  ·  0 apps  ·  0 running\n", view.Render(packages.Snapshot{}, termview.Options{}))

	named := view.RenderPackage("team-a.app", app, termview.Options{})
	require.Contains(t, named, "Application  team-a.app  v1.0.34")
	require.Contains(t, named, "Maintenance         NoResourceReconciliation")
	named = view.RenderPackage("flant-integration", withoutInfo, termview.Options{})
	require.True(t, strings.HasPrefix(named, "Package  flant-integration  -\n"))
	require.Contains(t, named, "Running             -  No active version")
	require.NotContains(t, named, "Registered hooks")
}

func TestFailureIsIndependentOfWorkloadHealth(t *testing.T) {
	p := ready()
	p.Observed.HookFailure = &packages.HookFailure{Hook: "hooks/sync.go", Reason: "EventHookFailed", Message: "Kubernetes API request timed out"}
	p.Lanes = []packages.Lane{
		{Queue: "idle", State: "idle"},
		{Queue: "main", State: "retrying", Waiting: 2, Failure: p.Observed.HookFailure.Message},
		{Queue: "sync", State: "running", Waiting: 33},
	}
	table := view.Render(packages.Snapshot{Modules: map[string]packages.Package{"prometheus": p}}, termview.Options{})
	require.Contains(t, table, "Ready")
	require.Contains(t, table, "EventHookFailed, 35 waiting")
	require.NotContains(t, table, p.Observed.HookFailure.Message)
	colored := view.Render(packages.Snapshot{Modules: map[string]packages.Package{"monitoring-kubernetes": p}}, termview.Options{Width: 80, Color: termview.FullColor})
	require.Contains(t, colored, "\x1b[31mEventHookFailed\x1b[0m\n")
	require.Contains(t, colored, "\x1b[38;5;110m35 waiting\x1b[0m")
	named := view.RenderPackage("prometheus", p, termview.Options{})
	require.Equal(t, `Module  prometheus  v1.0.34

  Enabled             Yes
  Running             Yes
  Workloads           Ready

Hooks and queues
  Registered hooks    1
  Queues              3 total, 1 idle, 35 waiting
  Hook failure        EventHookFailed
  Hook                hooks/sync.go
  Queue               main
  State               retrying  ·  2 waiting
                      Kubernetes API request timed out
  Queue               sync
  State               running  ·  33 waiting

Lifecycle
  Configured          True
  Hooks processed     True
  Manifests applied   True
  Installed           True
`, named)
}

func TestCandidateAndActiveVersion(t *testing.T) {
	p := ready()
	p.Report.CurrentVersion = "v1.0.35"
	p.Info.Running = new(false)
	p.Report.Candidate = packages.Candidate{Version: "v1.0.36", Blocked: "WaitingWindow", Message: "Next window at 02:00 UTC"}
	p.Report.Current.ManifestsApplied = packages.Condition{Status: "False", Reason: "ApplyingManifests"}
	p.Observed.Tracking = packages.Tracking{Completed: 8, Remaining: 3}
	p.Observed.Health.State = "Progressing"

	snapshot := packages.Snapshot{Modules: map[string]packages.Package{"prometheus": p}}
	opts := termview.Options{Width: 120, Color: termview.FullColor}
	table := view.Render(snapshot, opts)
	require.Contains(t, table, "v1.0.35")
	require.NotContains(t, table, "v1.0.36")
	require.Contains(t, view.Render(snapshot, termview.Options{Width: 120}), "Applying 8/11, WaitingWindow, Revision changed")
	require.NotContains(t, table, "\x1b[31m")
	named := view.RenderPackage("prometheus", p, termview.Options{})
	require.Contains(t, named, "Candidate  v1.0.36")
	require.Contains(t, named, "Last operation      v1.0.34")
	require.Contains(t, named, "Next window at 02:00 UTC")
	require.Contains(t, named, "8 complete, 3 remaining")

	p.Report.Candidate = packages.Candidate{Version: "v1.0.36", Step: "attach", Reason: "AttachFailed", Message: "failed to download image"}
	named = view.RenderPackage("prometheus", p, opts)
	require.Contains(t, named, "\x1b[31mAttachFailed")
	require.Contains(t, named, "failed to download image")
}

func TestPackageOutputFitsAndStripsControlSequences(t *testing.T) {
	name := "team." + strings.Repeat("long-name-", 6) + "集群"
	p := ready()
	p.Info.Namespace = "team"
	p.Report.CurrentVersion = "v1.0.0\x1b[2J"
	p.Observed.Probe = &packages.Probe{Message: "\x1b]0;title\x07Сбой\n" + strings.Repeat("🧑‍💻", 48) + "\u202efinish"}
	p.Observed.Health = packages.Health{State: "Degraded", Message: "Replicas unavailable"}
	p.Report.Current.Configured = packages.Condition{Status: "False", Reason: "SettingsInvalid", Message: strings.Repeat("e\u0301", 47)}
	p.Lanes = []packages.Lane{{Queue: "main", State: "retrying", Failure: "retry me"}}
	s := packages.Snapshot{Apps: map[string]packages.Package{name: p}}
	styles := regexp.MustCompile(`\x1b\[[0-9;]*m`)
	for _, width := range []int{24, 42, 60, 80, 100, 120} {
		opts := termview.Options{Width: width}
		table := view.Render(s, opts)
		details := view.RenderPackage(name, p, opts)
		require.NotContains(t, table+details, "\x1b")
		require.NotContains(t, table+details, "\u202e")
		require.Equal(t, 48, strings.Count(details, "🧑‍💻"))
		require.Equal(t, 47, strings.Count(details, "e\u0301"))
		require.Contains(t, details, "retry me")
		for _, line := range strings.Split(table+details, "\n") {
			require.LessOrEqual(t, uniseg.StringWidth(line), width, "%q", line)
		}
		opts.Color = termview.FullColor
		colored := view.Render(s, opts) + view.RenderPackage(name, p, opts)
		require.Equal(t, table+details, styles.ReplaceAllString(colored, ""))
	}
}
