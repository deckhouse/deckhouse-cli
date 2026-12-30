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

package convergence

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

func report(s converge.Snapshot, palette statusstyle.Palette) statusresult.StatusResult {
	phase, counts := s.Progress()
	summary := statusresult.Summary{Label: "Convergence", Text: phase, State: statusresult.SummaryInfo}
	heading := palette.Column(phase)

	switch {
	case s.Converged:
		summary.State = statusresult.SummaryOK
		heading = palette.OK(phase)
	case s.Paused || counts.Failed > 0:
		summary.State = statusresult.SummaryWarn
		heading = palette.Warn(phase)
	}

	if counts.Running > 0 {
		summary.Text += fmt.Sprintf(" · %d running", counts.Running)
	}

	if counts.Waiting > 0 {
		summary.Text += fmt.Sprintf(" · %d waiting", counts.Waiting)
	}

	if counts.Failed > 0 {
		summary.Text += fmt.Sprintf(" · %d error", counts.Failed)
		if counts.Failed > 1 {
			summary.Text += "s"
		}
	}

	if !s.Converged && s.DurationSeconds != nil {
		elapsed := time.Duration(*s.DurationSeconds) * time.Second
		heading += palette.Secondary(" · " + elapsed.String() + " elapsed")
	}

	lines := []string{heading}
	if !s.Converged && (!s.Paused || len(s.Packages) > 0) {
		lines = append(lines, activity(s, counts, palette)...)
		lines = append(lines, palette.Secondary("Details: ")+"d8 system converge")
	}

	return statusresult.StatusResult{
		Title:   title,
		Summary: summary,
		Output:  section(palette, lines...),
	}
}

func activity(s converge.Snapshot, counts converge.Counts, palette statusstyle.Palette) []string {
	state := converge.Running
	if counts.Failed > 0 {
		state = converge.Failed
	}

	var names []string

	for name, pkg := range s.Packages {
		if pkg.State() == state {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	// Keep the report short even during a full cluster rollout.
	const limit = 3

	var lines []string

	for _, name := range names[:min(len(names), limit)] {
		line := termview.Plain(name)
		if state == converge.Failed {
			line = failureLine(line, s.Packages[name], palette)
		}

		lines = append(lines, line)
	}

	if len(names) > limit {
		lines = append(lines, fmt.Sprintf("… %d more", len(names)-limit))
	}

	if state == converge.Running && len(lines) > 0 {
		return []string{"Running: " + strings.Join(lines, ", ")}
	}

	return lines
}

func failureLine(name string, pkg converge.Package, palette statusstyle.Palette) string {
	line := palette.Error(name)

	// Controller errors are "Reason: message". The full message belongs in the tree.
	if reason, _, ok := strings.Cut(pkg.Error, ":"); ok && reason != "" {
		line += " · " + termview.Plain(reason)
	}

	if pkg.RetryInSeconds > 0 {
		line += fmt.Sprintf(" · retry in %ds", pkg.RetryInSeconds)
	}

	return line
}

func section(palette statusstyle.Palette, lines ...string) string {
	var out strings.Builder
	fmt.Fprintln(&out, palette.Heading(title+":"))

	for i, line := range lines {
		prefix := "├"
		if i == len(lines)-1 {
			prefix = "└"
		}

		fmt.Fprintln(&out, palette.Frame(prefix), line)
	}

	return out.String()
}
