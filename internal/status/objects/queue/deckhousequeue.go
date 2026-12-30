/*
Copyright 2025 Flant JSC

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

package deckhousequeue

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/deckhousequeue"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

// Status orchestrates retrieval, processing, and formatting of the resource's current status.
func Status(ctx context.Context, kubeCl kubernetes.Interface, restConfig *rest.Config, leader *corev1.Pod, palette statusstyle.Palette) statusresult.StatusResult {
	queue, err := deckhousequeue.FetchPodViaExec(ctx, restConfig, kubeCl, leader, deckhousequeue.ListPath("text", false))
	if err != nil {
		return ErrorResult(err)
	}

	blocks := parseQueue(queue)

	return statusresult.StatusResult{
		Title:   "Deckhouse Queue",
		Level:   0,
		Output:  formatDeckhouseQueue(blocks, palette),
		Summary: summarizeQueue(blocks),
	}
}

// ErrorResult reports a failure to collect the Deckhouse queue.
func ErrorResult(err error) statusresult.StatusResult {
	return statusresult.StatusResult{
		Title:   "Deckhouse Queue",
		Output:  fmt.Sprintf("Error getting Deckhouse queue: %v", err),
		Err:     err,
		Summary: statusresult.Summary{Label: "Deckhouse queue"},
	}
}

type blockKind int

const (
	unrecognized blockKind = iota
	queueGroup
	queueTasks
	queueErrors
	queueSummary
	emptyQueues
)

type queueBlock struct {
	kind    blockKind
	heading string
	lines   []string
	entries []queueBlock
	length  int
	status  string
}

var (
	queueHeading = regexp.MustCompile(`^Queue '.*': length ([0-9]+)(?:, status: '(.*)')?$`)
	emptyHeading = regexp.MustCompile(`^Empty queues \(([0-9]+)\):$`)
	totalTasks   = regexp.MustCompile(`^- total ([0-9]+) tasks? to handle\.$`)
	mainTasks    = regexp.MustCompile(`^- 'main' queue: [0-9]+ tasks?\.$`)
	otherQueues  = regexp.MustCompile(`^- [0-9]+ other queues? \([0-9]+ active, ([0-9]+) empty\): .*\.$`)
	taskLine     = regexp.MustCompile(`^[ \t]*([0-9]+)(\. .*)$`)
	nextTaskLine = regexp.MustCompile(`^ ?[0-9]+\. `)
	problemWord  = regexp.MustCompile(`(?i)\b(failed|error)\b`)
	taskFailures = regexp.MustCompile(`:failures 0*[1-9][0-9]*(:|$)`)
)

func parseQueue(dump string) []queueBlock {
	if strings.TrimSpace(dump) == "" {
		return nil
	}

	var blocks []queueBlock

	for _, raw := range strings.Split(strings.TrimSuffix(dump, "\n"), "\n") {
		line := strings.TrimSuffix(raw, "\r")
		switch {
		case line == "Errors:":
			blocks = append(blocks, queueBlock{kind: queueErrors, heading: "Errors:"})
		case line == "Summary:":
			blocks = append(blocks, queueBlock{kind: queueSummary, heading: line})
		case emptyHeading.MatchString(line):
			blocks = append(blocks, queueBlock{kind: emptyQueues, heading: line, length: countFrom(emptyHeading, line)})
		case strings.HasPrefix(line, "Queue '"):
			block := queueBlock{kind: queueGroup, heading: line, length: -1}
			if match := queueHeading.FindStringSubmatch(line); match != nil {
				block.length = parseCount(match[1])
				block.status = match[2]
			}

			blocks = append(blocks, block)
		default:
			if len(blocks) == 0 {
				blocks = append(blocks, queueBlock{})
			}

			block := &blocks[len(blocks)-1]
			switch {
			case block.kind == queueGroup:
				block.addQueueLine(line)
			case strings.TrimLeft(line, " \t") == "Errors:":
				blocks = append(blocks, queueBlock{kind: queueErrors, heading: "Errors:"})
			default:
				block.lines = append(block.lines, line)
			}
		}
	}

	return blocks
}

func (block *queueBlock) addQueueLine(line string) {
	if strings.TrimLeft(line, " \t") == "Errors:" {
		block.entries = append(block.entries, queueBlock{kind: queueErrors, heading: "Errors:"})
		return
	}

	// Shell Operator pads task numbers to two columns. More deeply indented
	// numbered lines can be part of a multiline error message.
	if len(block.entries) == 0 || (block.entries[len(block.entries)-1].kind == queueErrors && nextTaskLine.MatchString(line)) {
		block.entries = append(block.entries, queueBlock{kind: queueTasks})
	}

	entry := &block.entries[len(block.entries)-1]
	entry.lines = append(entry.lines, line)
}

func formatDeckhouseQueue(blocks []queueBlock, palette statusstyle.Palette) string {
	var out strings.Builder
	fmt.Fprintln(&out, palette.Heading("Deckhouse Queue:"))

	if len(blocks) == 0 {
		return out.String() + palette.Frame("└") + " no queue information available\n"
	}

	for i, block := range blocks {
		last := i == len(blocks)-1

		branch, indent := "├", palette.Frame("│")+"   "
		if last {
			branch, indent = "└", "    "
		}

		if block.kind == unrecognized {
			lines := block.lines
			for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
				lines = lines[:len(lines)-1]
			}

			for j, line := range lines {
				if strings.TrimSpace(line) == "" {
					continue
				}

				op := "├"
				if last && j == len(lines)-1 {
					op = "└"
				}

				fmt.Fprintf(&out, "%s %s\n", palette.Frame(op), line)
			}

			continue
		}

		fmt.Fprintf(&out, "%s %s\n", palette.Frame(branch), block.heading)

		if block.kind == queueGroup {
			writeQueueGroup(&out, block.entries, indent)
		} else {
			writeQueueEntries(&out, block, indent, 0)
		}
	}

	return out.String()
}

func writeQueueGroup(out *strings.Builder, entries []queueBlock, indent string) {
	numberWidth := 0

	for _, entry := range entries {
		if entry.kind != queueTasks {
			continue
		}

		for _, line := range entry.lines {
			if match := taskLine.FindStringSubmatch(line); match != nil {
				numberWidth = max(numberWidth, len(match[1]))
			}
		}
	}

	for _, entry := range entries {
		if entry.kind == queueErrors {
			errorIndent := indent + strings.Repeat(" ", numberWidth+2)
			fmt.Fprintln(out, errorIndent+entry.heading)
			writeQueueEntries(out, entry, errorIndent, 0)
		} else {
			writeQueueEntries(out, entry, indent, numberWidth)
		}
	}
}

func writeQueueEntries(out *strings.Builder, block queueBlock, indent string, numberWidth int) {
	continuation := ""

	for _, line := range block.lines {
		if strings.TrimSpace(line) == "" {
			continue
		}

		switch {
		case block.kind == queueTasks:
			if match := taskLine.FindStringSubmatch(line); match != nil {
				fmt.Fprintf(out, "%s%*s%s\n", indent, numberWidth, match[1], match[2])
				continuation = strings.Repeat(" ", numberWidth+2)

				continue
			}
		case block.kind == queueErrors && strings.HasPrefix(strings.TrimLeft(line, " \t"), "- "):
			fmt.Fprintf(out, "%s%s\n", indent, strings.TrimLeft(line, " \t"))

			continuation = "  "

			continue
		}

		fmt.Fprintf(out, "%s%s%s\n", indent, continuation, line)
	}
}

func summarizeQueue(blocks []queueBlock) statusresult.Summary {
	summary := statusresult.Summary{Label: "Deckhouse queue", Text: "No queue information available"}
	if len(blocks) == 0 {
		summary.State = statusresult.SummaryEmpty
		return summary
	}

	total, active, empty, listedEmpty := -1, -1, -1, -1
	listedTasks := 0

	var mainEmpty, mainActive, otherQueuesReported, hasErrors, hasTasks, unknownGroup bool

	for _, block := range blocks {
		switch block.kind {
		case queueGroup:
			active = max(active, 0)

			switch {
			case block.length < 0:
				unknownGroup = true
			case block.length > 0:
				hasTasks = true
				active++

				if listedTasks > math.MaxInt-block.length {
					unknownGroup = true
				} else {
					listedTasks += block.length
				}
			}

			hasErrors = hasErrors || problemWord.MatchString(block.status) ||
				strings.HasPrefix(block.status, "sleep after fail for ") ||
				strings.HasPrefix(block.status, "sleep after panic for ")
			for _, entry := range block.entries {
				for _, line := range entry.lines {
					task := entry.kind == queueTasks && taskLine.MatchString(line)
					hasTasks = hasTasks || task
					hasErrors = hasErrors || problemWord.MatchString(line) ||
						(task && taskFailures.MatchString(line)) ||
						(entry.kind == queueErrors && strings.TrimSpace(line) != "")
				}
			}
		case queueErrors:
			for _, line := range block.lines {
				hasErrors = hasErrors || strings.TrimSpace(line) != ""
			}
		case emptyQueues:
			listedEmpty = block.length
		case queueSummary:
			for _, line := range block.lines {
				line = strings.TrimSpace(line)
				switch line {
				case "No queues.":
					total, empty = 0, 0
				case "- no tasks to handle.":
					total = 0
				case "- 'main' queue: empty.":
					mainEmpty = true
				default:
					mainActive = mainActive || mainTasks.MatchString(line)
					otherQueuesReported = otherQueuesReported || strings.Contains(line, " other queue")

					if count := countFrom(totalTasks, line); count >= 0 {
						total = count
					}

					if count := countFrom(otherQueues, line); count >= 0 {
						empty = count
					}
				}
			}
		}
	}

	if total < 0 && active >= 0 && !unknownGroup {
		total = listedTasks
	}

	if total == 0 {
		active = max(active, 0)
	}

	if listedEmpty >= 0 {
		empty = listedEmpty
	} else {
		if empty < 0 && !otherQueuesReported && (mainEmpty || mainActive) {
			empty = 0
		}

		if mainEmpty && empty >= 0 && empty < math.MaxInt {
			empty++
		}
	}

	var parts []string

	for _, item := range []struct {
		count int
		unit  string
	}{{total, "task"}, {active, "active queue"}, {empty, "empty queue"}} {
		if item.count >= 0 && (item.unit != "active queue" || !unknownGroup) {
			parts = append(parts, countLabel(item.count, item.unit))
		}
	}

	switch {
	case hasErrors:
		summary.State = statusresult.SummaryWarn

		if len(parts) == 0 {
			parts = append(parts, "Errors reported")
		}
	case total > 0 || hasTasks:
		summary.State = statusresult.SummaryInfo
	case total == 0:
		summary.State = statusresult.SummaryOK
	}

	if len(parts) == 0 {
		parts = append(parts, "Queue details available")
	}

	summary.Text = strings.Join(parts, " · ")

	return summary
}

func countFrom(pattern *regexp.Regexp, line string) int {
	if match := pattern.FindStringSubmatch(line); match != nil {
		return parseCount(match[1])
	}

	return -1
}

func parseCount(raw string) int {
	if value, err := strconv.Atoi(raw); err == nil {
		return value
	}

	return -1
}

func countLabel(count int, unit string) string {
	if count != 1 {
		unit += "s"
	}

	return fmt.Sprintf("%d %s", count, unit)
}
