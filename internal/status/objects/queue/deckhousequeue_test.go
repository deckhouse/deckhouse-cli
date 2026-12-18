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
	"strings"
	"testing"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

func TestFormatDeckhouseQueuePreservesGrouping(t *testing.T) {
	const dump = `controller diagnostic
Queue 'main': length 2, status: 'run first task'

 1. first job
continued task description
10. tenth job

Errors:
- node-manager: run helm install: install nelm release "node-manager": apply OpenStackCluster: the admission webhook denied the request: the configuration field is immutable and cannot be modified
  additional error details
Queue 'secondary': length 1, status: 'sleep after fail for 32s'
 1. second job
	Errors:
	- another module failed
Summary:
- 68 other queues (1 active, 67 empty): 1 task.
- total 3 tasks to handle.
`
	const want = `┌ Deckhouse Queue:
├ controller diagnostic
├ Queue 'main': length 2, status: 'run first task'
│    1. first job
│       continued task description
│   10. tenth job
├ Errors:
│   - node-manager: run helm install: install nelm release "node-manager": apply OpenStackCluster: the admission webhook denied the request: the configuration field is immutable and cannot be modified
│       additional error details
├ Queue 'secondary': length 1, status: 'sleep after fail for 32s'
│   1. second job
│      Errors:
│      - another module failed
└ Summary:
    - 68 other queues (1 active, 67 empty): 1 task.
    - total 3 tasks to handle.
`

	blocks := parseQueue(dump)
	if got := formatDeckhouseQueue(blocks, statusstyle.Palette{}); got != want {
		t.Errorf("formatted queue =\n%s\nwant:\n%s", got, want)
	}
	if got := summarizeQueue(blocks); got.State != statusresult.SummaryWarn || got.Text != "3 tasks · 2 active queues · 67 empty queues" {
		t.Errorf("unexpected summary: %+v", got)
	}
}

func TestFormatDeckhouseQueueEmpty(t *testing.T) {
	out := formatDeckhouseQueue(parseQueue(" \n"), statusstyle.Palette{})
	if !strings.Contains(out, "no queue information available") {
		t.Errorf("empty queue notice missing from %q", out)
	}
}

func TestSummarizeQueue(t *testing.T) {
	tests := []struct {
		name, dump, text string
		state            statusresult.SummaryState
	}{
		{"empty response", " \n", "No queue information available", statusresult.SummaryEmpty},
		{"no queues", "Summary:\n  No queues.\n", "0 tasks · 0 active queues · 0 empty queues", statusresult.SummaryOK},
		{"only group", "Queue 'main': length 1\n", "1 task · 1 active queue", statusresult.SummaryInfo},
		{"only empty main", "Summary:\n- 'main' queue: empty.\n- no tasks to handle.\n", "0 tasks · 0 active queues · 1 empty queue", statusresult.SummaryOK},
		{"only active main", "Queue 'main': length 1\nSummary:\n- 'main' queue: 1 task.\n- total 1 task to handle.\n", "1 task · 1 active queue · 0 empty queues", statusresult.SummaryInfo},
		{"empty main", "Summary:\n- 'main' queue: empty.\n- 147 other queues (0 active, 147 empty): no tasks.\n- no tasks to handle.\n", "0 tasks · 0 active queues · 148 empty queues", statusresult.SummaryOK},
		{"unknown other queues", "Summary:\n- 'main' queue: empty.\n- 5 other queues: counters unavailable.\n- no tasks to handle.\n", "0 tasks · 0 active queues", statusresult.SummaryOK},
		{"empty heading already counts main", "Empty queues (2):\n- main\n- secondary\nSummary:\n- 'main' queue: empty.\n- no tasks to handle.\n", "0 tasks · 0 active queues · 2 empty queues", statusresult.SummaryOK},
		{"unknown group length", "Queue 'main': length 1\nQueue 'other': unknown length\nSummary:\nunknown counters\n", "Queue details available", statusresult.SummaryInfo},
		{"unknown output", "controller output with no recognized counters\n", "Queue details available", ""},
		{"failed status", "Queue 'main': length 1, status: 'FAILED to start'\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"retry after failure", "Queue 'main': length 1, status: 'sleep after fail for 32s'\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"retry after panic", "Queue 'main': length 1, status: 'sleep after panic for 32s'\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"failure with detail", "Queue 'main': length 1\n 1. ModuleRun:main:failures 1:context deadline exceeded\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"failure without detail", "Queue 'main': length 1\n 1. ModuleRun:main:failures 2\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"zero failures", "Queue 'main': length 1\n 1. ModuleRun:main:failures 0\n", "1 task · 1 active queue", statusresult.SummaryInfo},
		{"empty errors before another task", "Queue 'main': length 2\n 1. first job\n\tErrors:\n 2. next job\n", "2 tasks · 1 active queue", statusresult.SummaryInfo},
		{"error in task", "Queue 'main': length 1\n1. unexpected ERROR while reading\n", "1 task · 1 active queue", statusresult.SummaryWarn},
		{"word boundary", "Queue 'main': length 1, status: 'sleep after fail'\n1. report failures 2 and errorless operation\n", "1 task · 1 active queue", statusresult.SummaryInfo},
		{"task without known counters", "Queue 'main': format unknown\n1. first job\n", "Queue details available", statusresult.SummaryInfo},
		{"errors", "Errors:\n- node-manager: rejected request\n", "Errors reported", statusresult.SummaryWarn},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := summarizeQueue(parseQueue(tt.dump))
			if got.Text != tt.text || got.State != tt.state {
				t.Errorf("summary = %+v, want text %q and state %q", got, tt.text, tt.state)
			}
		})
	}
}

func TestParallelModuleRunErrors(t *testing.T) {
	const task = "Queue 'main': length 1, status: 'run first task'\n 1. ParallelModuleRun:failures 1:\n"
	for _, tt := range []struct {
		name, block, renderedErrors string
	}{
		{"unindented", "Errors:\n\t- node-manager: context deadline exceeded\n", "└ Errors:\n    - node-manager: context deadline exceeded\n"},
		{"tab", "\tErrors:\n\t- node-manager: context deadline exceeded\n", "       Errors:\n       - node-manager: context deadline exceeded\n"},
		{"spaces", "  Errors:\n\t- node-manager: context deadline exceeded\n", "       Errors:\n       - node-manager: context deadline exceeded\n"},
		{"mixed", " \t Errors:\r\n\t- node-manager: context deadline exceeded\r\n", "       Errors:\n       - node-manager: context deadline exceeded\n"},
		{"empty errors", "\tErrors:\n\t\n", "       Errors:\n"},
		{"no errors", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			blocks := parseQueue(task + tt.block)
			if got := summarizeQueue(blocks); got.State != statusresult.SummaryWarn || got.Text != "1 task · 1 active queue" {
				t.Errorf("unexpected summary: %+v", got)
			}

			if got := formatDeckhouseQueue(blocks, statusstyle.Palette{}); !strings.Contains(got, tt.renderedErrors) {
				t.Errorf("missing formatted error block:\n%s", got)
			}
		})
	}
}

func TestFormatDeckhouseQueueResumesTasksAfterErrors(t *testing.T) {
	dump := "Queue 'main': length 3\r\n" +
		" 8. ParallelModuleRun:main:failures 1:\r\n\tErrors:\r\n\t- node-manager: context deadline exceeded\r\n  1. more detail\r\n" +
		" 9. ParallelModuleRun:main:failures 2:\r\n  Errors:\r\n  - registry: rejected request\r\n10. ModuleRun:main\r\n" +
		"Queue 'secondary': length 1\r\n 1. second queue\r\n"
	const want = `┌ Deckhouse Queue:
├ Queue 'main': length 3
│    8. ParallelModuleRun:main:failures 1:
│       Errors:
│       - node-manager: context deadline exceeded
│           1. more detail
│    9. ParallelModuleRun:main:failures 2:
│       Errors:
│       - registry: rejected request
│   10. ModuleRun:main
└ Queue 'secondary': length 1
    1. second queue
`

	blocks := parseQueue(dump)
	if got := formatDeckhouseQueue(blocks, statusstyle.Palette{}); got != want {
		t.Errorf("formatted queue =\n%s\nwant:\n%s", got, want)
	}

	if got := summarizeQueue(blocks); got.State != statusresult.SummaryWarn || got.Text != "4 tasks · 2 active queues" {
		t.Errorf("unexpected summary: %+v", got)
	}
}
