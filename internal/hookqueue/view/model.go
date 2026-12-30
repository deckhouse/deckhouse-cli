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
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/hookqueue"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

type task struct {
	hook, status, detail string
	mark, style          string
}

type queue struct {
	owner, name   string
	state         string
	waiting, more int
	tasks         []task
	diagnostic    string
}

func (q queue) marker() (string, string) {
	switch q.state {
	case "running":
		return "●", termview.Green
	case "retrying":
		return "×", termview.Red
	case "throttled", "queued":
		return "○", termview.Yellow
	default:
		return "·", termview.Muted
	}
}

// A failed or throttled head is in waiting.items until it starts. In the tree
// it keeps position 1, and only the tasks behind it contribute to "waiting".
func describe(owner, name string, q hookqueue.Queue) queue {
	result := queue{
		owner: termview.Plain(owner), name: termview.Plain(name),
		state: termview.Plain(q.State), waiting: q.Waiting.Count,
	}

	items := q.Waiting.Items
	switch {
	case q.InFlight != nil:
		if q.State != "stopping" {
			result.state = "running"
		}

		result.tasks = append(result.tasks, runningTask(owner, q))
	case q.Failure != nil || q.State == "retrying" || q.State == "throttled":
		if q.State != "throttled" {
			result.state = "retrying"
		}

		var first hookqueue.Item
		if len(items) != 0 {
			first, items = items[0], items[1:]
		}

		result.tasks = append(result.tasks, blockedTask(owner, q, first))
		result.waiting = max(0, result.waiting-1)
	case q.State == "idle" && q.Waiting.Count > 0:
		result.state = "queued"
	}

	if len(result.tasks) != 0 {
		result.tasks[0].mark, result.tasks[0].style = result.marker()
	}

	if q.Failure != nil {
		result.diagnostic = q.Failure.Error
		if q.InFlight != nil && result.diagnostic != "" {
			result.diagnostic = "Last error: " + result.diagnostic
		}
	}

	// Repeated names are distinct runs. The per-hook totals do not preserve order.
	for _, item := range items {
		result.tasks = append(result.tasks, task{
			mark: "○", style: termview.Yellow, hook: hookName(owner, item.Hook),
			status: "waiting " + age(item.Age), detail: trigger(item.Kind, nil, item.Contexts),
		})
	}

	result.more = result.waiting - len(items)

	return result
}

func runningTask(owner string, q hookqueue.Queue) task {
	f := q.InFlight
	t := task{
		hook:   hookName(owner, f.Hook),
		status: "running " + age(f.RunningFor), detail: trigger(f.Kind, f.Bindings, f.Batch),
	}

	if q.State == "stopping" {
		t.status = "stopping · " + t.status
	}

	if failure := q.Failure; failure != nil {
		t.status += " · retry"
		if failure.Attempts > 0 {
			t.status += fmt.Sprintf(" #%d", failure.Attempts)
		}
	}

	return t
}

func blockedTask(owner string, q hookqueue.Queue, item hookqueue.Item) task {
	t := task{hook: hookName(owner, item.Hook), status: "retrying"}
	if q.Waiting.OldestAge != "" {
		t.detail = "waiting " + age(q.Waiting.OldestAge)
	}

	if failure := q.Failure; failure != nil {
		t.hook = hookName(owner, failure.Hook)

		t.status = retry(failure.NextRetry)
		if failure.Attempts > 0 {
			t.detail = count(failure.Attempts, "failure")
		}
	}

	if q.State == "throttled" {
		t.status = "throttled"
	}

	return t
}

func trigger(kind string, bindings []string, batch int) string {
	s := termview.Plain(kind)
	if kind == "Event" && len(bindings) > 0 {
		s += " (" + termview.Plain(strings.Join(bindings, ", ")) + ")"
	}

	if batch > 1 {
		s += " · " + count(batch, "context")
	}

	return s
}

func count(n int, noun string) string {
	if n != 1 {
		noun += "s"
	}

	return strconv.Itoa(n) + " " + noun
}

// Remove only the module's own conventional prefix. Keep nested paths and batch hook IDs.
func hookName(owner, name string) string {
	name = termview.Plain(name)
	if len(name) > 4 && name[3] == '-' {
		if _, err := strconv.ParseUint(name[:3], 10, 10); err == nil && strings.HasPrefix(name[4:], owner+"/hooks/") {
			name = name[4:]
		}
	}

	return strings.TrimPrefix(name, owner+"/hooks/")
}

func age(s string) string {
	d, err := time.ParseDuration(s)
	if err != nil {
		return termview.Plain(s)
	}

	switch {
	case d <= 0:
		return "0s"
	case d < time.Millisecond:
		return "<1ms"
	case d < time.Second:
		return d.Truncate(time.Millisecond).String()
	default:
		return d.Truncate(time.Second).String()
	}
}

func retry(s string) string {
	d, err := time.ParseDuration(s)
	switch {
	case err != nil:
		return "retry pending"
	case d <= 0:
		return "retry due"
	default:
		return fmt.Sprintf("retry in %ds", 1+(d-1)/time.Second)
	}
}
