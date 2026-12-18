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

package deckhousepods

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

func TestPodSummaryUsesContainerSpec(t *testing.T) {
	pod := corev1.Pod{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "deckhouse"}, {Name: "sidecar"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "deckhouse", Ready: true, RestartCount: 2}},
		},
	}

	pending := deckhousePodProcessing(pod)
	if summary := summarizePods([]deckhousePod{pending}); summary.State != statusresult.SummaryWarn || summary.Text != "1/2 containers ready, 2 restarts" {
		t.Fatalf("unexpected pending pod summary: %+v", summary)
	}
	if detail := formatDeckhousePods([]deckhousePod{pending}, statusstyle.Palette{}); !strings.Contains(detail, "1/2") {
		t.Fatalf("pod table disagrees with summary: %s", detail)
	}

	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: "sidecar", Ready: true})
	if summary := summarizePods([]deckhousePod{deckhousePodProcessing(pod)}); summary.State != statusresult.SummaryOK ||
		summary.Text != "2/2 containers ready, 2 restarts" {
		t.Fatalf("historical restarts should not warn for a ready pod: %+v", summary)
	}

	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	if summary := summarizePods([]deckhousePod{deckhousePodProcessing(pod)}); summary.State != statusresult.SummaryWarn {
		t.Fatalf("PodReady=False should warn: %+v", summary)
	}
}
