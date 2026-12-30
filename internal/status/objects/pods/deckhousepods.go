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
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/timeutil"
)

// Status returns the pod report and the leader from the same list of replicas.
func Status(ctx context.Context, kubeCl kubernetes.Interface, palette statusstyle.Palette) (statusresult.StatusResult, *corev1.Pod) {
	pods, leader, err := getDeckhousePods(ctx, kubeCl)

	output := fmt.Sprintf("Error getting Deckhouse pods: %v\n", err)
	summary := statusresult.Summary{Label: "Deckhouse pods"}

	if err == nil {
		output = formatDeckhousePods(pods, palette)
		summary = summarizePods(pods)
	}

	return statusresult.StatusResult{
		Title:   "Deckhouse Pods",
		Level:   0,
		Output:  output,
		Err:     err,
		Summary: summary,
	}, leader
}

func summarizePods(pods []deckhousePod) statusresult.Summary {
	summary := statusresult.Summary{Label: "Deckhouse pods", State: statusresult.SummaryOK}
	if len(pods) == 0 {
		summary.State, summary.Text = statusresult.SummaryEmpty, "No Deckhouse pods found"
		return summary
	}

	ready, expected, restarts := 0, 0, 0
	for _, pod := range pods {
		ready += pod.Ready
		expected += pod.Expected

		restarts += pod.Restarts
		if !pod.PodReady {
			summary.State = statusresult.SummaryWarn
		}
	}

	restartNoun := "restarts"
	if restarts == 1 {
		restartNoun = "restart"
	}

	summary.Text = fmt.Sprintf("%d/%d containers ready, %d %s", ready, expected, restarts, restartNoun)

	return summary
}

// Get fetches raw resource data from the Kubernetes API.
type deckhousePod struct {
	Name     string
	Ready    int
	Expected int
	PodReady bool
	Status   string
	Restarts int
	Age      string
}

func getDeckhousePods(ctx context.Context, kubeCl kubernetes.Interface) ([]deckhousePod, *corev1.Pod, error) {
	pods, err := kubeCl.CoreV1().Pods("d8-system").List(ctx, metav1.ListOptions{
		LabelSelector: "app=deckhouse",
	})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list deckhouse pods: %w", err)
	}

	var leader *corev1.Pod

	info := make([]deckhousePod, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if leader == nil && pod.Labels["leader"] == "true" {
			leader = pod
		}

		info = append(info, deckhousePodProcessing(*pod))
	}

	return info, leader, nil
}

// Processing converts raw resource data into a structured format for easier output and analysis.
func deckhousePodProcessing(pod corev1.Pod) deckhousePod {
	expected := len(pod.Spec.Containers)

	readyCount, restarts := 0, 0

	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Ready {
			readyCount++
		}

		restarts += int(cs.RestartCount)
	}

	podReady := expected > 0 && readyCount == expected && pod.Status.Phase == corev1.PodRunning
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			podReady = podReady && condition.Status == corev1.ConditionTrue
			break
		}
	}

	return deckhousePod{
		Name:     pod.Name,
		Ready:    readyCount,
		Expected: expected,
		PodReady: podReady,
		Status:   string(pod.Status.Phase),
		Restarts: restarts,
		Age:      timeutil.AgeAgo(pod.CreationTimestamp.Time),
	}
}

// Format returns a readable view of resource status for CLI display.
func formatDeckhousePods(infor []deckhousePod, palette statusstyle.Palette) string {
	if len(infor) == 0 {
		return palette.Warn("❗ No Deckhouse pods found\n")
	}

	var sb strings.Builder

	sb.WriteString(palette.Heading("Deckhouse Pods Status:") + "\n")
	sb.WriteString(palette.Frame("├") + " " + palette.Column(fmt.Sprintf("%-29s %-8s %-12s %-10s %s", "NAME", "READY", "STATUS", "RESTARTS", "AGE")) + "\n")

	for i, info := range infor {
		prefix := "├"
		if i == len(infor)-1 {
			prefix = "└"
		}

		fmt.Fprintf(&sb, "%s%-29s %-8s %-12s %-10d %s\n",
			palette.Frame(prefix)+" ",
			info.Name,
			fmt.Sprintf("%d/%d", info.Ready, info.Expected),
			info.Status,
			info.Restarts,
			info.Age)
	}

	return sb.String()
}
