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

package masters

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

// Status orchestrates retrieval, processing, and formatting of the resource's current status.
func Status(ctx context.Context, kubeCl kubernetes.Interface, palette statusstyle.Palette) statusresult.StatusResult {
	nodes, err := getMasterNodes(ctx, kubeCl)

	output := fmt.Sprintf("Error getting Control plane nodes: %v\n", err)
	summary := statusresult.Summary{Label: "Control plane nodes"}

	if err == nil {
		statuses := make([]MasterNodeStatus, 0, len(nodes))
		ready := 0

		for _, node := range nodes {
			status := masterNodeStatus(node)
			if status.Status == "Ready" {
				ready++
			}

			statuses = append(statuses, status)
		}

		output = formatMasterNodes(statuses, palette)
		switch {
		case len(statuses) == 0:
			summary.State, summary.Text = statusresult.SummaryEmpty, "No Control plane nodes found"
		case ready == len(statuses):
			summary.State = statusresult.SummaryOK
		default:
			summary.State = statusresult.SummaryWarn
		}

		if len(statuses) > 0 {
			summary.Text = fmt.Sprintf("%d/%d nodes ready", ready, len(statuses))
		}
	}

	return statusresult.StatusResult{
		Title:   "Control plane nodes",
		Level:   0,
		Output:  output,
		Err:     err,
		Summary: summary,
	}
}

// Get fetches raw resource data from the Kubernetes API.
type MasterNodeStatus struct {
	Name      string
	Status    string
	Version   string
	IPAddress string
}

func getMasterNodes(ctx context.Context, kubeCl kubernetes.Interface) ([]corev1.Node, error) {
	nodes, err := kubeCl.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: "node-role.kubernetes.io/master",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list Control plane nodes: %w", err)
	}

	return nodes.Items, nil
}

// Processing converts raw resource data into a structured format for easier output and analysis.
func masterNodeStatus(node corev1.Node) MasterNodeStatus {
	return MasterNodeStatus{
		Name:      node.Name,
		Status:    nodeReadyStatus(node),
		Version:   node.Status.NodeInfo.KubeletVersion,
		IPAddress: nodeInternalIP(node),
	}
}

func nodeReadyStatus(node corev1.Node) string {
	status := "NotReady"

	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
			status = "Ready"
			break
		}
	}

	return status
}

func nodeInternalIP(node corev1.Node) string {
	for _, addr := range node.Status.Addresses {
		if addr.Type == corev1.NodeInternalIP {
			return addr.Address
		}
	}

	return "<none>"
}

// Format returns a readable view of resource status for CLI display.
func formatMasterNodes(statuses []MasterNodeStatus, palette statusstyle.Palette) string {
	if len(statuses) == 0 {
		return palette.Warn("❗ No Control plane nodes found\n")
	}

	maxNameLen := len("NAME")

	for _, status := range statuses {
		nameRuneLen := len([]rune(status.Name))
		if nameRuneLen > maxNameLen {
			maxNameLen = nameRuneLen
		}
	}

	nameColWidth, statusColWidth, versionColWidth := getNameColWidth(maxNameLen)

	var sb strings.Builder
	sb.WriteString(palette.Heading("Control plane nodes:") + "\n")
	sb.WriteString(palette.Frame("├") + " " + palette.Column(fmt.Sprintf(
		"%-*s %-*s %-*s %s",
		nameColWidth, "NAME",
		statusColWidth, "STATUS",
		versionColWidth, "VERSION",
		"IP-ADDRESS",
	)) + "\n")

	for i, s := range statuses {
		prefix := "├"
		if i == len(statuses)-1 {
			prefix = "└"
		}

		nodeName := truncateName(s.Name, nameColWidth)
		fmt.Fprintf(&sb, "%s %-*s %-*s %-*s %s\n",
			palette.Frame(prefix),
			nameColWidth, nodeName,
			statusColWidth, s.Status,
			versionColWidth, s.Version,
			s.IPAddress)
	}

	return sb.String()
}

// getNameColWidth returns the formatting width for columns with the given maxNameLen value.
func getNameColWidth(maxNameLen int) ( /*nameCol*/ int /*statusCol*/, int /*versionCol*/, int) {
	switch {
	case maxNameLen > 37:
		return 51, 10, 14
	case maxNameLen > 28:
		return 38, 12, 10
	default:
		return 29, 8, 12
	}
}

// truncateName truncates a string to a given length
func truncateName(str string, maxRunes int) string {
	runes := []rune(str)
	if len(runes) <= maxRunes {
		return str
	}

	if maxRunes > 3 {
		return string(runes[:maxRunes-3]) + "..."
	}

	return string(runes[:maxRunes])
}
