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

package deckhousereleases

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/timeutil"
)

// Status orchestrates retrieval, processing, and formatting of the resource's current status.
func Status(ctx context.Context, dynamicClient dynamic.Interface, palette statusstyle.Palette) statusresult.StatusResult {
	releases, err := getDeckhouseReleases(ctx, dynamicClient)

	output := fmt.Sprintf("Error getting Deckhouse releases: %v\n", err)
	summary := statusresult.Summary{Label: "Releases"}

	if err == nil {
		output = formatDeckhouseReleases(releases, palette)
		if len(releases) == 0 {
			summary.State, summary.Text = statusresult.SummaryEmpty, "No Deckhouse releases found"
		}
	}

	return statusresult.StatusResult{
		Title:   "Deckhouse Releases",
		Level:   0,
		Output:  output,
		Err:     err,
		Summary: summary,
	}
}

// Get fetches raw resource data from the Kubernetes API.
type DeckhouseRelease struct {
	Name           string
	Phase          string
	TransitionTime string
	Message        string
}

func getDeckhouseReleases(ctx context.Context, dynamicCl dynamic.Interface) ([]DeckhouseRelease, error) {
	gvr := schema.GroupVersionResource{
		Group:    "deckhouse.io",
		Version:  "v1alpha1",
		Resource: "deckhousereleases",
	}

	releaseList, err := dynamicCl.Resource(gvr).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list deckhouse releases: %w", err)
	}

	releases := make([]DeckhouseRelease, 0, len(releaseList.Items))
	for _, item := range releaseList.Items {
		release, ok := deckhouseReleaseProcessing(item.Object, item.GetName())
		if !ok {
			continue
		}

		releases = append(releases, release)
	}

	return releases, nil
}

// Processing converts raw resource data into a structured format for easier output and analysis.
func deckhouseReleaseProcessing(item map[string]interface{}, name string) (DeckhouseRelease, bool) {
	if item == nil {
		return DeckhouseRelease{}, false
	}

	statusValue, exists := item["status"]
	if !exists || statusValue == nil {
		return DeckhouseRelease{}, false
	}

	if _, ok := statusValue.(map[string]interface{}); !ok {
		return DeckhouseRelease{}, false
	}

	phase, _, _ := unstructured.NestedString(item, "status", "phase")
	transitionTime, _, _ := unstructured.NestedString(item, "status", "transitionTime")
	message, _, _ := unstructured.NestedString(item, "status", "message")

	return DeckhouseRelease{
		Name:           name,
		Phase:          phase,
		TransitionTime: transitionTime,
		Message:        message,
	}, true
}

// formatDeckhouseReleases returns a readable view of resource status for CLI display.
func formatDeckhouseReleases(releases []DeckhouseRelease, palette statusstyle.Palette) string {
	if len(releases) == 0 {
		return palette.Warn("❗ No Deckhouse releases found\n")
	}

	var sb strings.Builder

	sb.WriteString(palette.Heading("Deckhouse Releases:") + "\n")
	sb.WriteString(palette.Frame("├") + " " + palette.Column(fmt.Sprintf("%-13s %-15s %-21s %s", "NAME", "PHASE", "TRANSITIONTIME", "MESSAGE")) + "\n")

	for i, release := range releases {
		prefix := "├"
		if i == len(releases)-1 {
			prefix = "└"
		}

		timeAgo := timeutil.AgeAgoStr(release.TransitionTime)
		message := release.Message

		fmt.Fprintf(&sb, "%s %-13s %-15s %-21s %s\n",
			palette.Frame(prefix),
			release.Name,
			release.Phase,
			timeAgo,
			message)
	}

	return sb.String()
}
