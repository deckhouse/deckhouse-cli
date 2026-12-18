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

package deckhouseedition

import (
	"context"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

// Status orchestrates retrieval, processing, and formatting of the resource's current status.
func Status(ctx context.Context, kubeCl kubernetes.Interface, palette statusstyle.Palette) statusresult.StatusResult {
	edition, err := getDeckhouseEdition(ctx, kubeCl)

	output := fmt.Sprintf("Error getting Deckhouse edition: %v\n", err)
	if err == nil {
		output = formatDeckhouseEdition(edition, palette)
	}

	return statusresult.StatusResult{
		Title:  "Deckhouse Edition",
		Level:  0,
		Output: output,
		Err:    err,
	}
}

// Get fetches raw resource data from the Kubernetes API.
type deckhouseEditionInfo struct {
	Edition string
}

func getDeckhouseEdition(ctx context.Context, kubeCl kubernetes.Interface) (deckhouseEditionInfo, error) {
	deployment, err := kubeCl.AppsV1().Deployments("d8-system").Get(ctx, "deckhouse", metav1.GetOptions{})
	if err != nil {
		return deckhouseEditionInfo{}, fmt.Errorf("failed to get deployment: %w", err)
	}

	return deckhouseEditionProcessing(deployment)
}

// Processing converts raw resource data into a structured format for easier output and analysis.
func deckhouseEditionProcessing(deployment *appsv1.Deployment) (deckhouseEditionInfo, error) {
	edition, found := deployment.Annotations["core.deckhouse.io/edition"]
	if !found {
		return deckhouseEditionInfo{}, errors.New("annotation 'core.deckhouse.io/edition' not found in deployment")
	}

	return deckhouseEditionInfo{Edition: edition}, nil
}

// Format returns a readable view of resource status for CLI display.
func formatDeckhouseEdition(info deckhouseEditionInfo, palette statusstyle.Palette) string {
	var sb strings.Builder

	sb.WriteString(palette.Heading("Deckhouse Edition:") + "\n")
	fmt.Fprintf(&sb, "%s %s\n", palette.Frame("└"), info.Edition)

	return sb.String()
}
