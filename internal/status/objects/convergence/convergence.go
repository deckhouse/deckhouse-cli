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

// Package convergence builds the Module v2 section of the cluster status report.
package convergence

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

const title = "Deckhouse Convergence"

func Status(ctx context.Context, kubeCl kubernetes.Interface, config *rest.Config, leader *corev1.Pod, palette statusstyle.Palette) statusresult.StatusResult {
	client, err := apiclient.NewForPod(ctx, config, kubeCl, leader)
	if err != nil {
		if apierrors.IsForbidden(err) {
			return denied(err, "Check read access to ConfigMap d8-system/kube-rbac-proxy-ca.crt.", palette)
		}

		return ErrorResult(err, palette)
	}

	snapshot, err := client.Converge(ctx)
	if err != nil {
		if apierrors.IsForbidden(err) {
			return denied(err, "Check get permissions on pods/proxy in d8-system.", palette)
		}

		return ErrorResult(err, palette)
	}

	return report(*snapshot, palette)
}

func denied(err error, hint string, palette statusstyle.Palette) statusresult.StatusResult {
	return statusresult.StatusResult{
		Title:   title,
		Err:     err,
		Summary: statusresult.Summary{Label: "Convergence", Text: "Access denied"},
		Output:  section(palette, palette.Error("Access denied")+" to the Deckhouse API", hint),
	}
}

// ErrorResult keeps a collection failure distinct from a failed package in a valid snapshot.
func ErrorResult(err error, palette statusstyle.Palette) statusresult.StatusResult {
	var (
		status *apiclient.StatusError
		detail string
	)

	message := "Collection failed"

	switch {
	case errors.Is(err, context.DeadlineExceeded):
		message = "Request timed out"
		detail = "The Deckhouse API did not respond in time."
	case errors.As(err, &status):
		if status.StatusCode == http.StatusForbidden {
			return denied(err, "Check access-to-deckhouse-debug permissions in d8-system.", palette)
		}

		detail = fmt.Sprintf("Deckhouse API returned HTTP %d for %s.", status.StatusCode, status.Path)
	default:
		detail = termview.Plain(err.Error())
	}

	return statusresult.StatusResult{
		Title:   title,
		Err:     err,
		Summary: statusresult.Summary{Label: "Convergence", Text: message},
		Output:  section(palette, palette.Error(detail)),
	}
}
