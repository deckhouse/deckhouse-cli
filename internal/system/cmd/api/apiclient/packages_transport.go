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

package apiclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	pkgerrors "github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/exec"

	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

const (
	// DebugSocket is the controller's private listener inside the leader pod.
	DebugSocket    = "/tmp/deckhouse-debug.socket"
	packagesPrefix = APIPrefix + "/packages/"
)

// NewPackagesForPod uses the controller's private listener. Kubernetes authorizes
// pods/exec independently of the public listener's protection settings.
func NewPackagesForPod(config *rest.Config, kubeCl kubernetes.Interface, pod *corev1.Pod) (*Client, error) {
	enabled, err := ModuleV2Enabled(pod)
	if err != nil {
		return nil, err
	}

	if !enabled {
		return nil, fmt.Errorf("the packages API requires Module v2: %w", ErrClassic)
	}

	if config == nil || kubeCl == nil {
		return nil, errors.New("Kubernetes client and REST configuration are required")
	}

	if pod.Namespace != Namespace || pod.Name == "" {
		return nil, fmt.Errorf("expected a controller pod in %s", Namespace)
	}

	run := func(ctx context.Context, args []string) ([]byte, error) {
		stdout, _, err := utilk8s.ExecCommandInPod(ctx, config, kubeCl, args, pod.Name, Namespace, ContainerName)

		return stdout, pkgerrors.WithMessagef(err, "pod %s", pod.Name)
	}

	return New(packagesTransport{run: run}), nil
}

type packagesTransport struct {
	run func(context.Context, []string) ([]byte, error)
}

// The private listener also exposes public routes without HTTP authorization.
// Only the four package operations may use this transport.
func packageRoute(path string) bool {
	route, ok := strings.CutPrefix(path, packagesPrefix)
	if !ok {
		return false
	}

	if route == "dump" || route == "global/dump" {
		return true
	}

	op, name, ok := strings.Cut(route, "/")
	if !ok || (op != "render" && op != "snapshots") {
		return false
	}

	decoded, err := url.PathUnescape(name)

	return err == nil && decoded != "" && decoded != "." && decoded != ".." && !strings.ContainsAny(decoded, "/\\") && url.PathEscape(decoded) == name
}

func (t packagesTransport) Get(ctx context.Context, path string, query url.Values) (*Response, error) {
	if !packageRoute(path) {
		return nil, errors.New("unsupported private controller API path")
	}

	endpoint := "http://localhost" + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	// A separate status line preserves all body bytes, including trailing newlines.
	args := []string{
		"curl", "--disable", "--silent", "--noproxy", "*", "--globoff", "--max-time", "60",
		"--unix-socket", DebugSocket, "--write-out", "\n%{http_code}", endpoint,
	}

	stdout, err := t.run(ctx, args)
	if err != nil {
		var exitErr exec.ExitError
		switch {
		case apierrors.IsForbidden(err):
			return nil, fmt.Errorf("reading the private Deckhouse API requires create on pods/exec in namespace %s: %w", Namespace, err)
		case errors.As(err, &exitErr):
			return nil, fmt.Errorf("curl could not read the private Deckhouse socket %s (exit code %d)", DebugSocket, exitErr.ExitStatus())
		default:
			return nil, fmt.Errorf("read the private Deckhouse API via pods/exec: %w", err)
		}
	}

	offset := bytes.LastIndexByte(stdout, '\n')
	if offset < 0 || len(stdout)-offset != 4 {
		return nil, errors.New("missing HTTP status from the private Deckhouse API")
	}

	status, err := strconv.Atoi(string(stdout[offset+1:]))
	if err != nil || status < 100 || status > 599 {
		return nil, errors.New("invalid HTTP status from the private Deckhouse API")
	}

	body := stdout[:offset]

	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		// Rendering errors can contain values from the chart.
		switch {
		case status == http.StatusBadRequest && strings.HasPrefix(path, packagesPrefix+"render/"):
			body = []byte("package has no Helm chart")
		case status == http.StatusNotFound && strings.HasPrefix(path, packagesPrefix+"snapshots/"):
			body = []byte("package not found")
		default:
			body = []byte(http.StatusText(status))
		}
	}

	return &Response{StatusCode: status, Body: body}, nil
}
