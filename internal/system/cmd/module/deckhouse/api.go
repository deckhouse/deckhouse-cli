package deckhouse

import (
	"bytes"
	"context"
	"fmt"

	pkgerrors "github.com/pkg/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

// QueryAPI executes a curl command inside the Deckhouse pod
// to fetch data from the internal Deckhouse API.
//
// The apiPath parameter should be relative to the module endpoint,
// for example: "list.yaml" or "prometheus/values.yaml".
func QueryAPI(config *rest.Config, kubeCl kubernetes.Interface, pathFromOption string) error {
	const (
		apiProtocol = "http"
		apiEndpoint = "127.0.0.1"
		apiPort     = "9652"
		modulePath  = "module"

		namespace     = "d8-system"
		containerName = "deckhouse"
	)

	fullEndpointURL := fmt.Sprintf("%s://%s:%s/%s/%s", apiProtocol, apiEndpoint, apiPort, modulePath, pathFromOption)
	getAPI := []string{"curl", fullEndpointURL}

	podName, err := utilk8s.GetDeckhousePod(kubeCl)
	if err != nil {
		return fmt.Errorf("find Deckhouse pod: %w", err)
	}

	executor, err := utilk8s.ExecInPod(config, kubeCl, getAPI, podName, namespace, containerName)
	if err != nil {
		return fmt.Errorf("prepare command in Deckhouse pod: %w", err)
	}

	var (
		stdout bytes.Buffer
		stderr bytes.Buffer
	)

	if err = executor.StreamWithContext(
		context.Background(),
		remotecommand.StreamOptions{
			Stdout: &stdout,
			Stderr: &stderr,
		}); err != nil {
		return fmt.Errorf("stream module API response: %w", err)
	}

	fmt.Printf("%s\n", stdout.String())

	return pkgerrors.WithMessage(err, "stream module API response")
}
