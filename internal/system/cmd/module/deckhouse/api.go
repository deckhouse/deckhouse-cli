package deckhouse

import (
	"bytes"
	"context"
	"fmt"

	pkgerrors "github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

// moduleCommand returns the command that fetches the module data at pathFromOption
// from inside the controller container of pod.
func moduleCommand(pod *corev1.Pod, pathFromOption string) []string {
	return utilk8s.DeckhouseDebugAPICommand(pod, "module/"+pathFromOption)
}

// QueryAPI executes a curl command inside the Deckhouse pod
// to fetch data from the internal Deckhouse API.
//
// The apiPath parameter should be relative to the module endpoint,
// for example: "list.yaml" or "prometheus/values.yaml".
func QueryAPI(config *rest.Config, kubeCl kubernetes.Interface, pathFromOption string) error {
	const (
		namespace     = "d8-system"
		containerName = "deckhouse"
	)

	pod, err := utilk8s.GetDeckhouseLeaderPod(kubeCl)
	if err != nil {
		return fmt.Errorf("find Deckhouse pod: %w", err)
	}

	executor, err := utilk8s.ExecInPod(config, kubeCl, moduleCommand(pod, pathFromOption), pod.Name, namespace, containerName)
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
