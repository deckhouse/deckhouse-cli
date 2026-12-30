package deckhousequeue

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/exec"

	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

const (
	namespace     = "d8-system"
	containerName = "deckhouse"

	// DebugServerPort is the port of the controller's loopback-only HTTP API.
	DebugServerPort = 9652
)

// ListPath returns the controller debug API path for a dump of all queues.
func ListPath(format string, showEmpty bool) string {
	path := "/queue/list." + format
	if showEmpty {
		path += "?showEmpty=true"
	}

	return path
}

// MainPath returns the controller debug API path for a dump of the main queue.
func MainPath(format string) string {
	return "/queue/main." + format
}

// DebugServerURL returns the controller's loopback URL inside the pod.
func DebugServerURL(path string) string {
	return fmt.Sprintf("http://127.0.0.1:%d%s", DebugServerPort, path)
}

// FetchViaExec reads a queue dump through the leader pod's debug API Unix socket.
func FetchViaExec(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, path string) (string, error) {
	pod, err := utilk8s.GetDeckhouseLeaderPodContext(ctx, kubeCl)
	if err != nil {
		return "", fmt.Errorf("find Deckhouse leader: %w", err)
	}

	return FetchPodViaExec(ctx, config, kubeCl, pod, path)
}

// FetchPodViaExec reads the debug socket of the pod selected by the caller.
func FetchPodViaExec(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, pod *corev1.Pod, path string) (string, error) {
	return fetchViaExec(ctx, pod, path, func(ctx context.Context, podName string, command []string) ([]byte, string, error) {
		return utilk8s.ExecCommandInPod(ctx, config, kubeCl, command, podName, namespace, containerName)
	})
}

func fetchViaExec(
	ctx context.Context,
	pod *corev1.Pod,
	path string,
	run func(context.Context, string, []string) ([]byte, string, error),
) (string, error) {
	command := utilk8s.DeckhouseDebugAPICommand(pod, strings.TrimPrefix(path, "/"), "--fail", "--silent", "--show-error")

	stdout, stderr, err := run(ctx, pod.Name, command)
	if err != nil {
		stage := "pods/exec"

		var exitErr exec.ExitError
		if errors.As(err, &exitErr) {
			stage = "remote curl"
		}

		if message := strings.TrimSpace(stderr); message != "" {
			return "", fmt.Errorf("read Deckhouse queue via %s: %w (%s)", stage, err, message)
		}

		return "", fmt.Errorf("read Deckhouse queue via %s: %w", stage, err)
	}

	return string(stdout), nil
}
