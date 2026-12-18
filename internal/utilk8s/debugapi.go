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

package utilk8s

import (
	v1 "k8s.io/api/core/v1"
)

const (
	deckhouseContainerName = "deckhouse"

	// debugUnixSocketEnv is the variable of the deckhouse container that sets
	// the path of the controller's debug API socket.
	debugUnixSocketEnv = "DEBUG_UNIX_SOCKET"

	// defaultDebugUnixSocket is the debug API socket of a controller whose container
	// does not set the variable, as in the bootstrap Pod of the installer.
	// The Deckhouse Deployment sets the variable to /tmp/shell-operator-debug.socket.
	defaultDebugUnixSocket = "/var/run/shell-operator/debug.socket"
)

// DeckhouseDebugAPICommand returns the command that queries the debug API of the
// Deckhouse controller from inside the deckhouse container of pod.
// path is relative to the API root, such as "queue/main.text".
//
// The command goes through the Unix socket of the debug API. The controller serves
// the API there without TLS and authentication, whether its controller API is protected or not.
func DeckhouseDebugAPICommand(pod *v1.Pod, path string, curlOptions ...string) []string {
	command := append([]string{"curl"}, curlOptions...)

	return append(command, "--unix-socket", debugUnixSocket(pod), "http://localhost/"+path)
}

// debugUnixSocket returns the path of the debug API socket inside the deckhouse container of pod.
func debugUnixSocket(pod *v1.Pod) string {
	for _, container := range pod.Spec.Containers {
		if container.Name != deckhouseContainerName {
			continue
		}

		for _, env := range container.Env {
			if env.Name == debugUnixSocketEnv && env.Value != "" {
				return env.Value
			}
		}
	}

	return defaultDebugUnixSocket
}
