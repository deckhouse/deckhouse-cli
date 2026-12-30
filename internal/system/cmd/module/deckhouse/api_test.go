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

package deckhouse

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestModuleCommandUsesDebugSocket(t *testing.T) {
	const socket = "/tmp/shell-operator-debug.socket"

	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "deckhouse",
		Env: []corev1.EnvVar{
			{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"},
			{Name: "DEBUG_UNIX_SOCKET", Value: socket},
			{Name: "DEBUG_HTTP_SERVER_ADDR", Value: "[$(DECKHOUSE_POD_IP)]:9652"},
		},
	}}}}

	for path, url := range map[string]string{
		"list.yaml":                 "http://localhost/module/list.yaml",
		"prometheus/values.yaml":    "http://localhost/module/prometheus/values.yaml",
		"prometheus/snapshots.json": "http://localhost/module/prometheus/snapshots.json",
	} {
		require.Equal(t, []string{"curl", "--fail", "--silent", "--show-error", "--unix-socket", socket, url}, moduleCommand(pod, path))
	}
}
