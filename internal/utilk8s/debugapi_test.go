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
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestDeckhouseDebugAPICommand(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		containers []v1.Container
		socket     string
	}{
		{
			name: "socket set by the Deckhouse Deployment",
			containers: []v1.Container{{
				Name: "deckhouse",
				Env: []v1.EnvVar{
					{Name: "DEBUG_HTTP_SERVER_ADDR", Value: "127.0.0.1:9652"},
					{Name: "DEBUG_UNIX_SOCKET", Value: "/tmp/shell-operator-debug.socket"},
				},
			}},
			socket: "/tmp/shell-operator-debug.socket",
		},
		{
			name: "protected controller API",
			containers: []v1.Container{{
				Name: "deckhouse",
				Env: []v1.EnvVar{
					{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"},
					{Name: "DEBUG_UNIX_SOCKET", Value: "/tmp/shell-operator-debug.socket"},
					{Name: "DEBUG_HTTP_SERVER_ADDR", Value: "[$(DECKHOUSE_POD_IP)]:9652"},
				},
			}},
			socket: "/tmp/shell-operator-debug.socket",
		},
		{
			name: "bootstrap pod without the variable",
			containers: []v1.Container{{
				Name: "deckhouse",
				Env:  []v1.EnvVar{{Name: "DEBUG_HTTP_SERVER_ADDR", Value: "127.0.0.1:9652"}},
			}},
			socket: "/var/run/shell-operator/debug.socket",
		},
		{
			name: "variable of another container",
			containers: []v1.Container{
				{Name: "kube-rbac-proxy", Env: []v1.EnvVar{{Name: "DEBUG_UNIX_SOCKET", Value: "/tmp/other.socket"}}},
				{Name: "deckhouse"},
			},
			socket: "/var/run/shell-operator/debug.socket",
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			pod := &v1.Pod{Spec: v1.PodSpec{Containers: scenario.containers}}

			require.Equal(t,
				[]string{"curl", "--unix-socket", scenario.socket, "http://localhost/queue/list.text?showEmpty=true"},
				DeckhouseDebugAPICommand(pod, "queue/list.text?showEmpty=true"),
			)
		})
	}
}

func TestGetDeckhouseLeaderPod(t *testing.T) {
	leader := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "deckhouse-leader", Namespace: "d8-system", Labels: map[string]string{"app": "deckhouse", "leader": "true"},
	}}
	standby := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "deckhouse-standby", Namespace: "d8-system", Labels: map[string]string{"app": "deckhouse"},
	}}
	kubeCl := fake.NewClientset(standby, leader)

	pod, err := GetDeckhouseLeaderPod(kubeCl)
	require.NoError(t, err)
	require.Equal(t, "deckhouse-leader", pod.Name)

	name, err := GetDeckhousePod(kubeCl)
	require.NoError(t, err)
	require.Equal(t, "deckhouse-leader", name)

	pod, err = GetDeckhouseLeaderPodContext(t.Context(), kubeCl)
	require.NoError(t, err)
	require.Equal(t, "deckhouse-leader", pod.Name)

	name, err = GetDeckhousePodContext(t.Context(), kubeCl)
	require.NoError(t, err)
	require.Equal(t, "deckhouse-leader", name)

	_, err = GetDeckhouseLeaderPod(fake.NewClientset(standby))
	require.EqualError(t, err, "no pods deckhouse available in namespace d8-system")

	_, err = GetDeckhousePod(fake.NewClientset(standby))
	require.EqualError(t, err, "no pods deckhouse available in namespace d8-system")
}
