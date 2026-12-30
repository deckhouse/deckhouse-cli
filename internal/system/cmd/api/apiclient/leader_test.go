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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestLeaderSourceFollowsTheSelectedPod(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "one", UID: "one", Namespace: Namespace, Labels: map[string]string{"app": "deckhouse", "leader": "true"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "deckhouse", Ports: []corev1.ContainerPort{{Name: "self", ContainerPort: 4222}},
			Env: []corev1.EnvVar{
				{Name: "DECKHOUSE_ENABLE_MODULE_V2", Value: "true"},
				{Name: "ADDON_OPERATOR_LISTEN_ADDRESS", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
			},
		}}},
	}
	kube := fake.NewClientset(pod)
	source := NewLeaderClient(&rest.Config{}, kube)
	first, err := source.Client(t.Context())
	require.NoError(t, err)
	same, err := source.Client(t.Context())
	require.NoError(t, err)
	require.Same(t, first, same)

	pods := kube.CoreV1().Pods(Namespace)
	require.NoError(t, pods.Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
	_, err = source.Client(t.Context())
	require.ErrorIs(t, err, ErrNoLeader)

	pod.Name, pod.UID = "two", "two"
	_, err = pods.Create(t.Context(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	second, err := source.Client(t.Context())
	require.NoError(t, err)
	require.NotSame(t, first, second)
}
