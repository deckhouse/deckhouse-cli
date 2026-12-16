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
	"net"
	"net/http"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	protectedEnvIndex = 0
	listenerEnvIndex  = 1
)

// protectedControllerPod is a Pod whose controller serves the protected API over HTTPS on its "self" port.
func protectedControllerPod(ip string, port int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "deckhouse-selected", Namespace: Namespace},
		Spec: corev1.PodSpec{
			HostNetwork: true,
			Containers: []corev1.Container{{
				Name: ContainerName,
				Env: []corev1.EnvVar{
					{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"},
					{
						Name:      "ADDON_OPERATOR_LISTEN_ADDRESS",
						ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}},
					},
				},
				Ports: []corev1.ContainerPort{
					{Name: "self", ContainerPort: port},
					{Name: "webhook", ContainerPort: 4223},
				},
			}},
		},
		Status: corev1.PodStatus{PodIP: ip},
	}
}

// unprotectedControllerPod is a Pod whose controller serves plain HTTP on its "self" port.
// Its kube-rbac-proxy sidecar serves the classic debug API on the "https" port, not the controller API.
func unprotectedControllerPod() *corev1.Pod {
	pod := protectedControllerPod("10.12.2.148", 4222)
	pod.Spec.Containers[0].Env[protectedEnvIndex].Value = "false"
	addDebugProxySidecar(pod)

	return pod
}

func addDebugProxySidecar(pod *corev1.Pod) {
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{
		Name:  "kube-rbac-proxy",
		Ports: []corev1.ContainerPort{{Name: "https", ContainerPort: 4204}},
	})
}

// bootstrapControllerPod is the Pod the installer creates before Deckhouse applies its own Deployment.
func bootstrapControllerPod() *corev1.Pod {
	pod := protectedControllerPod("10.12.2.148", 4222)
	pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "ADDON_OPERATOR_LISTEN_ADDRESS", Value: "127.0.0.1"}}

	return pod
}

func servingCAConfigMap(ca []byte) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: "kube-rbac-proxy-ca.crt"},
		Data:       map[string]string{"ca.crt": string(ca)},
	}
}

func requireServingCAReadOnly(t *testing.T, kubeCl *fake.Clientset) {
	t.Helper()
	actions := kubeCl.Actions()
	require.Len(t, actions, 1)
	require.Equal(t, "get", actions[0].GetVerb())
	require.Equal(t, Namespace, actions[0].GetNamespace())
	require.Equal(t, corev1.SchemeGroupVersion.WithResource("configmaps"), actions[0].GetResource())
	require.Equal(t, "kube-rbac-proxy-ca.crt", actions[0].(k8stesting.GetAction).GetName())
}

func TestNewForPodUsesPodsProxyForUnprotectedController(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		change func(*corev1.Pod)
	}{
		{name: "protection disabled"},
		{name: "empty protection variable", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[protectedEnvIndex].Value = ""
		}},
		{name: "release without the protection variable", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env = pod.Spec.Containers[0].Env[listenerEnvIndex:]
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			pod := unprotectedControllerPod()
			if scenario.change != nil {
				scenario.change(pod)
			}
			kubeCl := fake.NewClientset()

			client, err := NewForPod(t.Context(), &rest.Config{Host: "https://kubernetes.example.test"}, kubeCl, pod)
			require.NoError(t, err)
			require.Empty(t, kubeCl.Actions(), "the serving CA is not needed for pods/proxy")
			proxy, ok := client.transport.(*ProxyTransport)
			require.True(t, ok, "the https port of the kube-rbac-proxy sidecar is not the controller API")
			require.Equal(t, pod.Name+":4222", proxy.target)
		})
	}
}

func TestNewForPodUsesProtectedPodAddress(t *testing.T) {
	ca := newTestCA(t)
	for _, scenario := range []struct {
		name     string
		ip       string
		port     int32
		protocol corev1.Protocol
		change   func(*corev1.Pod)
		endpoint string
	}{
		{name: "IPv4", ip: "10.12.2.148", port: 4222, protocol: corev1.ProtocolTCP, endpoint: "https://10.12.2.148:4222"},
		{name: "IPv6 default protocol", ip: "fd00::42", port: 8443, endpoint: "https://[fd00::42]:8443"},
		{name: "ordinary pod network", ip: "10.12.2.148", port: 4222, change: func(pod *corev1.Pod) { pod.Spec.HostNetwork = false }, endpoint: "https://10.12.2.148:4222"},
		{name: "undeclared self port", ip: "10.12.2.148", port: 4222, change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Ports = pod.Spec.Containers[0].Ports[1:]
		}, endpoint: "https://10.12.2.148:4222"},
		{name: "https port of a sidecar", ip: "10.12.2.148", port: 4222, change: addDebugProxySidecar, endpoint: "https://10.12.2.148:4222"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			pod := protectedControllerPod(scenario.ip, scenario.port)
			pod.Status.HostIP = "10.12.2.99"
			pod.Spec.Containers[0].Ports[0].Protocol = scenario.protocol
			if scenario.change != nil {
				scenario.change(pod)
			}
			kubeCl := fake.NewClientset(servingCAConfigMap(ca.pem))

			client, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, pod)
			require.NoError(t, err)
			protected, ok := client.transport.(*ProtectedTransport)
			require.True(t, ok)
			require.Equal(t, scenario.endpoint, protected.endpoint.String())
			requireServingCAReadOnly(t, kubeCl)
		})
	}
}

func TestNewForPodCallsProtectedController(t *testing.T) {
	ca := newTestCA(t)
	profile := []byte{0x1f, 0x8b, 0, 0xff}
	requests := make(chan *http.Request, 2)
	server := newProtectedTestServer(t, ca.issue(t, true, nil), nil, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+protectedTestToken {
			http.Error(w, "missing identity", http.StatusUnauthorized)
			return
		}
		requests <- r
		switch r.URL.Path {
		case "/api/v1/queues/dump":
			_, _ = w.Write([]byte(`{"queues":{}}`))
		case "/debug/pprof/heap":
			_, _ = w.Write(profile)
		default:
			http.NotFound(w, r)
		}
	})
	pod := controllerPodForTestServer(t, server.URL)
	kubeCl := fake.NewClientset(servingCAConfigMap(ca.pem))
	config := &rest.Config{Host: "https://kubernetes.example.test", BearerToken: protectedTestToken}
	client, err := NewForPod(t.Context(), config, kubeCl, pod)
	require.NoError(t, err)

	queues, err := client.Queues(t.Context(), "deckhouse")
	require.NoError(t, err)
	require.Empty(t, queues.Queues)
	request := <-requests
	require.Equal(t, "/api/v1/queues/dump", request.URL.Path)
	require.Equal(t, "deckhouse", request.URL.Query().Get("name"))
	require.Equal(t, OutputJSON, request.URL.Query().Get("output"))

	body, err := client.Pprof(t.Context(), "heap", nil)
	require.NoError(t, err)
	require.Equal(t, profile, body)
	require.Equal(t, "/debug/pprof/heap", (<-requests).URL.Path)
	requireServingCAReadOnly(t, kubeCl)
}

func controllerPodForTestServer(t *testing.T, endpoint string) *corev1.Pod {
	t.Helper()
	parsed, err := url.Parse(endpoint)
	require.NoError(t, err)
	ip, portString, err := net.SplitHostPort(parsed.Host)
	require.NoError(t, err)
	port, err := strconv.Atoi(portString)
	require.NoError(t, err)
	return protectedControllerPod(ip, int32(port))
}

func TestNewForPodDoesNotFallbackAfterProtectedAPIFailure(t *testing.T) {
	ca := newTestCA(t)
	otherCA := newTestCA(t)
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := newProtectedTestServer(t, ca.issue(t, true, nil), nil, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte("controller response"))
			})
			kubeCl := fake.NewClientset(servingCAConfigMap(ca.pem))
			client, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, controllerPodForTestServer(t, server.URL))
			require.NoError(t, err)
			_, err = client.Get(t.Context(), "/debug/pprof/heap", nil)
			var statusErr *StatusError
			require.ErrorAs(t, err, &statusErr)
			require.Equal(t, status, statusErr.StatusCode)
			require.Equal(t, "controller response", statusErr.Body)
			requireServingCAReadOnly(t, kubeCl)
		})
	}
	t.Run("untrusted server certificate", func(t *testing.T) {
		server := newProtectedTestServer(t, ca.issue(t, true, nil), nil, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		kubeCl := fake.NewClientset(servingCAConfigMap(otherCA.pem))
		client, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, controllerPodForTestServer(t, server.URL))
		require.NoError(t, err)
		_, err = client.Get(t.Context(), "/debug/pprof/heap", nil)
		require.Error(t, err)
		requireServingCAReadOnly(t, kubeCl)
	})
}

func TestNewForPodRejectsLoopbackListener(t *testing.T) {
	for _, scenario := range []struct {
		name string
		pod  *corev1.Pod
	}{
		{name: "bootstrap pod", pod: bootstrapControllerPod()},
		{name: "bootstrap pod with protection enabled", pod: func() *corev1.Pod {
			pod := bootstrapControllerPod()
			pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"})

			return pod
		}()},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			kubeCl := fake.NewClientset()
			_, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, scenario.pod)
			require.ErrorContains(t, err, "controller API listens on loopback only")
			require.ErrorContains(t, err, "not reachable yet")
			require.Empty(t, kubeCl.Actions())
		})
	}
}

func TestNewForPodRejectsUnsupportedPodTemplates(t *testing.T) {
	type scenario struct {
		name   string
		change func(*corev1.Pod)
	}

	// The transport is selected from these settings, so they are checked in both modes.
	selection := []scenario{
		{name: "controller missing", change: func(pod *corev1.Pod) { pod.Spec.Containers[0].Name = "kube-rbac-proxy" }},
		{name: "unknown protection value", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[protectedEnvIndex].Value = "yes"
		}},
		{name: "protection from ConfigMap", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[protectedEnvIndex] = corev1.EnvVar{
				Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API",
				ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "controller-api"}, Key: "protected",
				}},
			}
		}},
		{name: "listen env missing", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env = pod.Spec.Containers[0].Env[:listenerEnvIndex]
		}},
		{name: "unknown listen address", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[listenerEnvIndex] = corev1.EnvVar{Name: "ADDON_OPERATOR_LISTEN_ADDRESS", Value: "0.0.0.0"}
		}},
		{name: "unsupported field reference", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[listenerEnvIndex].ValueFrom.FieldRef.FieldPath = "status.hostIP"
		}},
		{name: "address from ConfigMap", change: func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env[listenerEnvIndex] = corev1.EnvVar{
				Name: "ADDON_OPERATOR_LISTEN_ADDRESS",
				ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "listen-address"}, Key: "address",
				}},
			}
		}},
	}
	protectedOnly := []scenario{
		{name: "pod IP missing", change: func(pod *corev1.Pod) { pod.Status.PodIP = "" }},
		{name: "invalid pod IP", change: func(pod *corev1.Pod) { pod.Status.PodIP = "controller.example.test" }},
		{name: "zero port", change: func(pod *corev1.Pod) { pod.Spec.Containers[0].Ports[0].ContainerPort = 0 }},
		{name: "out of range port", change: func(pod *corev1.Pod) { pod.Spec.Containers[0].Ports[0].ContainerPort = 65536 }},
		{name: "UDP port", change: func(pod *corev1.Pod) { pod.Spec.Containers[0].Ports[0].Protocol = corev1.ProtocolUDP }},
	}

	for _, mode := range []struct {
		name      string
		pod       func() *corev1.Pod
		scenarios []scenario
	}{
		{name: "protected", pod: func() *corev1.Pod { return protectedControllerPod("10.12.2.148", 4222) }, scenarios: append(selection, protectedOnly...)},
		{name: "unprotected", pod: unprotectedControllerPod, scenarios: selection},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, scenario := range mode.scenarios {
				t.Run(scenario.name, func(t *testing.T) {
					pod := mode.pod()
					scenario.change(pod)
					kubeCl := fake.NewClientset()
					_, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, pod)
					require.Error(t, err)
					require.Empty(t, kubeCl.Actions())
				})
			}
		})
	}
}

func TestNewForPodRequiresTrustedServingCA(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		configMap *corev1.ConfigMap
		forbidden bool
	}{
		{name: "missing ConfigMap"},
		{name: "forbidden ConfigMap", forbidden: true},
		{name: "empty CA", configMap: servingCAConfigMap(nil)},
		{name: "invalid CA", configMap: servingCAConfigMap([]byte("not a certificate"))},
		{name: "missing ca.crt key", configMap: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: "kube-rbac-proxy-ca.crt"}}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			kubeCl := fake.NewClientset()
			if scenario.configMap != nil {
				require.NoError(t, kubeCl.Tracker().Add(scenario.configMap))
			}
			if scenario.forbidden {
				kubeCl.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "kube-rbac-proxy-ca.crt", nil)
				})
			}
			_, err := NewForPod(t.Context(), &rest.Config{}, kubeCl, protectedControllerPod("10.12.2.148", 4222))
			require.Error(t, err)
			if scenario.forbidden {
				require.True(t, apierrors.IsForbidden(err))
			}
			requireServingCAReadOnly(t, kubeCl)
		})
	}
}
