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

package convergence

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/cert"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

func TestProtectedStatus(t *testing.T) {
	pem, key, err := cert.GenerateSelfSignedCertKey("deckhouse-kube-rbac-proxy.d8-system.svc", nil, nil)
	require.NoError(t, err)
	identity, err := tls.X509KeyPair(pem, key)
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RequestURI() != "/api/v1/converge?output=json" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		if r.Header.Get("Authorization") != "Bearer allowed" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		fmt.Fprint(w, `{"converged":true}`)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{identity}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()

	leader := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "leader", Namespace: "d8-system"},
		Status:     corev1.PodStatus{PodIP: "127.0.0.1"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "deckhouse", Ports: []corev1.ContainerPort{{Name: "self", ContainerPort: int32(server.Listener.Addr().(*net.TCPAddr).Port)}},
			Env: []corev1.EnvVar{
				{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"},
				{Name: "ADDON_OPERATOR_LISTEN_ADDRESS", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
			},
		}}},
	}
	ca := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-rbac-proxy-ca.crt", Namespace: "d8-system"},
		Data:       map[string]string{"ca.crt": string(pem)},
	}
	kube := fake.NewClientset(ca)
	read := func(token string) statusresult.StatusResult {
		return Status(t.Context(), kube, &rest.Config{BearerToken: token}, leader, statusstyle.Palette{})
	}
	got := read("allowed")
	require.NoError(t, got.Err)
	require.Equal(t, statusresult.SummaryOK, got.Summary.State)
	require.Equal(t, "┌ Deckhouse Convergence:\n└ Converged\n", got.Output)

	got = read("denied")
	require.Error(t, got.Err)
	require.Contains(t, got.Output, "access-to-deckhouse-debug")
	require.NotContains(t, got.Output, "pods/proxy")

	kube.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("configmaps"), ca.Name, fmt.Errorf("read denied"))
	})
	got = read("allowed")
	require.Error(t, got.Err)
	require.Contains(t, got.Output, "d8-system/kube-rbac-proxy-ca.crt")
	require.NotContains(t, got.Output, "access-to-deckhouse-debug")
}
