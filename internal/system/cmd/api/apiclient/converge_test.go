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
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
)

func TestConverge(t *testing.T) {
	const body = `{
		"converged": false,
		"durationSeconds": 1.25,
		"packages": {
			"operator-prometheus": {"version":"v1.0.12","error":"HookFailed: timeout","retryInSeconds":45},
			"prometheus": {"waitsFor":["operator-prometheus","storage"],"error":"previous attempt"},
			"ingress-nginx": {"step":"apply","error":"previous attempt"},
			"storage": {"step":"newStep","futureField":true},
			"cert-manager": {}
		}
	}`
	client, requests := newFakeClient(map[string]*Response{"/api/v1/converge": ok([]byte(body))})

	snapshot, err := client.Converge(t.Context())
	require.NoError(t, err)
	require.Equal(t, []request{{"/api/v1/converge", url.Values{"output": {"json"}}}}, *requests)
	require.False(t, snapshot.Converged)
	require.Equal(t, new(1.25), snapshot.DurationSeconds)
	require.Equal(t, converge.Package{
		Version: "v1.0.12", Error: "HookFailed: timeout", RetryInSeconds: 45,
	}, snapshot.Packages["operator-prometheus"])
	require.Equal(t, []string{"operator-prometheus", "storage"}, snapshot.Packages["prometheus"].WaitsFor)
	require.Equal(t, "newStep", snapshot.Packages["storage"].Step)
	require.Equal(t, "apply", snapshot.Packages["ingress-nginx"].Step)
	require.Equal(t, "previous attempt", snapshot.Packages["ingress-nginx"].Error)
}

func TestConvergeUsesControllerVerdict(t *testing.T) {
	for _, tc := range []struct {
		body string
		want converge.Snapshot
	}{
		{`{"converged":true}`, converge.Snapshot{Converged: true}},
		{`{"converged":false}`, converge.Snapshot{}},
		{`{"converged":false,"paused":true,"packages":{"global":{"waitingForHooks":true}}}`, converge.Snapshot{
			Paused: true, Packages: map[string]converge.Package{"global": {WaitingForHooks: true}},
		}},
		{`{"converged":false,"durationSeconds":0,"packages":{"global":{}}}`, converge.Snapshot{
			DurationSeconds: new(0.0), Packages: map[string]converge.Package{"global": {}},
		}},
	} {
		client, _ := newFakeClient(map[string]*Response{"/api/v1/converge": ok([]byte(tc.body))})
		snapshot, err := client.Converge(t.Context())
		require.NoError(t, err, tc.body)
		require.Equal(t, &tc.want, snapshot, tc.body)
	}
}

func TestConvergeRejectsInvalidResponse(t *testing.T) {
	for _, tc := range []struct {
		body  string
		field string
	}{
		{`null`, "converged"},
		{`{}`, "converged"},
		{`{"converged":null}`, "converged"},
		{`{"converged":"false"}`, "converged"},
		{`{"converged":false,"packages":{"prometheus":{"waitsFor":"global"}}}`, "waitsFor"},
	} {
		client, _ := newFakeClient(map[string]*Response{"/api/v1/converge": ok([]byte(tc.body))})
		snapshot, err := client.Converge(t.Context())
		require.ErrorContains(t, err, "/api/v1/converge", tc.body)
		require.ErrorContains(t, err, tc.field, tc.body)
		require.Nil(t, snapshot, tc.body)
	}
}

func TestConvergePreservesStatusError(t *testing.T) {
	client, _ := newFakeClient(map[string]*Response{
		"/api/v1/converge": {StatusCode: http.StatusForbidden, Body: []byte("forbidden")},
	})
	snapshot, err := client.Converge(t.Context())
	require.Nil(t, snapshot)
	var status *StatusError
	require.ErrorAs(t, err, &status)
	require.Equal(t, http.StatusForbidden, status.StatusCode)
}

func TestConvergeRaw(t *testing.T) {
	for _, tc := range []struct {
		format, body string
		invalid      bool
	}{
		{OutputJSON, `{"converged":false,"packages":{"a":{"waitsFor":["b","c"],"extra":42}},"future":9007199254740993}`, false},
		{OutputYAML, "converged: false\npackages:\n  a:\n    waitsFor: [b, c]\n    extra: 42\n", false},
		{OutputJSON, `{"converged":null}`, true},
		{OutputYAML, "paused: true\n", true},
		{OutputYAML, "converged: 'false'\n", true},
	} {
		client, requests := newFakeClient(map[string]*Response{"/api/v1/converge": ok([]byte(tc.body))})
		body, err := client.ConvergeRaw(t.Context(), tc.format)
		require.Equal(t, []request{{"/api/v1/converge", url.Values{"output": {tc.format}}}}, *requests)
		if tc.invalid {
			require.ErrorContains(t, err, "converged")
			require.Nil(t, body)
		} else {
			require.NoError(t, err)
			require.Equal(t, tc.body, string(body))
		}
	}
}

func TestConvergeProtected(t *testing.T) {
	ca := newTestCA(t)
	server := newProtectedTestServer(t, ca.issue(t, true, nil), nil, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/api/v1/converge?output=json" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+protectedTestToken {
			http.Error(w, "access denied", http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte(`{"converged":true}`))
	})
	pod := controllerPodForTestServer(t, server.URL)
	for _, token := range []string{protectedTestToken, "no-debug-access"} {
		kubeCl := fake.NewClientset(servingCAConfigMap(ca.pem))
		client, err := NewForPod(t.Context(), &rest.Config{BearerToken: token}, kubeCl, pod)
		require.NoError(t, err)
		snapshot, err := client.Converge(t.Context())
		if token == protectedTestToken {
			require.NoError(t, err)
			require.True(t, snapshot.Converged)
		} else {
			var status *StatusError
			require.ErrorAs(t, err, &status)
			require.Equal(t, http.StatusForbidden, status.StatusCode)
			require.Nil(t, snapshot)
		}
		requireServingCAReadOnly(t, kubeCl)
	}
}
