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

package mainqueue_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	system "github.com/deckhouse/deckhouse-cli/internal/system/cmd"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

const pods = "/api/v1/namespaces/d8-system/pods"

func run(t *testing.T, env string, checkTransport func(*http.Request), args ...string) error {
	t.Helper()

	var lookups, attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == pods {
			lookups.Add(1)
			assert.Equal(t, http.MethodGet, r.Method)
			assert.Equal(t, "app=deckhouse,leader=true", r.URL.Query().Get("labelSelector"))
			leader(w, env)
			return
		}

		attempts.Add(1)
		if checkTransport == nil {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		} else {
			checkTransport(r)
		}
		http.Error(w, "denied", http.StatusForbidden)
	}))
	t.Cleanup(server.Close)

	config := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(config, fmt.Appendf(nil, `apiVersion: v1
kind: Config
clusters:
- name: test
  cluster: {server: %s}
contexts:
- name: chosen
  context: {cluster: test}
current-context: unused
`, server.URL), 0600))

	var out bytes.Buffer
	cmd := system.NewCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.SetArgs(append([]string{"queue", "main", "-k", config, "--context", "chosen"}, args...))
	err := cmd.ExecuteContext(t.Context())
	require.Empty(t, out.String())
	require.EqualValues(t, 1, lookups.Load())
	if checkTransport != nil {
		require.Positive(t, attempts.Load())
	}

	return err
}

func leader(w http.ResponseWriter, env string) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"kind":"PodList","apiVersion":"v1","items":[{
 "metadata":{"namespace":"d8-system","name":"leader"},
 "spec":{"containers":[
 {"name":"sidecar","env":[{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"}]},
 {"name":"deckhouse","env":[%s]}]}
 }]}`, env)
}

func TestMainModuleV2(t *testing.T) {
	const hint = `The main queue is not available in Module v2.

Use 'd8 system converge' to check module convergence.
Use 'd8 system queue list' to inspect hook queues.`

	const enabled = `{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"}`
	const protected = `,{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`
	for _, tc := range []struct {
		name string
		env  string
		args []string
	}{
		{"text", enabled, nil},
		{"json protected", enabled + protected, []string{"-o", "json"}},
		{"http", enabled, []string{"--http"}},
		{"http protected", enabled + protected, []string{"--http", "-o", "yaml"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := run(t, tc.env, nil, tc.args...)
			require.ErrorIs(t, err, diagnostic.Message(hint))
		})
	}
}

func TestMainClassic(t *testing.T) {
	for _, tc := range []struct {
		format string
		env    string
	}{
		{"text", ""},
		{"json", `{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"false"}`},
		{"yaml", `{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`},
	} {
		t.Run(tc.format, func(t *testing.T) {
			err := run(t, tc.env, func(r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, pods+"/leader/exec", r.URL.Path)
				assert.Equal(t, "deckhouse", r.URL.Query().Get("container"))
				assert.Contains(t, r.URL.Query()["command"], "http://localhost/queue/main."+tc.format)
			}, "-o", tc.format)
			require.ErrorContains(t, err, "pods/exec")
		})
	}
}

func TestMainClassicHTTP(t *testing.T) {
	err := run(t, "", func(r *http.Request) {
		assert.Equal(t, pods+"/leader/portforward", r.URL.Path)
	}, "--http")
	require.ErrorContains(t, err, "port-forward to pod")
}

func TestMainClassicProtectedHTTP(t *testing.T) {
	const protected = `{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`
	err := run(t, protected, nil, "--http")
	require.ErrorContains(t, err, "--http cannot be used with a protected controller API")
}

func TestMainCannotSelectEngine(t *testing.T) {
	const unresolved = `{"name":"DECKHOUSE_ENABLE_MODULE_V2","valueFrom":{"fieldRef":{"fieldPath":"status.phase"}}}`
	err := run(t, unresolved, nil, "--http")
	require.ErrorContains(t, err, "unsupported DECKHOUSE_ENABLE_MODULE_V2")
}
