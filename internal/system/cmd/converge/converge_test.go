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

package convergecmd_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	system "github.com/deckhouse/deckhouse-cli/internal/system/cmd"
)

const (
	pods  = "/api/v1/namespaces/d8-system/pods"
	route = pods + "/leader:4222/proxy/api/v1/converge"
)

func run(t *testing.T, server string, args ...string) (string, error) {
	t.Helper()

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
`, server), 0600))
	var out bytes.Buffer
	cmd := system.NewCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.SetArgs(append([]string{"converge", "--context", "chosen", "-k", config}, args...))
	err := cmd.ExecuteContext(t.Context())
	return out.String(), err
}

func leader(w http.ResponseWriter, name, flags string) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"kind":"PodList","apiVersion":"v1","items":[{
 "metadata":{"namespace":"d8-system","name":%q,"uid":%q},
 "spec":{"containers":[
 {"name":"sidecar","env":[{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"}]},
 {"name":"deckhouse","ports":[{"name":"self","containerPort":4222}],
 "env":[{"name":"ADDON_OPERATOR_LISTEN_ADDRESS","valueFrom":{"fieldRef":{"fieldPath":"status.podIP"}}}%s]}]},
 "status":{"podIP":"127.0.0.1"}
 }]}`, name, name, flags)
}

const v2 = `,{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"}`

func TestConvergeReadsLeader(t *testing.T) {
	const jsonBody = `{"converged":false,"newField":"untouched","packages":{"global":{"step":"startHooks"}}}`
	const yamlBody = "converged: false\nnewField: untouched\npackages:\n  global: {step: startHooks}\n"
	for _, tc := range []struct {
		name           string
		args           []string
		format, output string
	}{
		{"tree", nil, "json", "Converging   ● 1 running   ○ 0 waiting\n\n● global · synchronizing hooks\n"},
		{"json", []string{"-o", "json"}, "json", jsonBody + "\n"},
		{"yaml", []string{"--output=yaml"}, "yaml", yamlBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan string, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.Method + " " + r.URL.RequestURI()
				switch r.URL.Path {
				case pods:
					leader(w, "leader", v2)
				case route:
					if r.URL.Query().Get("output") == "yaml" {
						fmt.Fprint(w, yamlBody)
					} else {
						fmt.Fprint(w, jsonBody)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			out, err := run(t, server.URL, tc.args...)
			require.NoError(t, err)
			require.Equal(t, tc.output, out)
			require.Len(t, requests, 2)
			require.Equal(t, "GET "+pods+"?labelSelector=app%3Ddeckhouse%2Cleader%3Dtrue", <-requests)
			require.Equal(t, "GET "+route+"?output="+tc.format, <-requests)
		})
	}
}

func TestConvergeValidatesFlagsBeforeConnecting(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"extra"}, "unknown command"},
		{[]string{"-o", "table"}, "unsupported output"},
		{[]string{"-w", "-o", "yaml"}, "--watch requires text"},
		{[]string{"--output=json", "--watch"}, "--watch requires text"},
	} {
		out, err := run(t, "http://127.0.0.1:0", tc.args...)
		require.ErrorContains(t, err, tc.want)
		require.Empty(t, out)
	}
}

func TestConvergeDoesNotGuessTheEngine(t *testing.T) {
	const protected = `,{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`
	for _, tc := range []struct{ name, flags, want string }{
		{"classic", "", "d8 system queue main"},
		{"classic protected", protected + `,{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"false"}`, "d8 system queue main"},
		{"unknown", `,{"name":"DECKHOUSE_ENABLE_MODULE_V2","valueFrom":{"fieldRef":{"fieldPath":"status.phase"}}}`, "unsupported DECKHOUSE_ENABLE_MODULE_V2"},
		{"protected", v2 + protected, "cannot read CA"},
		{"missing v2 endpoint", v2, "HTTP 404"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case pods:
					leader(w, "leader", tc.flags)
				case "/api/v1/namespaces/d8-system/configmaps/kube-rbac-proxy-ca.crt":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"cannot read CA","reason":"Forbidden","code":403}`)
				case route:
					http.NotFound(w, r)
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			out, err := run(t, server.URL)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out)
		})
	}
}
