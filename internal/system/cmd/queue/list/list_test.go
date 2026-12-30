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

package list_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	system "github.com/deckhouse/deckhouse-cli/internal/system/cmd"
)

const (
	pods  = "/api/v1/namespaces/d8-system/pods"
	route = pods + "/leader:4222/proxy/api/v1/queues/dump"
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
	cmd.SetArgs(append([]string{"queue", "list", "--context", "chosen", "-k", config}, args...))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := cmd.ExecuteContext(ctx)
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

func TestListV2(t *testing.T) {
	const jsonBody = `{"lanes":{"pkg":{"main":{"state":"running","inFlight":{"hook":"pkg/hooks/a.go","kind":"Event","runningFor":"3s"},"waiting":{"count":0}},"empty":{"state":"idle","waiting":{"count":0}}}},"extra":42}`
	const yamlBody = "lanes:\n  pkg:\n    empty: {state: idle, waiting: {count: 0}}\nextra: 42\n"
	for _, tc := range []struct {
		name             string
		args             []string
		format, expected string
	}{
		{"text", nil, "json", "Hook queues   ● 1 running   1 idle   0 tasks waiting\n\npkg\n└─● main\n    1. ● a.go · running 3s · Event\n"},
		{"empty", []string{"-e"}, "json", "Hook queues   ● 1 running   1 idle   0 tasks waiting\n\npkg\n├─· empty · idle\n│\n└─● main\n    1. ● a.go · running 3s · Event\n"},
		{"json", []string{"-o", "json"}, "json", jsonBody + "\n"},
		{"yaml", []string{"--output=yaml", "--show-empty"}, "yaml", yamlBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				switch r.URL.Path {
				case pods:
					if r.URL.Query().Get("labelSelector") != "app=deckhouse,leader=true" {
						t.Errorf("unexpected selector %s", r.URL)
					}
					leader(w, "leader", v2)
				case route:
					if r.URL.RawQuery != "output="+tc.format {
						t.Errorf("unexpected query %s", r.URL)
					}
					if tc.format == "yaml" {
						fmt.Fprint(w, yamlBody)
					} else {
						fmt.Fprint(w, jsonBody)
					}
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			out, err := run(t, server.URL, tc.args...)
			require.NoError(t, err)
			require.Equal(t, tc.expected, out)
			require.EqualValues(t, 2, requests.Load())
		})
	}
}

func TestListWatchFollowsLeader(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case pods:
			if calls.Load() == 0 {
				leader(w, "leader", v2)
			} else {
				leader(w, "new", v2)
			}
		case route:
			calls.Add(1)
			fmt.Fprint(w, `{"lanes":{"pkg":{"a":{"state":"idle","waiting":{"count":0}}}}}`)
		case strings.Replace(route, "leader", "new", 1):
			calls.Add(1)
			http.Error(w, "denied", http.StatusForbidden)
		default:
			t.Errorf("unexpected request %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	out, err := run(t, server.URL, "--watch")
	require.ErrorContains(t, err, "HTTP 403")
	require.Equal(t, "All hook queues idle (1)\n", out)
	require.EqualValues(t, 2, calls.Load())
}

func TestListClassicUsesExec(t *testing.T) {
	var execs atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case pods:
			leader(w, "leader", "")
		case pods + "/leader/exec":
			execs.Add(1)
			query := r.URL.Query()
			command := strings.Join(query["command"], " ")
			if r.Method != http.MethodPost || query.Get("container") != "deckhouse" ||
				!strings.Contains(command, "curl") || !strings.Contains(command, "/queue/list.json?showEmpty=true") {
				t.Errorf("unexpected exec request %s %s", r.Method, r.URL)
			}
			http.Error(w, "denied", http.StatusForbidden)
		default:
			t.Errorf("unexpected request %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	out, err := run(t, server.URL, "-e", "-o", "json")
	require.ErrorContains(t, err, "pods/exec")
	require.Empty(t, out)
	require.EqualValues(t, 1, execs.Load())
}

func TestListEngineAndTransport(t *testing.T) {
	const protected = `,{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`
	for _, tc := range []struct {
		name, flags string
		args        []string
		want        string
	}{
		{"classic protected", protected, []string{"--http"}, "--http cannot be used with a protected controller API"},
		{"unknown engine", `,{"name":"DECKHOUSE_ENABLE_MODULE_V2","valueFrom":{"fieldRef":{"fieldPath":"status.phase"}}}`, nil, "unsupported DECKHOUSE_ENABLE_MODULE_V2"},
		{"module v2 protected", v2 + protected, nil, "cannot read CA"},
		{"module v2 port forward", v2, []string{"--http"}, "Omit --http"},
		{"module v2 missing route", v2, nil, "HTTP 404"},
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
			out, err := run(t, server.URL, tc.args...)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out)
		})
	}
}

func TestListRejectsStructuredWatch(t *testing.T) {
	for _, format := range []string{"yaml", "json"} {
		out, err := run(t, "http://127.0.0.1:0", "-w", "-o", format)
		require.ErrorContains(t, err, "only supported with text")
		require.Empty(t, out)
	}
}
