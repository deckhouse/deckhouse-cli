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

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/flags"
)

func readFixture(t *testing.T, name string, out any) []byte {
	t.Helper()

	data, err := os.ReadFile(filepath.Join("apiclient", "testdata", name))
	require.NoError(t, err)

	if out != nil {
		require.NoError(t, json.Unmarshal(data, out))
	}

	return data
}

const queuesText = `Hook queues   ● 1 running   × 1 retrying   1 idle   1 task waiting

prometheus
├─● main · 1 waiting
│   1. ● config.go · running 1s · Event (rules)
│   2. ○ labels.go · waiting 300ms · Event
│
└─× rules
    1. × rules.go · retry in 2s · 1 failure
         hook failed: exit status 1
`

// requestLog records the request URIs the fake API server got.
type requestLog struct {
	mu   sync.Mutex
	uris []string
}

func (l *requestLog) add(uri string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.uris = append(l.uris, uri)
}

// take returns the recorded URIs and starts over.
func (l *requestLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	uris := l.uris
	l.uris = nil

	return uris
}

// fakeAPIServer stands in for the Kubernetes API: it lists the leader pod and
// answers pods/proxy requests to its "self" port with the controller's routes.
// The leader has an unprotected controller API and a kube-rbac-proxy sidecar
// whose "https" port serves only the classic debug API.
func fakeAPIServer(t *testing.T, log *requestLog) *httptest.Server {
	t.Helper()

	const proxy = "/api/v1/namespaces/d8-system/pods/deckhouse-0:4222/proxy"

	queues := readFixture(t, "queues.json", nil)
	schedule := readFixture(t, "scheduler.json", nil)
	node := readFixture(t, "scheduler_node.json", nil)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.add(r.URL.RequestURI())

		switch r.URL.Path {
		case "/api/v1/namespaces/d8-system/pods":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"kind":"PodList","apiVersion":"v1","items":[{"metadata":{"name":"deckhouse-0","namespace":"d8-system"},`+
				`"spec":{"containers":[{"name":"deckhouse","ports":[{"name":"self","containerPort":4222}],`+
				`"env":[{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"false"},`+
				`{"name":"ADDON_OPERATOR_LISTEN_ADDRESS","valueFrom":{"fieldRef":{"fieldPath":"status.podIP"}}}]},`+
				`{"name":"kube-rbac-proxy","ports":[{"name":"https","containerPort":4204}]}]}}]}`)
		case proxy + "/healthz":
			fmt.Fprint(w, "ok")
		case proxy + "/readyz":
			http.Error(w, "Startup converge in progress", http.StatusInternalServerError)
		case proxy + "/api/v1/scheduler/dump":
			switch {
			case r.URL.Query().Get("output") == "yaml":
				fmt.Fprint(w, "paused: true\nnodes: {}\n")
			case r.URL.Query().Get("name") == "":
				_, _ = w.Write(schedule)
			case r.URL.Query().Get("name") == "monitoring-kubernetes":
				_, _ = w.Write(node)
			default:
				fmt.Fprint(w, "null")
			}
		case proxy + "/api/v1/queues/dump":
			if r.URL.Query().Get("output") == "yaml" {
				fmt.Fprint(w, "lanes: {}\n")

				return
			}

			_, _ = w.Write(queues)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	return server
}

func runAPI(t *testing.T, server *httptest.Server, args ...string) (string, error) {
	t.Helper()

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfig, fmt.Appendf(nil, `apiVersion: v1
kind: Config
clusters:
- name: fake
  cluster:
    server: %s
contexts:
- name: fake
  context:
    cluster: fake
    user: fake
current-context: fake
users:
- name: fake
  user: {}
`, server.URL), 0o600))

	system := &cobra.Command{Use: "system"}
	flags.AddPersistentFlags(system)
	system.AddCommand(NewCommand())

	var out bytes.Buffer

	system.SetOut(&out)
	system.SetErr(&out)
	system.SetArgs(append([]string{"api", "--kubeconfig", kubeconfig}, args...))
	system.SilenceUsage = true
	system.SilenceErrors = true

	err := system.Execute()

	return out.String(), err
}

func TestCommandsGoThroughPodsProxy(t *testing.T) {
	var log requestLog

	server := fakeAPIServer(t, &log)

	out, err := runAPI(t, server, "queues", "dump", "-o", "text")
	require.NoError(t, err)
	require.Equal(t, queuesText, out)
	require.Equal(t, []string{
		"/api/v1/namespaces/d8-system/pods?labelSelector=app%3Ddeckhouse%2Cleader%3Dtrue",
		"/api/v1/namespaces/d8-system/pods/deckhouse-0:4222/proxy/api/v1/queues/dump?output=json",
	}, log.take())

	out, err = runAPI(t, server, "queues", "dump", "--name", "prometheus", "-o", "text")
	require.NoError(t, err)
	require.Contains(t, out, "└─· sync · idle")
	require.Contains(t, out, "retry in 2s")
	require.Equal(t, "/api/v1/namespaces/d8-system/pods/deckhouse-0:4222/proxy/api/v1/queues/dump?name=prometheus&output=json", log.take()[1])

	out, err = runAPI(t, server, "queues", "dump", "--name", "prometheus")
	require.NoError(t, err)
	require.Equal(t, "lanes: {}\n", out, "yaml is passed through as the controller encodes it")
	require.Equal(t, "/api/v1/namespaces/d8-system/pods/deckhouse-0:4222/proxy/api/v1/queues/dump?name=prometheus&output=yaml", log.take()[1])

	out, err = runAPI(t, server, "healthz")
	require.NoError(t, err)
	require.Equal(t, "ok\n", out)

	out, err = runAPI(t, server, "readyz")
	require.ErrorIs(t, err, apiclient.ErrNotReady)
	require.EqualError(t, err, "not ready: Startup converge in progress")
	require.Empty(t, out)

	_, err = runAPI(t, server, "scheduler", "dump", "-o", "table")
	require.EqualError(t, err, `unknown output "table", want yaml, json or text`)

	_, err = runAPI(t, server, "requirements", "dump", "-o", "text")
	require.EqualError(t, err, `unknown output "text", want yaml or json`)

	_, err = runAPI(t, server, "get", "api/v1/queues/dump")
	require.ErrorContains(t, err, "PATH must be an absolute path")
}

func TestSchedulerDump(t *testing.T) {
	const pods = "/api/v1/namespaces/d8-system/pods"
	const leader = pods + "?labelSelector=app%3Ddeckhouse%2Cleader%3Dtrue"
	const dump = pods + "/deckhouse-0:4222/proxy/api/v1/scheduler/dump?"

	var log requestLog
	server := fakeAPIServer(t, &log)
	for _, tc := range []struct {
		name  string
		args  []string
		query string
		want  string
	}{
		{"table", []string{"-o", "text"}, "output=json", `Scheduler  ·  4 entries  ·  Paused No

NAME                   VERSION  ORDER  EFF  DECISION  GATE    CONVERGED  REASON
kube-proxy             v1.80.0     36   36  Forbid    Closed  Yes        DisabledByScript
demo-report            v0.1.0     450  999  Enable    Closed  No         Enabled
monitoring-kubernetes  v1.1.5     999  999  Enable    Closed  No         Enabled
prometheus             v1.0.34    999  999  Enable    Open    No         Enabled
`},
		{"details", []string{"--name", "monitoring-kubernetes", "-o", "text"}, "name=monitoring-kubernetes&output=json", `monitoring-kubernetes v1.1.5

  Decision          Enable
  Reason            Enabled

  Order             999
  Effective order   999
  Gate              Closed
  Converged         No

  Dependencies
  ├─ prometheus  >=0.0.0  required
  └─ upmeter  >=1.0.13  optional

  Subscriptions     global
`},
		{"default yaml", nil, "output=yaml", "paused: true\nnodes: {}\n"},
		{"json", []string{"-o", "json"}, "output=json", string(readFixture(t, "scheduler.json", nil))},
		{"named json", []string{"--name", "monitoring-kubernetes", "-o", "json"}, "name=monitoring-kubernetes&output=json", string(readFixture(t, "scheduler_node.json", nil))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := runAPI(t, server, append([]string{"scheduler", "dump"}, tc.args...)...)
			requests := log.take()
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, []string{leader, dump + tc.query}, requests)
		})
	}

	out, err := runAPI(t, server, "scheduler", "dump", "--name", "missing", "-o", "text")
	require.ErrorIs(t, err, apiclient.ErrUnknownPackage)
	require.Empty(t, out)
	require.Equal(t, []string{leader, dump + "name=missing&output=json"}, log.take())
}
