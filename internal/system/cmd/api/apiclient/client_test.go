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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/hookqueue"
	"github.com/deckhouse/deckhouse-cli/internal/packages"
	"github.com/deckhouse/deckhouse-cli/internal/scheduler"
)

// Package fixtures include only the diagnostic fields needed by the text renderer.

func fixture(t *testing.T, name string) []byte {
	t.Helper()

	data, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)

	return data
}

// decodeStrict fails on any field the controller sends that the type lacks.
func decodeStrict(t *testing.T, name string, out any) {
	t.Helper()

	decoder := json.NewDecoder(bytes.NewReader(fixture(t, name)))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(out), name)
}

func TestTypesMatchControllerOutput(t *testing.T) {
	var queues hookqueue.Snapshot
	decodeStrict(t, "queues.json", &queues)
	require.Len(t, queues.Lanes["prometheus"], 3)
	require.Equal(t, "hook failed: exit status 1", queues.Lanes["prometheus"]["rules"].Failure.Error)
	require.Equal(t, "1.5s", queues.Lanes["prometheus"]["main"].InFlight.RunningFor)
	require.Equal(t, 1, queues.Lanes["prometheus"]["main"].Waiting.ByHook["prometheus/hooks/labels.go"])
	require.Equal(t, "idle", queues.Lanes["prometheus"]["sync"].State)

	var schedule scheduler.Snapshot
	decodeStrict(t, "scheduler.json", &schedule)
	require.Equal(t, new(false), schedule.Paused)
	require.Equal(t, scheduler.Forbid, schedule.Nodes["kube-proxy"].Decision.Kind)
	require.Equal(t, new(true), schedule.Nodes["kube-proxy"].Converged)
	require.Equal(t, new(false), schedule.Nodes["kube-proxy"].Gate)
	require.Equal(t, new(true), schedule.Nodes["prometheus"].Gate)
	require.Equal(t, uint(999), schedule.Nodes["demo-report"].EffectiveOrder)
	require.Contains(t, schedule.Nodes["demo-report"].Dependencies, "prometheus")
	require.Empty(t, schedule.Nodes["demo-report"].Dependencies["prometheus"].Constraint)

	var node scheduler.Node
	decodeStrict(t, "scheduler_node.json", &node)
	require.Equal(t, schedule.Nodes["monitoring-kubernetes"], node)
	require.Equal(t, scheduler.Dependency{Constraint: ">=0.0.0"}, node.Dependencies["prometheus"])
	require.Equal(t, scheduler.Dependency{Constraint: ">=1.0.13", Optional: true}, node.Dependencies["upmeter"])
	require.Equal(t, []string{"global"}, node.Subscriptions)

	var app packages.Package
	decodeStrict(t, "package_app.json", &app)
	require.Equal(t, "team-a", app.Info.Namespace)
	require.Equal(t, "NoResourceReconciliation", app.Report.Current.Maintenance)

	var module packages.Package
	decodeStrict(t, "package_module.json", &module)
	require.Equal(t, "v1.0.34", module.Report.CurrentVersion)
	require.Equal(t, "EventHookFailed", module.Observed.HookFailure.Reason)
	require.Equal(t, 2, module.Lanes[0].Waiting)

	var dump packages.Snapshot
	decodeStrict(t, "packages.json", &dump)
	require.Equal(t, app, dump.Apps["team-a.my-app"])
	require.Equal(t, module, dump.Modules["prometheus"])
	require.Nil(t, dump.Modules["flant-integration"].Info)

	var global GlobalModule
	decodeStrict(t, "global.json", &global)
	require.Equal(t, map[string]bool{"prometheus": true, "istio": false}, global.Info.Dynamic)

	var snapshots Snapshots
	decodeStrict(t, "snapshots.json", &snapshots)
	require.Nil(t, snapshots["hooks/b.go"], "a hook without Kubernetes bindings maps to null")

	pods := snapshots["hooks/a.go"]["pods"]
	require.Len(t, pods.Snapshot, 2)
	require.Equal(t, "web-0", pods.Snapshot[0].Object["metadata"].(map[string]any)["name"])
	require.Equal(t, map[string]any{"name": "web-0"}, pods.Snapshot[0].FilterResult)
	require.Nil(t, pods.Snapshot[1].Object, "the object is dropped when only filter results are kept")
	require.Equal(t, "only-result", pods.Snapshot[1].FilterResult)
	require.Equal(t, CachedObjectsInfo{Count: 2, Added: 3, Deleted: 1}, pods.Operations.SinceStart)

	var requirements RequirementsDump
	decodeStrict(t, "requirements.json", &requirements)
	require.Equal(t, "1.31.4", requirements["global.discovery.kubernetesVersion"])
}

func TestQueuesRejectInvalidSnapshot(t *testing.T) {
	for _, body := range []string{
		`{"queues":{}}`,
		`{"lanes":null}`,
		`{"lanes":{"pkg":{"q":{"waiting":{"count":-1}}}}}`,
		`{"lanes":{"pkg":{"q":{"waiting":{"count":0,"items":[{"hook":"test"}]}}}}}`,
	} {
		client, _ := newFakeClient(map[string]*Response{"/api/v1/queues/dump": ok([]byte(body))})
		snapshot, err := client.Queues(t.Context(), "")
		require.ErrorContains(t, err, "decode /api/v1/queues/dump")
		require.Nil(t, snapshot)
	}
}

func TestSchedulerRejectsMissingNodes(t *testing.T) {
	for _, body := range []string{`null`, `{}`, `{"nodes":null}`} {
		client, _ := newFakeClient(map[string]*Response{"/api/v1/scheduler/dump": ok([]byte(body))})
		snapshot, err := client.Scheduler(t.Context())
		require.ErrorContains(t, err, "decode /api/v1/scheduler/dump")
		require.Nil(t, snapshot)
	}
}

func TestPackageDiagnostics(t *testing.T) {
	const path = "/api/v1/packages/dump"
	client, requests := newFakeClient(map[string]*Response{path: ok(fixture(t, "packages.json"))})
	dump, err := client.Packages(t.Context())
	require.NoError(t, err)
	require.Len(t, dump.Apps, 1)
	require.Len(t, dump.Modules, 2)
	require.Equal(t, []request{{path, url.Values{"output": {"json"}}}}, *requests)

	client, requests = newFakeClient(map[string]*Response{path: ok(fixture(t, "package_app.json"))})
	pkg, err := client.Package(t.Context(), "team-a.my-app")
	require.NoError(t, err)
	require.Equal(t, dump.Apps["team-a.my-app"], *pkg)
	require.Equal(t, []request{{path, url.Values{"name": {"team-a.my-app"}, "output": {"json"}}}}, *requests)

	raw := []byte(`{"report":{"currentVersion":"v1","current":{"acceptedValues":{"secret":"private"}}},"observed":{},"info":{"running":true,"values":{"password":"private"},"repository":{"password":"private"}},"future":"kept"}`)
	client, _ = newFakeClient(map[string]*Response{path: ok(raw)})
	pkg, err = client.Package(t.Context(), "monitoring")
	require.NoError(t, err)
	require.Equal(t, "v1", pkg.Report.CurrentVersion)
	projection, err := json.Marshal(pkg)
	require.NoError(t, err)
	require.NotContains(t, string(projection), "private")
	encoded, err := client.Get(t.Context(), path, url.Values{"name": {"monitoring"}, "output": {"json"}})
	require.NoError(t, err)
	require.Equal(t, raw, encoded)
}

func TestRejectInvalidPackageDumps(t *testing.T) {
	const path = "/api/v1/packages/dump"
	for _, body := range []string{`null`, `{}`, `{"apps":null,"modules":{}}`, `{"apps":{},"modules":{"legacy":{"running":true}}}`, `{"apps":{"team.app":null},"modules":{}}`} {
		client, _ := newFakeClient(map[string]*Response{path: ok([]byte(body))})
		dump, err := client.Packages(t.Context())
		require.ErrorContains(t, err, "decode "+path)
		require.Nil(t, dump)
	}
	client, _ := newFakeClient(map[string]*Response{path: ok([]byte(`{"definition":{"version":"v1"},"running":true}`))})
	pkg, err := client.Package(t.Context(), "legacy")
	require.ErrorContains(t, err, "missing report")
	require.Nil(t, pkg)
}

type request struct {
	path  string
	query url.Values
}

// fakeTransport answers from a table keyed by path and records the requests.
type fakeTransport struct {
	requests  *[]request
	responses map[string]*Response
}

func (f fakeTransport) Get(_ context.Context, path string, query url.Values) (*Response, error) {
	*f.requests = append(*f.requests, request{path: path, query: query})

	if resp, ok := f.responses[path]; ok {
		return resp, nil
	}

	return &Response{StatusCode: http.StatusNotFound, Body: []byte("404 page not found\n")}, nil
}

func newFakeClient(responses map[string]*Response) (*Client, *[]request) {
	var requests []request

	return New(fakeTransport{requests: &requests, responses: responses}), &requests
}

func ok(body []byte) *Response { return &Response{StatusCode: http.StatusOK, Body: body} }

func TestClientRoutesEveryEndpoint(t *testing.T) {
	ctx := context.Background()
	null := []byte("null\n")

	client, requests := newFakeClient(map[string]*Response{
		"/healthz":                              ok([]byte("ok")),
		"/endpoints":                            ok([]byte("GET /healthz\nGET /api/v1/queues/dump\nGET /debug/pprof/*\n")),
		"/metrics":                              ok([]byte("deckhouse_tasks_queue_length 0\n")),
		"/debug/pprof/heap":                     ok([]byte("profile")),
		"/api/v1/queues/dump":                   ok(fixture(t, "queues.json")),
		"/api/v1/scheduler/dump":                ok(null),
		"/api/v1/requirements/dump":             ok(fixture(t, "requirements.json")),
		"/api/v1/packages/dump":                 ok(null),
		"/api/v1/packages/global/dump":          ok(null),
		"/api/v1/packages/render/prometheus":    ok([]byte("---\nkind: ConfigMap\n")),
		"/api/v1/packages/render/no-chart":      {StatusCode: http.StatusBadRequest, Body: []byte("package has no Helm chart\n")},
		"/api/v1/packages/snapshots/prometheus": ok(fixture(t, "snapshots.json")),
	})

	healthz, err := client.Healthz(ctx)
	require.NoError(t, err)
	require.Equal(t, "ok", healthz)

	endpoints, err := client.Endpoints(ctx)
	require.NoError(t, err)
	require.Equal(t, []Endpoint{{"GET", "/healthz"}, {"GET", "/api/v1/queues/dump"}, {"GET", "/debug/pprof/*"}}, endpoints)

	metrics, err := client.Metrics(ctx)
	require.NoError(t, err)
	require.Equal(t, "deckhouse_tasks_queue_length 0\n", string(metrics))

	profile, err := client.Pprof(ctx, "heap", url.Values{"debug": {"1"}})
	require.NoError(t, err)
	require.Equal(t, "profile", string(profile))

	queues, err := client.Queues(ctx, "prometheus")
	require.NoError(t, err)
	require.Len(t, queues.Lanes["prometheus"], 3)

	node, err := client.SchedulerNode(ctx, "unknown")
	require.ErrorIs(t, err, ErrUnknownPackage, "null is an unknown package")
	require.EqualError(t, err, `scheduler node "unknown": unknown package`)
	require.Nil(t, node)

	requirements, err := client.Requirements(ctx)
	require.NoError(t, err)
	require.Equal(t, "22.04", requirements["nodesMinimalOSVersionUbuntu"])

	pkg, err := client.Package(ctx, "unknown")
	require.ErrorIs(t, err, ErrUnknownPackage)
	require.EqualError(t, err, `package "unknown": unknown package`)
	require.Nil(t, pkg)

	global, err := client.Global(ctx)
	require.ErrorIs(t, err, ErrGlobalNotLoaded, "null before the runtime initializes the global module")
	require.Nil(t, global)

	manifests, err := client.Render(ctx, "prometheus")
	require.NoError(t, err)
	require.Equal(t, "---\nkind: ConfigMap\n", manifests)

	_, err = client.Render(ctx, "no-chart")
	require.ErrorIs(t, err, ErrBadRequest)
	require.EqualError(t, err, "GET /api/v1/packages/render/no-chart: HTTP 400: package has no Helm chart")

	snapshots, err := client.Snapshots(ctx, "prometheus")
	require.NoError(t, err)
	require.Contains(t, snapshots, "hooks/a.go")

	_, err = client.Snapshots(ctx, "missing")
	require.ErrorIs(t, err, ErrNotFound)

	var statusErr *StatusError
	require.ErrorAs(t, err, &statusErr)
	require.Equal(t, http.StatusNotFound, statusErr.StatusCode)

	_, err = client.Get(ctx, "/api/v1/packages/dump", url.Values{"output": {"yaml"}})
	require.NoError(t, err)

	require.Equal(t, []request{
		{"/healthz", nil},
		{"/endpoints", nil},
		{"/metrics", nil},
		{"/debug/pprof/heap", url.Values{"debug": {"1"}}},
		{"/api/v1/queues/dump", url.Values{"output": {"json"}, "name": {"prometheus"}}},
		{"/api/v1/scheduler/dump", url.Values{"output": {"json"}, "name": {"unknown"}}},
		{"/api/v1/requirements/dump", url.Values{"output": {"json"}}},
		{"/api/v1/packages/dump", url.Values{"output": {"json"}, "name": {"unknown"}}},
		{"/api/v1/packages/global/dump", url.Values{"output": {"json"}}},
		{"/api/v1/packages/render/prometheus", nil},
		{"/api/v1/packages/render/no-chart", nil},
		{"/api/v1/packages/snapshots/prometheus", url.Values{"output": {"json"}}},
		{"/api/v1/packages/snapshots/missing", url.Values{"output": {"json"}}},
		{"/api/v1/packages/dump", url.Values{"output": {"yaml"}}},
	}, *requests)
}

func TestStatusErrorUnwrapsToSentinel(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   error
	}{
		{http.StatusNotFound, ErrNotFound},
		{http.StatusBadRequest, ErrBadRequest},
		{http.StatusInternalServerError, ErrServerError},
		{http.StatusBadGateway, ErrServerError},
		{http.StatusConflict, nil},
	} {
		err := error(&StatusError{Path: "/x", StatusCode: tc.status})

		for _, sentinel := range []error{ErrNotFound, ErrBadRequest, ErrServerError} {
			require.Equal(t, sentinel == tc.want, errors.Is(err, sentinel), "HTTP %d is %v", tc.status, sentinel)
		}
	}
}

func TestReadyz(t *testing.T) {
	for _, tc := range []struct {
		name    string
		resp    *Response
		want    Readiness
		wantErr string
	}{
		{"ready", ok([]byte("Startup converge done.\n")), Readiness{Ready: true, Message: "Startup converge done."}, ""},
		{"converging", &Response{StatusCode: http.StatusInternalServerError, Body: []byte("Startup converge in progress\n")}, Readiness{Message: "Startup converge in progress"}, ""},
		{"unexpected", &Response{StatusCode: http.StatusBadGateway, Body: []byte("bad gateway")}, Readiness{}, "GET /readyz: HTTP 502: bad gateway"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newFakeClient(map[string]*Response{"/readyz": tc.resp})

			readiness, err := client.Readyz(context.Background())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, readiness)
		})
	}
}
