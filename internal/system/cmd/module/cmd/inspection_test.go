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

package module_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	system "github.com/deckhouse/deckhouse-cli/internal/system/cmd"
)

const (
	pods      = "/api/v1/namespaces/d8-system/pods"
	modules   = "/apis/deckhouse.io/v1beta1/modules"
	moduleV2  = `{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"}`
	protected = `{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}`
)

func runList(t *testing.T, env string, handle http.HandlerFunc, args ...string) (string, error) {
	t.Helper()
	return runModule(t, env, handle, append([]string{"list"}, args...)...)
}

func runModule(t *testing.T, env string, handle http.HandlerFunc, args ...string) (string, error) {
	t.Helper()

	var lookups, calls, fallbacks, discovery atomic.Int32
	v2 := strings.Contains(env, moduleV2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/apis/deckhouse.io/v1beta1" {
			discovery.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if v2 {
				fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"deckhouse.io/v1beta1","resources":[{"name":"modules","kind":"Module"}]}`)
			} else {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","reason":"NotFound","code":404}`)
			}
			return
		}

		if v2 && r.URL.Path == pods+"/leader/exec" && strings.Contains(strings.Join(r.URL.Query()["command"], " "), "http://localhost/module/") {
			assert.Contains(t, r.URL.Query()["command"], "--fail")
			fallbacks.Add(1)
			http.Error(w, "legacy denied", http.StatusForbidden)
			return
		}

		if r.URL.Path != pods {
			calls.Add(1)
			if handle == nil {
				t.Errorf("unexpected request %s %s", r.Method, r.URL)
				http.NotFound(w, r)
				return
			}
			handle(w, r)
			return
		}

		lookups.Add(1)
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "app=deckhouse,leader=true", r.URL.Query().Get("labelSelector"))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"kind":"PodList","apiVersion":"v1","items":[{
		  "metadata":{"namespace":"d8-system","name":"leader"},
		  "spec":{"containers":[{"name":"deckhouse","env":[%s]}]}
		}]}`, env)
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
	cmd.SetArgs(append([]string{"module", "-k", config, "--context", "chosen"}, args...))
	err := cmd.ExecuteContext(t.Context())
	require.EqualValues(t, 1, discovery.Load())
	if handle != nil {
		require.EqualValues(t, 1, calls.Load())
	} else {
		require.Zero(t, calls.Load())
	}

	var wantLookups int32
	if !v2 || (args[0] != "list" && handle != nil) {
		wantLookups++
	}
	if v2 && err != nil && handle != nil {
		require.EqualValues(t, 1, fallbacks.Load())
		require.ErrorContains(t, err, "legacy API")
		wantLookups++
	} else {
		require.Zero(t, fallbacks.Load())
	}
	require.Equal(t, wantLookups, lookups.Load())

	return out.String(), err
}

func TestListModuleV2(t *testing.T) {
	const items = `
		{"metadata":{"name":"upmeter"},"spec":{"enabled":false},"status":{"enabled":true}},
		{"metadata":{"name":"pending"},"spec":{"enabled":true}},
		{"metadata":{"name":"disabled"},"spec":{"enabled":true},"status":{"enabled":false,"summary":{"state":"Ready"}}},
		{"metadata":{"name":"cert-manager"},"status":{"enabled":true,"summary":{"state":"Error"}}}`

	for _, tc := range []struct {
		name, env, items, want string
		args                   []string
	}{
		{"exclude global", moduleV2, `
			{"metadata":{"name":"global"},"status":{"enabled":true}},
			{"metadata":{"name":"global-metrics"},"status":{"enabled":true}}`,
			"enabledModules:\n  - global-metrics\n", nil},
		{"default yaml", moduleV2, items, "enabledModules:\n  - cert-manager\n  - upmeter\n", nil},
		{"protected json", moduleV2 + "," + protected, items, "{\"enabledModules\":[\"cert-manager\",\"upmeter\"]}\n", []string{"-o", "json"}},
		{"empty yaml", moduleV2, "", "enabledModules: []\n", []string{"-o", "yaml"}},
		{"none enabled", moduleV2, `{"metadata":{"name":"unknown"},"status":{}}`, "{\"enabledModules\":[]}\n", []string{"-o", "json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := runList(t, tc.env, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, modules, r.URL.Path)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"apiVersion":"deckhouse.io/v1beta1","kind":"ModuleList","items":[%s]}`, tc.items)
			}, tc.args...)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestListModuleV2Denied(t *testing.T) {
	out, err := runList(t, moduleV2, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, modules, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","message":"cannot list modules.deckhouse.io","code":403}`)
	})
	require.True(t, apierrors.IsForbidden(err))
	require.ErrorContains(t, err, "cannot list modules.deckhouse.io")
	require.Empty(t, out)
}

func TestListMalformedStatus(t *testing.T) {
	out, err := runList(t, moduleV2, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, modules, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"deckhouse.io/v1beta1","kind":"ModuleList","items":[
			{"metadata":{"name":"enabled"},"status":{"enabled":true}},
			{"metadata":{"name":"bad"},"status":{"enabled":"false"}}
		]}`)
	})
	require.ErrorContains(t, err, `status.enabled of module "bad"`)
	require.Empty(t, out)
}

func TestListClassic(t *testing.T) {
	for _, tc := range []struct{ format, env string }{
		{"yaml", ""},
		{"json", `{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"false"},` + protected},
	} {
		t.Run(tc.format, func(t *testing.T) {
			out, err := runList(t, tc.env, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, pods+"/leader/exec", r.URL.Path)
				assert.Equal(t, "deckhouse", r.URL.Query().Get("container"))
				assert.Contains(t, r.URL.Query()["command"], "http://localhost/module/list."+tc.format)
				http.Error(w, "denied", http.StatusForbidden)
			}, "-o", tc.format)
			require.ErrorContains(t, err, "pods/exec")
			require.Empty(t, out)
		})
	}
}

func TestModuleDataUsesLeaderSocket(t *testing.T) {
	const classic = `{"name":"DEBUG_UNIX_SOCKET","value":"/classic.socket"}`
	const private = "/tmp/deckhouse-debug.socket"
	for _, tc := range []struct {
		env, socket, path string
		args              []string
	}{
		{classic, "/classic.socket", "/module/cert-manager/values.yaml", []string{"values", "cert-manager"}},
		{classic + "," + protected, "/classic.socket", "/module/cert-manager/snapshots.json", []string{"snapshots", "cert-manager", "-o", "json"}},
		{moduleV2, private, "/api/v1/packages/global/dump?output=json", []string{"values", "global"}},
		{moduleV2, private, "/api/v1/packages/snapshots/global?output=yaml", []string{"snapshots", "global"}},
		{moduleV2, private, "/api/v1/packages/dump?name=cert-manager&output=json", []string{"values", "cert-manager"}},
		{moduleV2 + "," + protected + "," + classic, private, "/api/v1/packages/dump?name=cert-manager&output=json", []string{"values", "cert-manager", "-o", "json"}},
		{moduleV2, private, "/api/v1/packages/snapshots/cert-manager?output=json", []string{"snapshots", "cert-manager", "-o", "json"}},
		{moduleV2 + "," + protected + "," + classic, private, "/api/v1/packages/snapshots/cert-manager?output=yaml", []string{"snapshots", "cert-manager"}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			out, err := runModule(t, tc.env, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, pods+"/leader/exec", r.URL.Path)
				assert.Equal(t, "deckhouse", r.URL.Query().Get("container"))
				args := r.URL.Query()["command"]
				assert.Contains(t, args, tc.socket)
				assert.Contains(t, args, "http://localhost"+tc.path)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","message":"access denied","code":403}`)
			}, tc.args...)
			require.Empty(t, out)
			require.ErrorContains(t, err, "pods/exec")
			if tc.socket == private {
				require.True(t, apierrors.IsForbidden(err))
				require.ErrorContains(t, err, "create on pods/exec")
			}
		})
	}
}

func TestModuleDataArguments(t *testing.T) {
	for _, verb := range []string{"values", "snapshots"} {
		for _, tc := range []struct {
			args []string
			want string
		}{
			{nil, "accepts 1 arg"},
			{[]string{"a", "b"}, "accepts 1 arg"},
			{[]string{""}, "invalid module name"},
			{[]string{"../other"}, "invalid module name"},
			{[]string{"a", "-o", "text"}, "unsupported output format"},
		} {
			var out bytes.Buffer
			cmd := system.NewCommand()
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(append([]string{"module", verb, "-k", filepath.Join(t.TempDir(), "missing")}, tc.args...))
			cmd.SilenceUsage = true
			cmd.SilenceErrors = true
			err := cmd.ExecuteContext(t.Context())
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out.String())
		}
	}
}

func TestModuleDataPackageHints(t *testing.T) {
	for _, tc := range []struct{ verb, name, hint string }{
		{"values", "team-a.app", "dump --name team-a.app"},
		{"snapshots", "team-a.app", "snapshots team-a.app"},
	} {
		out, err := runModule(t, moduleV2, nil, tc.verb, tc.name)
		require.ErrorContains(t, err, "d8 system api packages "+tc.hint)
		require.Empty(t, out)
	}
}
