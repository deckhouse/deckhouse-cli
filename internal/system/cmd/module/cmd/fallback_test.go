package module

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommandFallback(t *testing.T) {
	const (
		discovery = "/apis/deckhouse.io/v1beta1"
		module    = discovery + "/modules/example"
		config    = "/apis/deckhouse.io/v1alpha1/moduleconfigs/example"
		release   = "/apis/deckhouse.io/v1alpha1/modulereleases/example-v1.1.0"
	)
	for _, tc := range []struct {
		name   string
		args   []string
		failAt string
		code   int
		legacy string
		patch  string
	}{
		{"discovery denied", []string{"enable", "example"}, "GET " + discovery, 403, config, `{"spec":{"enabled":true}}`},
		{"module missing", []string{"enable", "example"}, "GET " + module, 404, config, `{"spec":{"enabled":true}}`},
		{"maintenance denied", []string{"maintenance", "enable", "example"}, "PATCH " + module, 403, config, `{"spec":{"maintenance":"NoResourceReconciliation"}}`},
		{"approval conflict", []string{"approve", "example", "1.1.0"}, "PATCH " + module, 409, release, `{"metadata":{"annotations":{"modules.deckhouse.io/approved":"true"}}}`},
		{"apply now failed", []string{"apply-now", "example", "1.1.0"}, "GET " + module, 500, release, `{"metadata":{"annotations":{"modules.deckhouse.io/apply-now":"true"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests []string
			var patch []byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				request := r.Method + " " + r.URL.Path
				requests = append(requests, request)
				if request == tc.failAt {
					w.WriteHeader(tc.code)
					fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","message":"v2 failed","code":%d}`, tc.code)
					return
				}
				if r.Method == "PATCH" && r.URL.Path == tc.legacy {
					patch, _ = io.ReadAll(r.Body)
				}
				switch r.URL.Path {
				case discovery:
					fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"deckhouse.io/v1beta1","resources":[{"name":"modules","kind":"Module"}]}`)
				case module:
					fmt.Fprint(w, `{"kind":"Module","apiVersion":"deckhouse.io/v1beta1","metadata":{"name":"example","resourceVersion":"3"},"spec":{"packageVersion":"v1.0.0"},"status":{"currentVersion":{"version":"v1.0.0"},"update":{"plan":["v1.1.0"]}}}`)
				case config:
					fmt.Fprint(w, `{"kind":"ModuleConfig","apiVersion":"deckhouse.io/v1alpha1","metadata":{"name":"example"},"spec":{"enabled":false}}`)
				case release:
					fmt.Fprint(w, `{"kind":"ModuleRelease","apiVersion":"deckhouse.io/v1alpha1","metadata":{"name":"example-v1.1.0"},"spec":{"moduleName":"example","version":"v1.1.0"},"status":{"phase":"Pending"}}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			path := filepath.Join(t.TempDir(), "kubeconfig")
			require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
current-context: test
`, server.URL)), 0600))
			cmd := NewCommand()
			cmd.PersistentFlags().String("kubeconfig", path, "")
			cmd.PersistentFlags().String("context", "", "")
			var stderr bytes.Buffer
			cmd.SetErr(&stderr)
			cmd.SetArgs(tc.args)
			require.NoError(t, cmd.ExecuteContext(t.Context()))
			server.Close()
			require.Contains(t, stderr.String(), "trying legacy resources")
			require.Contains(t, requests, tc.failAt)
			require.Equal(t, []string{"GET " + tc.legacy, "PATCH " + tc.legacy}, requests[len(requests)-2:])
			require.JSONEq(t, tc.patch, string(patch))
		})
	}
}
