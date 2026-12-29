package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	system "github.com/deckhouse/deckhouse-cli/internal/system/cmd"
)

func TestLicenseBanner(t *testing.T) {
	for _, tc := range []struct {
		state  string
		status int
		warn   bool
	}{
		{"Violation", 200, true}, {"Warning", 200, false}, {"Grace", 200, false}, {"Valid", 200, false}, {"Forbidden", 403, false}, {"Absent", 404, false},
	} {
		t.Run(tc.state, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/apis/deckhouse.io/v1alpha1/effectivelicenses/deckhouse-platform" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"apiVersion":"deckhouse.io/v1alpha1","kind":"EffectiveLicense","status":{"compliance":{"state":%q}}}`, tc.state)
			}))
			defer server.Close()
			root := &cobra.Command{Use: "d8"}
			child := &cobra.Command{Use: "k", PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
				cmd.PrintErrln("pre")
				return nil
			}}
			child.AddCommand(&cobra.Command{Use: "get", Run: func(cmd *cobra.Command, _ []string) { cmd.PrintErrln("run") }})
			root.AddCommand(child)
			installLicenseBanner(root, child, func() (*rest.Config, error) { return &rest.Config{Host: server.URL}, nil })
			root.SetArgs([]string{"k", "get"})
			var out, stderr bytes.Buffer
			root.SetErr(&stderr)
			root.SetOut(&out)
			require.NoError(t, root.Execute())
			require.EqualValues(t, 1, calls.Load())
			require.Empty(t, out.String())
			want := "pre\nrun\n"
			if tc.warn {
				want = "WARNING: DKP license violation. Run 'd8 system licenses' for details.\n" + want
			}
			require.Equal(t, want, stderr.String())
		})
	}
}

func TestRequestReusesBannerLookup(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"deckhouse.io/v1alpha1","kind":"EffectiveLicense","status":{"registrationRequest":"data.jwt.here","compliance":{"state":"Violation"}}}`)
	}))
	defer server.Close()
	config := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(config, []byte(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: `+server.URL+`
contexts:
- name: target
  context:
    cluster: test
`), 0600))
	root := &cobra.Command{Use: "d8"}
	root.AddCommand(system.NewCommand())
	installLicenseBanner(root, nil, nil)
	root.SetArgs([]string{"s", "license", "request", "--kubeconfig", config, "--context", "target"})
	var out, stderr bytes.Buffer
	root.SetErr(&stderr)
	root.SetOut(&out)
	require.NoError(t, root.Execute())
	require.EqualValues(t, 1, calls.Load())
	require.Equal(t, "data.jwt.here\n", out.String())
	require.Contains(t, stderr.String(), "license violation")
}
