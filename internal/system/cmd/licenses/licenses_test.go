package licenses

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/system/flags"
)

func jwt(typ, claims string) string {
	encode := base64.RawURLEncoding.EncodeToString
	return encode([]byte(`{"typ":"`+typ+`"}`)) + "." + encode([]byte(claims)) + ".c2ln"
}

func run(t *testing.T, server string, args ...string) (string, error) {
	t.Helper()
	config := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(config, []byte(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: `+server+`
contexts:
- name: target
  context:
    cluster: test
`), 0600))
	cmd := NewCommand()
	flags.AddPersistentFlags(cmd)
	cmd.SetArgs(append([]string{"--kubeconfig", config, "--context", "target"}, args...))
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	err := cmd.Execute()
	return out.String(), err
}

func TestEffectiveLicense(t *testing.T) {
	token := jwt(requestType, `{"cluster_id":"12345678-9999","jti":"abcdef12"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/apis/deckhouse.io/v1alpha1/effectivelicenses/deckhouse-platform" {
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"apiVersion":"deckhouse.io/v1alpha1","kind":"EffectiveLicense","status":{
 "registrationRequest":%q,"compliance":{"state":"Violation","reason":"OverLimit"},
 "key":{"validUntil":"2027-01-01T00:00:00Z"},"limits":{"values":{"cores":12}},
 "consumption":{"servers":3,"vCPU":48,"cores":24},
 "allocation":{"cores":{"used":11},"unlicensed":{"nodes":1}},
 "nodes":[{"name":"master","billing":"Free","vCPU":4,"reservation":"control-plane"},
 {"name":"worker","billing":"CoresVCPU","vCPU":16,"reservation":"ignored"}]}}`, token)
	}))
	defer server.Close()

	out, err := run(t, server.URL)
	require.NoError(t, err)
	require.NotContains(t, out, token)
	flat := strings.Join(strings.Fields(out), " ")
	for _, text := range []string{"Violation", "OverLimit", "2027-01-01", "Unlicensed nodes 1", "cores 12 11 24"} {
		require.Contains(t, flat, text)
	}
	out, err = run(t, server.URL, "nodes")
	require.NoError(t, err)
	require.Contains(t, strings.Join(strings.Fields(out), " "), "master Free 4 control-plane worker CoresVCPU 16 -")
	out, err = run(t, server.URL, "request")
	require.NoError(t, err)
	require.Equal(t, token+"\n", out)
	file := filepath.Join(t.TempDir(), "data.jwt")
	_, err = run(t, server.URL, "request", "-o", file)
	require.NoError(t, err)
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, token, string(data))
	dir := t.TempDir()
	require.NoError(t, exportRequest(&bytes.Buffer{}, token, dir, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)))
	require.FileExists(t, filepath.Join(dir, "deckhouse-cluster-12345678-20260102.jwt"))
}

func TestClusterLicense(t *testing.T) {
	token := jwt(keyType, `{"jti":"abcdef12-3456"}`)
	const path = "/apis/deckhouse.io/v1alpha1/clusterlicenses"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "POST " + path:
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				t.Error(err)
			}
			if fmt.Sprint(obj["spec"]) != "map[licenseKey:"+token+"]" || fmt.Sprint(obj["metadata"]) != "map[name:key-abcdef12]" || obj["kind"] != "ClusterLicense" {
				t.Error("wrong ClusterLicense")
			}
			fmt.Fprint(w, `{"kind":"ClusterLicense","apiVersion":"deckhouse.io/v1alpha1"}`)
		case "GET " + path:
			fmt.Fprint(w, `{"kind":"ClusterLicenseList","apiVersion":"deckhouse.io/v1alpha1","items":[
 {"metadata":{"name":"key-abcdef12"},"spec":{"licenseKey":"private"},"status":{"accepted":true,"records":[
 {"id":"a","type":"DKP","accepted":true},{"id":"b","accepted":false,"reason":"Expired"}]}},
 {"metadata":{"name":"other"},"status":{"accepted":false,"conditions":[{"type":"Valid","status":"False","reason":"BadSignature"}]}},
 {"metadata":{"name":"new"}}]}`)
		case "DELETE " + path + "/key-abcdef12":
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "key.jwt")
	require.NoError(t, os.WriteFile(file, []byte(token+"\n"), 0600))
	for _, args := range [][]string{{"add", "-f", file}, {"add", token}, {"remove", "key-abcdef12"}} {
		out, err := run(t, server.URL, args...)
		require.NoError(t, err)
		require.Contains(t, out, "key-abcdef12")
		require.NotContains(t, out, token)
	}
	out, err := run(t, server.URL, "--keys")
	require.NoError(t, err)
	require.NotContains(t, out, "private")
	flat := strings.Join(strings.Fields(out), " ")
	for _, text := range []string{"key-abcdef12 Accepted a DKP Accepted", "b - Rejected Expired", "other Rejected", "BadSignature", "new Pending"} {
		require.Contains(t, flat, text)
	}
}

func TestInvalidInput(t *testing.T) {
	request := jwt(requestType, `{"jti":"12345678"}`)
	_, err := run(t, "", "add", request)
	require.ErrorContains(t, err, "это файл данных кластера, а не ключ")
	for _, args := range [][]string{{"add"}, {"add", "-f", "file", "token"}, {"add", "invalid"}, {"add", jwt("JWT", `{}`)}, {"add", jwt(keyType, `{"jti":"short"}`)}, {"remove", "../bad"}} {
		_, err = run(t, "", args...)
		require.Error(t, err)
	}
}

func TestCreateFailureRedactsKey(t *testing.T) {
	token := jwt(keyType, `{"jti":"abcdef12-3456"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":422,"message":%q}`, token)
	}))
	defer server.Close()
	out, err := run(t, server.URL, "add", token)
	require.ErrorContains(t, err, "HTTP 422")
	require.NotContains(t, out+err.Error(), token)
}
