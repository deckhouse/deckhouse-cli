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
)

func TestModuleValues(t *testing.T) {
	const path = "/api/v1/packages/dump"
	const values = `{"internal":{"email":"acme@example.org","number":9007199254740993},"enabled":false,"quoted":"true"}`
	// A stopped module may still have an activated revision with computed values.
	const dump = `{"report":{"current":{"acceptedValues":{"token":"old"}}},"info":{"running":false,"repository":{"password":"private"},"values":` + values + `},"lanes":[{}]}`
	for _, tc := range []struct {
		format, body, want string
	}{
		{OutputJSON, dump, values},
		{OutputYAML, dump, "enabled: false\ninternal:\n  email: acme@example.org\n  number: 9007199254740993\nquoted: \"true\"\n"},
		{OutputJSON, `{"report":{},"info":{"running":true}}`, "{}"},
		{OutputYAML, `{"report":{},"info":{"values":{}}}`, "{}\n"},
	} {
		client, requests := newFakeClient(map[string]*Response{path: ok([]byte(tc.body))})
		got, err := client.ModuleValues(t.Context(), "cert-manager", tc.format)
		require.NoError(t, err)
		require.Equal(t, tc.want, string(got))
		require.Equal(t, []request{{path, url.Values{"name": {"cert-manager"}, "output": {"json"}}}}, *requests)
	}
}

func TestModuleValuesUnavailable(t *testing.T) {
	const path = "/api/v1/packages/dump"
	for _, tc := range []struct{ body, want string }{
		{`null`, "unknown package"},
		{`{"report":{},"info":null}`, "no active revision"},
		{`{"report":{},"info":{"values":"private"}}`, "info.values"},
		{`{"info":{"values":{"token":"private"}}`, "decode"},
	} {
		client, _ := newFakeClient(map[string]*Response{path: ok([]byte(tc.body))})
		data, err := client.ModuleValues(t.Context(), "cert-manager", OutputJSON)
		require.Nil(t, data)
		require.ErrorContains(t, err, tc.want)
		require.NotContains(t, err.Error(), "private")
	}
	client, requests := newFakeClient(nil)
	_, err := client.ModuleValues(t.Context(), "", OutputJSON)
	require.Error(t, err)
	require.Empty(t, *requests, "never request every package")
}

func TestSnapshotsRaw(t *testing.T) {
	const path = "/api/v1/packages/snapshots/cert-manager"
	for _, tc := range []struct{ format, body string }{
		{OutputYAML, "hooks/a.go:\n  pods:\n    snapshot:\n    - filterResult: {}\n    future: []\n"},
		{OutputJSON, "{\"hooks/a.go\":{\"pods\":{\"snapshot\":[{\"filterResult\":null}],\"future\":[]}}}\n"},
		{OutputJSON, "{}\n"},
	} {
		client, requests := newFakeClient(map[string]*Response{path: ok([]byte(tc.body))})
		got, err := client.SnapshotsRaw(t.Context(), "cert-manager", tc.format)
		require.NoError(t, err)
		require.Equal(t, tc.body, string(got))
		require.Equal(t, []request{{path, url.Values{"output": {tc.format}}}}, *requests)
	}
	client, _ := newFakeClient(map[string]*Response{path: {StatusCode: http.StatusNotFound}})
	got, err := client.SnapshotsRaw(t.Context(), "cert-manager", OutputJSON)
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, got)
}

func TestGlobalModuleValues(t *testing.T) {
	const path = "/api/v1/packages/global/dump"
	const values = `{"cluster":{"id":9007199254740993}}`
	client, requests := newFakeClient(map[string]*Response{path: ok([]byte(`{"info":{"values":` + values + `}}`))})
	got, err := client.ModuleValues(t.Context(), "global", OutputJSON)
	require.NoError(t, err)
	require.Equal(t, values, string(got))
	require.Equal(t, []request{{path, url.Values{"output": {"json"}}}}, *requests)

	client, _ = newFakeClient(map[string]*Response{path: ok([]byte("null"))})
	_, err = client.ModuleValues(t.Context(), "global", OutputJSON)
	require.ErrorIs(t, err, ErrGlobalNotLoaded)
}
