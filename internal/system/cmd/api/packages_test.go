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
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
)

func TestPackagesUseOnlyPodExec(t *testing.T) {
	const pods = "/api/v1/namespaces/d8-system/pods"
	const pod = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"deckhouse-0","namespace":"d8-system"},"spec":{"containers":[{"name":"deckhouse","env":[{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"true"},{"name":"DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API","value":"true"}]}]}}`

	var log requestLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.add(r.Method + " " + r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case pods:
			fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","items":[%s]}`, pod)
		case pods + "/deckhouse-0":
			fmt.Fprint(w, pod)
		case pods + "/deckhouse-0/exec":
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","message":"access denied","code":403}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	for _, tc := range []struct {
		args  []string
		route string
	}{
		{[]string{"dump"}, "dump?output=yaml"},
		{[]string{"dump", "-o", "text"}, "dump?output=json"},
		{[]string{"dump", "--name", "team-a.app", "-o", "text"}, "dump?name=team-a.app&output=json"},
		{[]string{"dump", "--name", "monitoring-kubernetes", "-o", "json"}, "dump?name=monitoring-kubernetes&output=json"},
		{[]string{"global", "dump"}, "global/dump?output=yaml"},
		{[]string{"snapshots", "monitoring-kubernetes", "-o", "json"}, "snapshots/monitoring-kubernetes?output=json"},
		{[]string{"render", "team-a.app", "--pod", "deckhouse-0"}, "render/team-a.app"},
	} {
		t.Run(tc.route, func(t *testing.T) {
			out, err := runAPI(t, server, append([]string{"packages"}, tc.args...)...)
			require.Empty(t, out)
			require.ErrorContains(t, err, "create on pods/exec in namespace d8-system")
			require.True(t, apierrors.IsForbidden(err))

			requests := log.take()
			require.Len(t, requests, 2, "no CA lookup or fallback to the public API")
			podRequest := "GET " + pods + "?labelSelector=app%3Ddeckhouse%2Cleader%3Dtrue"
			if tc.args[0] == "render" {
				podRequest = "GET " + pods + "/deckhouse-0"
			}
			require.Equal(t, podRequest, requests[0])
			require.True(t, len(requests[1]) > 5)
			require.Equal(t, "POST ", requests[1][:5])
			request, parseErr := url.ParseRequestURI(requests[1][5:])
			require.NoError(t, parseErr)
			require.Equal(t, pods+"/deckhouse-0/exec", request.Path)
			require.Equal(t, "deckhouse", request.Query().Get("container"))
			command := request.Query()["command"]
			require.NotEmpty(t, command)
			require.Equal(t, "curl", command[0])
			require.Contains(t, command, "/tmp/deckhouse-debug.socket")
			require.Equal(t, "http://localhost/api/v1/packages/"+tc.route, command[len(command)-1])
		})
	}
}

func TestPackagesRequireModuleV2AndExplicitSubcommand(t *testing.T) {
	var log requestLog
	server := fakeAPIServer(t, &log)
	out, err := runAPI(t, server, "packages", "dump", "-o", "text")
	require.ErrorIs(t, err, apiclient.ErrClassic)
	require.Empty(t, out)
	require.Len(t, log.take(), 1)

	out, err = runAPI(t, server, "get", "/api/v1/packages/dump")
	require.ErrorIs(t, err, apiclient.ErrNotFound)
	require.Empty(t, out)
	requests := log.take()
	require.Len(t, requests, 2)
	require.Contains(t, requests[1], "/proxy/api/v1/packages/dump")

	_, err = runAPI(t, server, "packages", "dump", "-o", "unknown")
	require.ErrorContains(t, err, "unknown output")
	require.Empty(t, log.take())
}
