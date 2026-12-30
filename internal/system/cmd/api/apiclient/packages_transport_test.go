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
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/exec"
)

func TestPackagesClientIndependentOfPublicAPI(t *testing.T) {
	for _, protected := range []string{"true", "false"} {
		t.Run(protected, func(t *testing.T) {
			pod := protectedControllerPod("", 0)
			pod.Spec.Containers[0].Env = []corev1.EnvVar{
				{Name: protectedControllerAPIEnv, Value: protected},
				{Name: moduleV2Env, Value: "true"},
				{Name: "DEBUG_UNIX_SOCKET", Value: "/classic.socket"},
			}
			kubeCl := fake.NewSimpleClientset()
			c, err := NewPackagesForPod(&rest.Config{}, kubeCl, pod)
			require.NoError(t, err)
			require.IsType(t, packagesTransport{}, c.transport)
			require.Empty(t, kubeCl.Actions(), "no discovery of the public serving CA")

			pod.Spec.Containers[0].Env[1].Value = "false"
			_, err = NewPackagesForPod(&rest.Config{}, kubeCl, pod)
			require.ErrorIs(t, err, ErrClassic)
			pod.Spec.Containers[0].Env[1].ValueFrom = &corev1.EnvVarSource{}
			_, err = NewPackagesForPod(&rest.Config{}, kubeCl, pod)
			require.ErrorContains(t, err, moduleV2Env)
		})
	}
}

func TestPackagesTransport(t *testing.T) {
	const body = "first line\n200\n{\"key\":\"example\"}\n\n"
	const path = "/api/v1/packages/dump"
	query := url.Values{"output": {"yaml"}, "name": {"team-a.test&output=json #"}}
	tr := packagesTransport{run: func(ctx context.Context, args []string) ([]byte, error) {
		require.Equal(t, []string{
			"curl", "--disable", "--silent", "--noproxy", "*", "--globoff", "--max-time", "60",
			"--unix-socket", "/tmp/deckhouse-debug.socket", "--write-out", "\n%{http_code}",
			"http://localhost/api/v1/packages/dump?name=team-a.test%26output%3Djson+%23&output=yaml",
		}, args)
		return []byte(body + "\n200"), nil
	}}
	got, err := New(tr).Get(t.Context(), path, query)
	require.NoError(t, err)
	require.Equal(t, body, string(got))
}

func TestPackagesTransportRejectsOtherRoutes(t *testing.T) {
	for _, p := range []string{"dump", "global/dump", "render/team.app", "snapshots/global"} {
		require.True(t, packageRoute(packagesPrefix+p), p)
	}
	tr := packagesTransport{run: func(context.Context, []string) ([]byte, error) {
		t.Fatal("unexpected pods/exec")
		return nil, nil
	}}
	for _, path := range []string{"/metrics", APIPrefix + "/queues/dump", packagesPrefix + "bogus", packagesPrefix + "render/..", packagesPrefix + "render/a%2Fb", packagesPrefix + "snapshots/", packagesPrefix + "snapshots/a/b", packagesPrefix + "dump?output=json"} {
		resp, err := tr.Get(t.Context(), path, nil)
		require.ErrorContains(t, err, "unsupported private")
		require.Nil(t, resp)
	}
}

func TestPackagesTransportDiscardsErrorBodies(t *testing.T) {
	denied := apierrors.NewForbidden(schema.GroupResource{Resource: "pods/exec"}, "controller", errors.New("forbidden"))
	for _, tc := range []struct {
		name, status string
		err          error
		want         string
		cause        error
	}{
		{"denied", "", denied, "create on pods/exec in namespace d8-system", denied},
		{"cancelled", "", context.Canceled, "pods/exec", context.Canceled},
		{"curl failed", "", exec.CodeExitError{Err: errors.New("failure"), Code: 7}, "exit code 7", nil},
		{"truncated", "", nil, "missing HTTP status", nil},
		{"malformed", "\nabc", nil, "invalid HTTP status", nil},
		{"no response", "\n000", nil, "invalid HTTP status", nil},
		{"redirect", "\n302", nil, "HTTP 302", nil},
		{"not found", "\n404", nil, "HTTP 404", ErrNotFound},
		{"server error", "\n500", nil, "HTTP 500", ErrServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(packagesTransport{run: func(context.Context, []string) ([]byte, error) {
				return []byte("sensitive values" + tc.status), tc.err
			}})
			out, err := c.Get(t.Context(), packagesPrefix+"dump", nil)
			require.Nil(t, out)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "sensitive")
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			var statusErr *StatusError
			if errors.As(err, &statusErr) {
				require.NotContains(t, statusErr.Body, "sensitive")
			}
		})
	}
}

func TestPackageResponseWithoutNewline(t *testing.T) {
	c := New(packagesTransport{run: func(context.Context, []string) ([]byte, error) { return []byte("text\n204"), nil }})
	resp, err := c.transport.Get(t.Context(), packagesPrefix+"render/example", nil)
	require.NoError(t, err)
	require.Equal(t, &Response{Body: []byte("text"), StatusCode: http.StatusNoContent}, resp)
}
