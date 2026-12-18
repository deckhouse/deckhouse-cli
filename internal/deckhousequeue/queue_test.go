package deckhousequeue

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/utils/exec"
)

func TestQueuePaths(t *testing.T) {
	require.Equal(t, "/queue/list.text", ListPath("text", false))
	require.Equal(t, "/queue/list.yaml?showEmpty=true", ListPath("yaml", true))
	require.Equal(t, "/queue/list.json", ListPath("json", false))
	require.Equal(t, "/queue/main.json", MainPath("json"))
}

func TestFetchViaExec(t *testing.T) {
	transportErr := errors.New("exec stream failed")
	httpErr := exec.CodeExitError{Err: errors.New("curl exited with code 22"), Code: 22}

	tests := []struct {
		name        string
		stdout      string
		stderr      string
		execErr     error
		cancel      bool
		wantErr     error
		wantMessage string
		protected   bool
	}{
		{name: "default socket", stdout: "queue output\n"},
		{name: "configured socket with protected API", stdout: "queue output\n", protected: true},
		{name: "success with warning", stdout: "queue output\n", stderr: "warning\n"},
		{name: "exec error", execErr: transportErr, wantErr: transportErr, wantMessage: "pods/exec"},
		{
			name:        "HTTP error",
			stdout:      "unexpected response body",
			stderr:      "curl: (22) The requested URL returned error: 503\n",
			execErr:     httpErr,
			wantErr:     httpErr,
			wantMessage: "remote curl: curl exited with code 22 (curl: (22) The requested URL returned error: 503)",
		},
		{name: "canceled during exec", cancel: true, wantErr: context.Canceled, wantMessage: "pods/exec"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leader := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: "deckhouse-1", Namespace: "d8-system", Labels: map[string]string{"app": "deckhouse", "leader": "true"},
			}}
			wantSocket := "/var/run/shell-operator/debug.socket"

			if tt.protected {
				wantSocket = "/tmp/controller-debug.socket"
				leader.Spec.Containers = []corev1.Container{{
					Name: "deckhouse",
					Env: []corev1.EnvVar{
						{Name: "DEBUG_UNIX_SOCKET", Value: "/tmp/controller-debug.socket"},
						{Name: "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API", Value: "true"},
					},
				}}
			}

			client := fake.NewSimpleClientset(
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: "another-controller", Namespace: "d8-system", Labels: map[string]string{"app": "another-controller", "leader": "true"},
				}},
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: "deckhouse-0", Namespace: "d8-system", Labels: map[string]string{"app": "deckhouse"},
				}},
				leader,
			)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			called := false
			output, err := fetchViaExec(ctx, client, ListPath("text", true), func(execCtx context.Context, podName string, command []string) ([]byte, string, error) {
				called = true
				require.Equal(t, "deckhouse-1", podName)
				require.Equal(t, []string{
					"curl", "--fail", "--silent", "--show-error", "--unix-socket", wantSocket, "http://localhost/queue/list.text?showEmpty=true",
				}, command)
				require.Same(t, ctx, execCtx)
				if tt.cancel {
					cancel()
					return nil, "", execCtx.Err()
				}

				return []byte(tt.stdout), tt.stderr, tt.execErr
			})

			require.True(t, called)
			require.Len(t, client.Actions(), 1)
			if tt.wantErr == nil {
				require.NoError(t, err)
				require.Equal(t, tt.stdout, output)
				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			require.Empty(t, output)
			if tt.wantMessage != "" {
				require.ErrorContains(t, err, tt.wantMessage)
			}
		})
	}
}

func TestFetchViaExecWithoutLeader(t *testing.T) {
	output, err := fetchViaExec(t.Context(), fake.NewSimpleClientset(), ListPath("text", false),
		func(context.Context, string, []string) ([]byte, string, error) {
			t.Fatal("exec called without a leader")
			return nil, "", nil
		})
	require.Empty(t, output)
	require.ErrorContains(t, err, "no pods deckhouse available")
	require.ErrorContains(t, err, "find Deckhouse leader")
}

func TestFetchViaExecCancelsLeaderLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client, err := kubernetes.NewForConfig(&rest.Config{
		Host: "https://cluster.example",
		Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			require.Equal(t, "/api/v1/namespaces/d8-system/pods", request.URL.Path)
			require.Equal(t, "app=deckhouse,leader=true", request.URL.Query().Get("labelSelector"))
			cancel()
			require.ErrorIs(t, request.Context().Err(), context.Canceled)
			return nil, request.Context().Err()
		}),
	})
	require.NoError(t, err)

	output, err := FetchViaExec(ctx, &rest.Config{}, client, ListPath("text", false))
	require.Empty(t, output)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "find Deckhouse leader")
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
