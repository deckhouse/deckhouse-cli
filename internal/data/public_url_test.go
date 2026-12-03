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

package dataio

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

func TestPublicEndpointResolve(t *testing.T) {
	const publicURL = "https://api.example.com/ns/snap/vs-1/"

	tests := []struct {
		name      string
		endpoint  PublicEndpoint
		publicURL string
		want      string
	}{
		{
			name:      "kubeconfig port on the same host",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443"},
			publicURL: publicURL,
			want:      "https://api.example.com:6443/ns/snap/vs-1/",
		},
		{
			name:      "host compared case-insensitively",
			endpoint:  PublicEndpoint{KubeServer: "https://API.Example.com:6443"},
			publicURL: publicURL,
			want:      "https://api.example.com:6443/ns/snap/vs-1/",
		},
		{
			name:      "kubeconfig server without scheme",
			endpoint:  PublicEndpoint{KubeServer: "api.example.com:6443"},
			publicURL: publicURL,
			want:      "https://api.example.com:6443/ns/snap/vs-1/",
		},
		{
			name:      "kubeconfig on another host",
			endpoint:  PublicEndpoint{KubeServer: "https://10.0.0.1:6443"},
			publicURL: publicURL,
			want:      publicURL,
		},
		{
			name:      "kubeconfig without port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com"},
			publicURL: publicURL,
			want:      publicURL,
		},
		{
			name:      "kubeconfig on the default port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:443"},
			publicURL: publicURL,
			want:      publicURL,
		},
		{
			name:      "public URL keeps its own port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443"},
			publicURL: "https://api.example.com:8443/ns/snap/vs-1/",
			want:      "https://api.example.com:8443/ns/snap/vs-1/",
		},
		{
			name:      "explicit port wins over kubeconfig",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443", Port: 7443},
			publicURL: publicURL,
			want:      "https://api.example.com:7443/ns/snap/vs-1/",
		},
		{
			name:      "explicit port replaces the public URL port",
			endpoint:  PublicEndpoint{Port: 7443},
			publicURL: "https://api.example.com:8443/ns/snap/vs-1/",
			want:      "https://api.example.com:7443/ns/snap/vs-1/",
		},
		{
			name:      "explicit port on another host",
			endpoint:  PublicEndpoint{KubeServer: "https://10.0.0.1:6443", Port: 7443},
			publicURL: publicURL,
			want:      "https://api.example.com:7443/ns/snap/vs-1/",
		},
		{
			name:      "IPv6 host",
			endpoint:  PublicEndpoint{KubeServer: "https://[fd00::1]:6443"},
			publicURL: "https://[fd00::1]/ns/snap/vs-1/",
			want:      "https://[fd00::1]:6443/ns/snap/vs-1/",
		},
		{
			name:      "explicit default port keeps a URL without a port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443", Port: 443},
			publicURL: publicURL,
			want:      publicURL,
		},
		{
			name:      "kubeconfig server with a path",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443/k8s/clusters/c-1"},
			publicURL: publicURL,
			want:      "https://api.example.com:6443/ns/snap/vs-1/",
		},
		{
			name:      "http URL takes the kubeconfig port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443"},
			publicURL: "http://api.example.com/ns/snap/vs-1/",
			want:      "http://api.example.com:6443/ns/snap/vs-1/",
		},
		{
			name:      "http URL keeps its default port",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:80"},
			publicURL: "http://api.example.com/ns/snap/vs-1/",
			want:      "http://api.example.com/ns/snap/vs-1/",
		},
		{
			name:      "zero value keeps the URL",
			publicURL: publicURL,
			want:      publicURL,
		},
		{
			name:      "empty URL",
			endpoint:  PublicEndpoint{KubeServer: "https://api.example.com:6443"},
			publicURL: "",
			want:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.endpoint.Resolve(tt.publicURL)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPublicEndpointResolveRejectsBadURL(t *testing.T) {
	endpoint := PublicEndpoint{KubeServer: "https://api.example.com:6443"}

	_, err := endpoint.Resolve("https://api.example.com:bad/")
	require.Error(t, err)

	_, err = endpoint.Resolve("/ns/snap/vs-1/")
	require.Error(t, err)
}

func TestReadPublishPort(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    int
		wantErr bool
	}{
		{name: "default", want: 0},
		{name: "set", args: []string{"--publish-port=6443"}, want: 6443},
		{name: "negative", args: []string{"--publish-port=-1"}, wantErr: true},
		{name: "too large", args: []string{"--publish-port=65536"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			AddPublishPortFlag(flags)
			require.NoError(t, flags.Parse(tt.args))

			got, err := ReadPublishPort(flags)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestReadPublishPortUndefinedFlag(t *testing.T) {
	got, err := ReadPublishPort(pflag.NewFlagSet("test", pflag.ContinueOnError))
	require.NoError(t, err)
	assert.Zero(t, got)
}

func TestResolvePublicURLLogsRewrite(t *testing.T) {
	var out bytes.Buffer

	log := slog.New(slog.NewTextHandler(&out, nil))
	config := &rest.Config{Host: "https://api.example.com:6443"}

	got, err := ResolvePublicURL(log, config, 0, "https://api.example.com/ns/snap/vs-1/")
	require.NoError(t, err)
	assert.Equal(t, "https://api.example.com:6443/ns/snap/vs-1/", got)
	assert.Contains(t, out.String(), "url=https://api.example.com:6443/ns/snap/vs-1/")
	assert.Contains(t, out.String(), "--publish-port 443")

	out.Reset()

	got, err = ResolvePublicURL(log, nil, 0, "https://api.example.com/ns/snap/vs-1/")
	require.NoError(t, err)
	assert.Equal(t, "https://api.example.com/ns/snap/vs-1/", got)
	assert.Empty(t, out.String())
}

func TestWarnUnusedPublishPort(t *testing.T) {
	tests := []struct {
		name    string
		port    int
		publish bool
		warn    bool
	}{
		{name: "port without publish", port: 6443, warn: true},
		{name: "port with publish", port: 6443, publish: true},
		{name: "no port", publish: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer

			WarnUnusedPublishPort(slog.New(slog.NewTextHandler(&out, nil)), tt.port, tt.publish)

			if tt.warn {
				assert.Contains(t, out.String(), "--publish-port")
			} else {
				assert.Empty(t, out.String())
			}
		})
	}
}
