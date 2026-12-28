/*
Copyright 2025 Flant JSC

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

package validation

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/stretchr/testify/require"
)

func TestRegistryAccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  bool
	}{{"HTTP", false}, {"TLS with verification disabled", true}} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(registry.New())
			if tc.tls {
				server.StartTLS()
			} else {
				server.Start()
			}
			defer server.Close()

			_, host, _ := strings.Cut(server.URL, "://")
			repo := client.Connect(host+"/test", client.Config{Insecure: !tc.tls, SkipTLSVerify: tc.tls, Timeout: -1})
			ctx := t.Context()
			require.NoError(t, CheckWrite(ctx, repo))
			require.NoError(t, repo.CheckImageExists(ctx, "d8WriteCheck"))
			tags, err := repo.ListTags(ctx)
			require.NoError(t, err)
			require.Equal(t, []string{"d8WriteCheck"}, tags)
		})
	}
}

func TestCancelledWriteProbe(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CheckWrite(ctx, nil), context.Canceled)
}
