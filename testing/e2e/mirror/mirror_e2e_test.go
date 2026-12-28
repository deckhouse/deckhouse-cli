/*
Copyright 2024 Flant JSC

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

package mirror

import (
	"context"

	"os"
	"path/filepath"
	"testing"

	"github.com/deckhouse/deckhouse/pkg/registry/fake"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/push"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/testkit"
	stub "github.com/deckhouse/deckhouse-cli/pkg/fake"
	"github.com/deckhouse/deckhouse-cli/pkg/registry/client"
)

func TestMirrorE2E(t *testing.T) {
	ctx := t.Context()
	source := fake.NewRegistry("source.invalid/project")
	target := fake.NewRegistry("target.invalid")
	img := fake.NewImageBuilder().WithFile("metadata.json", "{}").MustBuild()
	source.MustAddImage("security/trivy-db", "2", img)
	expected, err := img.Digest()
	require.NoError(t, err)
	src := client.Fixed(fake.NewClient(source))
	dst := fake.NewClient(target)
	bundle := filepath.Join(t.TempDir(), "bundle")
	args := []string{bundle, "--source", "source.invalid/project", "--no-platform", "--no-installer", "--no-modules", "--no-packages", "--gost-digest=false"}
	preview := pull.NewCommandWithRegistry(src)
	download := pull.NewCommandWithRegistry(src)
	preview.SetArgs(append(args, "--dry-run"))
	download.SetArgs(args)
	require.NoError(t, preview.ExecuteContext(ctx))
	require.NoFileExists(t, filepath.Join(bundle, "security.tar"))
	require.NoError(t, download.ExecuteContext(ctx))
	mediaType, err := img.MediaType()
	require.NoError(t, err)
	require.Equal(t, []testkit.Descriptor{{
		Index: "security/trivy-db/index.json", Tag: "2", Digest: expected, MediaType: mediaType,
	}}, testkit.Descriptors(t, filepath.Join(bundle, "security.tar")))
	upload := push.NewCommandWithRegistry(client.Fixed(dst))
	upload.SetArgs([]string{bundle, "target.invalid/team/ee"})
	require.NoError(t, upload.ExecuteContext(ctx))
	edition := dst.WithSegment("team", "ee")
	require.NoError(t, edition.CheckImageExists(ctx, "d8WriteCheck"))
	got, err := edition.WithSegment("security", "trivy-db").GetDigest(ctx, "2")
	require.NoError(t, err)
	require.Equal(t, expected, *got)
}

// A cancelled preflight must not publish the archive or leave a stale work directory.
func TestCancelledPush(t *testing.T) {
	dst := fake.NewClient(fake.NewRegistry("target.invalid"))
	bundle := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "security.tar"), []byte("not an archive"), 0o600))
	tmp := t.TempDir()
	cmd := push.NewCommandWithRegistry(client.Fixed(dst))
	cmd.SetArgs([]string{bundle, "target.invalid/team/ee", "--tmp-dir", tmp})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, cmd.ExecuteContext(ctx))
	entries, err := os.ReadDir(tmp)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Error(t, dst.WithSegment("team", "ee").CheckImageExists(t.Context(), "d8WriteCheck"))
}

func TestModulePullSelectsPluginAndPushRoutesBoth(t *testing.T) {
	ctx := t.Context()
	src := stub.NewRegistryClientStub()
	dst := fake.NewClient(fake.NewRegistry("target.invalid"))
	bundle := t.TempDir()
	download := pull.NewCommandWithRegistry(client.Fixed(src))
	download.SetArgs([]string{bundle, "--source", "source.invalid/project", "--no-platform", "--no-installer", "--no-security-db", "--no-packages", "--skip-vex-images", "--gost-digest=false"})
	require.NoError(t, download.ExecuteContext(ctx))
	upload := push.NewCommandWithRegistry(client.Fixed(dst))
	upload.SetArgs([]string{bundle, "target.invalid/team/ee", "--modules-path-suffix", "ext/modules"})
	require.NoError(t, upload.ExecuteContext(ctx))

	for _, tc := range []struct {
		source, target, tag string
	}{
		{"modules/cert-manager", "team/ee/ext/modules/cert-manager", "v0.5.0"},
		{"deckhouse-cli/plugins/cert-manager-tool", "team/deckhouse-cli/plugins/cert-manager-tool", "v1.0.0"},
		{"deckhouse-cli", "team/deckhouse-cli", stub.StubCLIVersion},
	} {
		want, err := src.WithSegment(client.PathToSegments(tc.source)...).GetDigest(ctx, tc.tag)
		require.NoError(t, err)
		got, err := dst.WithSegment(client.PathToSegments(tc.target)...).GetDigest(ctx, tc.tag)
		require.NoError(t, err)
		require.Equal(t, want, got, tc.target)
	}
	require.NoError(t, dst.WithSegment("team", "ee", "ext", "modules").CheckImageExists(ctx, "cert-manager"))
	require.NoError(t, dst.WithSegment("team", "deckhouse-cli", "plugins").CheckImageExists(ctx, "cert-manager-tool"))
}
