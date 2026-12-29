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

package pull_test

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/stretchr/testify/require"

	mirror "github.com/deckhouse/deckhouse-cli/internal/mirror/cmd"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	dkpreg "github.com/deckhouse/deckhouse/pkg/registry"
)

func TestPullPackOnly(t *testing.T) {
	t.Setenv("STUB_REGISTRY_CLIENT", "true")
	t.Setenv("D8_MIRROR_REGISTRY_LOGIN", "")
	t.Setenv("D8_MIRROR_REGISTRY_PASSWORD", "")
	run := func(args ...string) error {
		cmd := mirror.NewCommand()
		cmd.SetArgs(args)
		return cmd.ExecuteContext(t.Context())
	}
	source := t.TempDir()
	require.NoError(t, run("pull", source, "--no-tar"))
	component := filepath.Join(source, "security.oci")
	const manifest = "deckhousereleases.yaml"
	require.NoError(t, os.WriteFile(filepath.Join(source, manifest), []byte("releases"), 0o600))

	output := filepath.Join(t.TempDir(), "archives")
	require.NoError(t, run("pull", "--pack-only", source, output))
	require.FileExists(t, filepath.Join(output, "security.tar"))
	data, err := os.ReadFile(filepath.Join(output, manifest))
	require.NoError(t, err)
	require.Equal(t, "releases", string(data))
	require.ErrorContains(t, run("pull", "--pack-only", source, output), "not empty")

	chunks := t.TempDir()
	require.NoError(t, run("pull", "--pack-only", component, chunks, "-c", "1", "--gost-digest"))
	require.FileExists(t, filepath.Join(chunks, "security.tar.0000.chunk.gostsum"))
	require.NoFileExists(t, filepath.Join(chunks, manifest))
	require.FileExists(t, filepath.Join(component, "security", "trivy-db", "index.json"))
	require.NoFileExists(t, filepath.Join(source, "security.tar"))

	for _, dir := range []string{output, chunks} {
		server := httptest.NewServer(registry.New())
		defer server.Close()
		target := strings.TrimPrefix(server.URL, "http://") + "/deckhouse/ee"
		require.NoError(t, run("push", dir, target, "--insecure"))
		ref, err := name.ParseReference(target+"/security/trivy-db:2", name.Insecure)
		require.NoError(t, err)
		_, err = remote.Head(ref)
		require.NoError(t, err)
	}
}

func TestPullPackOnlyInvalidSource(t *testing.T) {
	source := t.TempDir()
	output := t.TempDir()
	check := func(expected string) {
		t.Helper()
		cmd := mirror.NewCommand()
		cmd.SetArgs([]string{"pull", "--pack-only", source, output})
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), expected)
		require.NoFileExists(t, filepath.Join(output, "security.tar"))
	}
	check("no .oci components")
	pkg := filepath.Join(source, "security.oci")
	require.NoError(t, os.Mkdir(pkg, 0o755))
	check("missing .d8-mirror")
	require.NoError(t, os.WriteFile(filepath.Join(pkg, ".d8-mirror"), nil, 0o600))
	check("no active OCI layouts")
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(pkg, "blobs")))
	check("unexpected symlink")
}

func TestPullPackOnlyValidatesAllComponentsBeforeWriting(t *testing.T) {
	source := t.TempDir()
	output := t.TempDir()
	write := func(path, content string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
	const metadata = `{"imageLayoutVersion":"1.0.0"}`
	const empty = `{"schemaVersion":2,"manifests":null}`
	for _, name := range []string{"installer", "module-code"} {
		write(filepath.Join(source, name+".oci", ".d8-mirror"), "")
	}
	root := filepath.Join(source, "module-code.oci", "modules", "code")
	for _, path := range []string{filepath.Join(source, "installer.oci", "installer"), root} {
		write(filepath.Join(path, "oci-layout"), metadata)
		write(filepath.Join(path, "index.json"), empty)
	}
	check := func(expected string) {
		t.Helper()
		cmd := mirror.NewCommand()
		cmd.SetArgs([]string{"pull", "--pack-only", source, output, "-c", "1", "--gost-digest"})
		err := cmd.ExecuteContext(t.Context())
		require.ErrorContains(t, err, "module-code.oci")
		require.ErrorContains(t, err, expected)
		files, err := os.ReadDir(output)
		require.NoError(t, err)
		require.Empty(t, files, "even the valid installer must not be packed")
	}
	check("module release channels layout")
	release := filepath.Join(root, "release")
	write(filepath.Join(release, "index.json"), empty)
	check("oci-layout")
	write(filepath.Join(release, "oci-layout"), "{}")
	check("imageLayoutVersion")
	write(filepath.Join(release, "oci-layout"), metadata)
	write(filepath.Join(release, "index.json"), `{"schemaVersion":1}`)
	check("schemaVersion")
	write(filepath.Join(release, "index.json"), empty)
	digest := strings.Repeat("a", 64)
	write(filepath.Join(root, "index.json"), `{"schemaVersion":2,"manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"sha256:`+digest+`","size":10}]}`)
	check("read OCI manifest")
	write(filepath.Join(root, "blobs", "sha256", digest), `{"schemaVersion":2,"config":{"digest":"sha256:`+strings.Repeat("b", 64)+`","size":2},"layers":[]}`)
	write(filepath.Join(root, "blobs", "sha256", strings.Repeat("b", 64)), "{}")
	check("expected 10")
}

func TestPullPackOnlyOffline(t *testing.T) {
	source := t.TempDir()
	output := t.TempDir()
	pkg := filepath.Join(source, "installer.oci")
	layout := filepath.Join(pkg, "installer")
	require.NoError(t, os.MkdirAll(layout, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(pkg, ".d8-mirror"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(layout, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(layout, "index.json"), []byte(`{"schemaVersion":2,"manifests":[]}`), 0o600))
	cmd := pull.NewCommandWithRegistry(func(string, pkgclient.Config) dkpreg.Client {
		t.Fatal("local packing must not create a registry client")
		return nil
	})
	cmd.SetArgs([]string{output, "--pack-only", source})
	require.NoError(t, cmd.ExecuteContext(t.Context()))
	require.FileExists(t, filepath.Join(output, "installer.tar"))
	require.NoDirExists(t, filepath.Join(output, ".tmp"))
}

func TestPullPackOnlyFlags(t *testing.T) {
	source := t.TempDir()
	output := filepath.Join(t.TempDir(), "out")
	for _, flag := range []string{"--no-tar", "--dry-run", "--force", "--source=example.org/deckhouse", "--include-module=code", "--reuse-from=cache"} {
		cmd := mirror.NewCommand()
		cmd.SetArgs([]string{"pull", output, "--pack-only", source, flag})
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "--pack-only cannot be combined")
	}
	for _, args := range [][]string{{"--pack-only=", output}, {"--pack-only", source}, {"--pack-only", source, output, "extra"}} {
		cmd := pull.NewCommand()
		cmd.SetArgs(args)
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "expected pull --pack-only")
	}
	require.NoDirExists(t, output)
}
