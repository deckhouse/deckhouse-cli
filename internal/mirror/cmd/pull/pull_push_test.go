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
	"archive/tar"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/push"
)

func TestPullPushSharedTempDir(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("STUB_REGISTRY_CLIENT", "true")
	t.Setenv("D8_MIRROR_REGISTRY_LOGIN", "")
	t.Setenv("D8_MIRROR_REGISTRY_PASSWORD", "")

	const (
		tmp    = "./shared/"
		bundle = "shared/upload"
	)
	files := []string{"notes.txt", "mirror/notes.txt", "security/notes.txt", ".d8-mirror-pull-other/modules/partial"}
	for _, file := range files {
		path := filepath.Join(tmp, file)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(file), 0o600))
	}

	checkFiles := func() {
		t.Helper()
		for _, file := range files {
			content, err := os.ReadFile(filepath.Join(tmp, file))
			require.NoError(t, err)
			require.Equal(t, file, string(content))
		}

		entries, err := os.ReadDir(tmp)
		require.NoError(t, err)
		require.Len(t, entries, len(files)+1, "only the bundle may be added")
	}

	download := pull.NewCommand()
	download.SetArgs([]string{bundle, "--tmp-dir", tmp, "--no-platform", "--no-installer", "--no-modules", "--no-packages"})
	require.NoError(t, download.ExecuteContext(t.Context()))
	checkFiles()

	archive, err := os.Open(filepath.Join(bundle, "security.tar"))
	require.NoError(t, err)
	defer archive.Close()

	reader := tar.NewReader(archive)
	var indexes []string
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(header.Name, "security/"), header.Name)
		require.NotContains(t, header.Name, "notes.txt")
		if strings.HasSuffix(header.Name, "/index.json") {
			indexes = append(indexes, header.Name)
		}
	}
	require.ElementsMatch(t, []string{
		"security/trivy-db/index.json", "security/trivy-java-db/index.json",
		"security/trivy-bdu/index.json", "security/trivy-checks/index.json",
	}, indexes)

	server := httptest.NewServer(registry.New())
	defer server.Close()

	target := strings.TrimPrefix(server.URL, "http://") + "/deckhouse/ee"
	upload := push.NewCommand()
	upload.SetArgs([]string{bundle, target, "--tmp-dir", tmp, "--insecure"})
	require.NoError(t, upload.ExecuteContext(t.Context()))
	checkFiles()
	require.FileExists(t, filepath.Join(bundle, "security.tar"))

	ref, err := name.ParseReference(target+"/security/trivy-db:2", name.Insecure)
	require.NoError(t, err)
	_, err = remote.Head(ref)
	require.NoError(t, err)
}

// A tag can move between an interrupted download and its retry.
func TestPullResumePacksOnlyCurrentImage(t *testing.T) {
	for _, key := range []string{"STUB_REGISTRY_CLIENT", "D8_MIRROR_SOURCE_LOGIN", "D8_MIRROR_SOURCE_PASSWORD", "D8_MIRROR_LICENSE_TOKEN"} {
		t.Setenv(key, "")
	}
	t.Setenv("DOCKER_CONFIG", t.TempDir())

	server := httptest.NewServer(registry.New())
	defer server.Close()
	source := strings.TrimPrefix(server.URL, "http://") + "/deckhouse/ee"
	ref, err := name.ParseReference(source+"/security/trivy-db:2", name.Insecure)
	require.NoError(t, err)
	publish := func() string {
		t.Helper()
		img, err := random.Image(1024, 1)
		require.NoError(t, err)
		require.NoError(t, remote.Write(ref, img))
		layers, err := img.Layers()
		require.NoError(t, err)
		digest, err := layers[0].Digest()
		require.NoError(t, err)
		return "security/trivy-db/blobs/" + digest.Algorithm + "/" + digest.Hex
	}

	tmp, out := t.TempDir(), t.TempDir()
	run := func() error {
		cmd := pull.NewCommand()
		cmd.SetArgs([]string{
			out, "--tmp-dir", tmp, "--source", source, "--insecure", "--force",
			"--no-platform", "--no-modules", "--no-packages", "--no-installer",
		})
		return cmd.ExecuteContext(t.Context())
	}

	// Block staging after the layer has been saved, before packing starts.
	blocked := filepath.Join(out, "security.tar.tmp")
	require.NoError(t, os.Mkdir(blocked, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(blocked, "keep"), nil, 0o600))
	old := publish()
	err = run()
	require.ErrorContains(t, err, "security.tar.tmp")
	require.NotContains(t, err.Error(), "Network connection failed")
	dirs, err := filepath.Glob(filepath.Join(tmp, ".d8-mirror-pull-*"))
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	work := dirs[0]
	require.FileExists(t, filepath.Join(work, old))
	require.NoError(t, os.WriteFile(filepath.Join(work, "security", "notes.txt"), nil, 0o600))
	stale := filepath.Join(work, "security", "old")
	require.NoError(t, os.Mkdir(stale, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(stale, "oci-layout"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(stale, "index.json"), []byte("{}"), 0o600))

	current := publish()
	require.NoError(t, os.Rename(blocked, filepath.Join(out, "backup")))
	require.NoError(t, run())
	require.NoDirExists(t, work)
	f, err := os.Open(filepath.Join(out, "security.tar"))
	require.NoError(t, err)
	defer f.Close()
	r := tar.NewReader(f)
	var names []string
	for {
		header, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		names = append(names, header.Name)
	}
	require.Contains(t, names, current)
	require.NotContains(t, names, old)
	require.NotContains(t, names, "security/notes.txt")
	require.NotContains(t, names, "security/old/index.json")
}

func TestPullResumeReusesLayerAfterPacking(t *testing.T) {
	for _, key := range []string{"STUB_REGISTRY_CLIENT", "D8_MIRROR_SOURCE_LOGIN", "D8_MIRROR_SOURCE_PASSWORD", "D8_MIRROR_LICENSE_TOKEN"} {
		t.Setenv(key, "")
	}
	t.Setenv("DOCKER_CONFIG", t.TempDir())

	img, err := random.Image(1024, 1)
	require.NoError(t, err)
	layers, err := img.Layers()
	require.NoError(t, err)
	digest, err := layers[0].Digest()
	require.NoError(t, err)

	var downloads atomic.Int32
	reg := registry.New()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/blobs/"+digest.String()) {
			downloads.Add(1)
		}
		reg.ServeHTTP(w, r)
	}))
	defer server.Close()

	source := strings.TrimPrefix(server.URL, "http://") + "/deckhouse/ee"
	ref, err := name.ParseReference(source+"/security/trivy-db:2", name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, img))

	out := t.TempDir()
	run := func(extra ...string) error {
		cmd := pull.NewCommand()
		args := []string{out, "--source", source, "--insecure", "--no-platform", "--no-modules", "--no-packages", "--no-installer"}
		cmd.SetArgs(append(args, extra...))
		return cmd.ExecuteContext(t.Context())
	}

	// A missing pinned CLI fails a later phase after security.tar is published.
	require.ErrorContains(t, run("--deckhouse-cli-tag", "v1.2.3"), "deckhouse-cli")
	require.FileExists(t, filepath.Join(out, "security.tar"))
	require.EqualValues(t, 1, downloads.Load())
	work, err := filepath.Glob(filepath.Join(out, ".tmp", ".d8-mirror-pull-*"))
	require.NoError(t, err)
	require.Len(t, work, 1)
	require.FileExists(t, filepath.Join(work[0], "security", "trivy-db", "blobs", digest.Algorithm, digest.Hex))

	require.NoError(t, run("--force"))
	require.EqualValues(t, 1, downloads.Load())
	require.NoDirExists(t, work[0])
}
