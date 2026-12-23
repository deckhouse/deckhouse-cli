package download

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// volumeServer serves a Filesystem export. The keys are paths inside the volume;
// one that ends with "/" is a directory, and every directory has to be listed.
func volumeServer(t *testing.T, volume map[string]string) *httptest.Server {
	t.Helper()

	const prefix = "/api/v1/files/"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, prefix)

		if name != "" && !strings.HasSuffix(name, "/") {
			content, ok := volume[name]
			if !ok {
				http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
				return
			}

			_, _ = io.WriteString(w, content)

			return
		}

		if _, ok := volume[name]; name != "" && !ok {
			http.Error(w, "unexpected directory: "+r.URL.Path, http.StatusNotFound)
			return
		}

		items := []map[string]string{}

		for entry := range volume {
			child, inside := strings.CutPrefix(entry, name)
			if !inside || child == "" || strings.Contains(strings.TrimSuffix(child, "/"), "/") {
				continue
			}

			itemType := itemTypeFile
			if strings.HasSuffix(child, "/") {
				itemType = itemTypeDir
			}

			items = append(items, map[string]string{"name": strings.TrimSuffix(child, "/"), "type": itemType})
		}

		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "items": items})
	}))
	t.Cleanup(srv.Close)

	return srv
}

func requireFile(t *testing.T, path, want string) {
	t.Helper()

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, want, string(got))
}

func TestDownloadOutput(t *testing.T) {
	tests := []struct {
		name   string
		volume map[string]string
		source string
		output string
		mkdir  bool
		want   map[string]string
	}{
		{
			name:   "single file in the root: output is the file name",
			volume: map[string]string{"disk.img": "disk"},
			output: "test.img",
			want:   map[string]string{"test.img": "disk"},
		},
		{
			name:   "single file next to an empty lost+found",
			volume: map[string]string{"disk.img": "disk", "lost+found/": ""},
			output: "test.img",
			want:   map[string]string{"test.img": "disk"},
		},
		{
			name:   "recovered files in lost+found are not dropped",
			volume: map[string]string{"disk.img": "disk", "lost+found/": "", "lost+found/#12": "lost"},
			output: "out",
			want:   map[string]string{"out/disk.img": "disk", "out/lost+found/#12": "lost"},
		},
		{
			name:   "single file into an existing directory",
			volume: map[string]string{"disk.img": "disk"},
			output: "out",
			mkdir:  true,
			want:   map[string]string{"out/disk.img": "disk"},
		},
		{
			name:   "single file, trailing separator asks for a directory",
			volume: map[string]string{"disk.img": "disk"},
			output: "out/",
			want:   map[string]string{"out/disk.img": "disk"},
		},
		{
			name:   "single file without output",
			volume: map[string]string{"disk.img": "disk"},
			want:   map[string]string{"disk.img": "disk"},
		},
		{
			name:   "tree with a file in the root creates the directory",
			volume: map[string]string{"top.txt": "top", "sub/": "", "sub/inner.txt": "inner"},
			output: "new/out",
			want:   map[string]string{"new/out/top.txt": "top", "new/out/sub/inner.txt": "inner"},
		},
		{
			name:   "single directory in the root is a tree",
			volume: map[string]string{"sub/": "", "sub/inner.txt": "inner"},
			output: "out",
			want:   map[string]string{"out/sub/inner.txt": "inner"},
		},
		{
			name:   "named directory with one file stays a directory",
			volume: map[string]string{"sub/": "", "sub/inner.txt": "inner"},
			source: "sub/",
			output: "out",
			want:   map[string]string{"out/inner.txt": "inner"},
		},
		{
			name:   "explicit root is a directory even with a single file",
			volume: map[string]string{"disk.img": "disk"},
			source: "/",
			output: "out",
			want:   map[string]string{"out/disk.img": "disk"},
		},
		{
			name:   "named file into an existing directory",
			volume: map[string]string{"sub/": "", "sub/inner.txt": "inner"},
			source: "sub/inner.txt",
			output: "out",
			mkdir:  true,
			want:   map[string]string{"out/inner.txt": "inner"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubExport(t, volumeServer(t, tt.volume).URL+"/api/v1/files", "Filesystem")
			t.Chdir(t.TempDir())

			if tt.mkdir {
				require.NoError(t, os.Mkdir(tt.output, 0o755))
			}

			args := []string{"myexport"}
			if tt.source != "" {
				args = append(args, tt.source)
			}

			if tt.output != "" {
				args = append(args, "-o", tt.output)
			}

			log, _ := captureLog(t)
			require.NoError(t, runDownload(t, args, log))

			for path, content := range tt.want {
				requireFile(t, filepath.FromSlash(path), content)
			}
		})
	}
}

func TestDownloadOutput_BlockIntoExistingDirectory(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "raw!")
	}))
	t.Cleanup(srv.Close)

	stubExport(t, srv.URL+"/api/v1/block", "Block")

	outDir := t.TempDir()
	log, _ := captureLog(t)
	require.NoError(t, runDownload(t, []string{"myexport", "-o", outDir}, log))
	requireFile(t, filepath.Join(outDir, "myexport"), "raw!")
}

// A destination that cannot be written has to fail the command, not only the log.
func TestDownloadOutput_WriteErrorFailsTheCommand(t *testing.T) {
	for name, volume := range map[string]map[string]string{
		"single file": {"disk.img": "disk"},
		"tree":        {"a.txt": "a", "b.txt": "b"},
	} {
		t.Run(name, func(t *testing.T) {
			stubExport(t, volumeServer(t, volume).URL+"/api/v1/files", "Filesystem")

			occupied := filepath.Join(t.TempDir(), "file")
			require.NoError(t, os.WriteFile(occupied, []byte("keep"), 0o600))

			log, _ := captureLog(t)
			require.Error(t, runDownload(t, []string{"myexport", "-o", filepath.Join(occupied, "out")}, log))
			requireFile(t, occupied, "keep")
		})
	}
}

// An explicit "/" asks for a directory, so a file in its place is not overwritten.
func TestDownloadOutput_ExplicitRootKeepsAnExistingFile(t *testing.T) {
	stubExport(t, volumeServer(t, map[string]string{"disk.img": "disk"}).URL+"/api/v1/files", "Filesystem")

	existing := filepath.Join(t.TempDir(), "out")
	require.NoError(t, os.WriteFile(existing, []byte("keep"), 0o600))

	log, _ := captureLog(t)
	require.Error(t, runDownload(t, []string{"myexport", "/", "-o", existing}, log))
	requireFile(t, existing, "keep")
}
