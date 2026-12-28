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

package archive

import (
	"archive/tar"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTarEntryNameWindows(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows path semantics")
	}

	for _, root := range []string{"E:\\tmp", "E:\\\\tmp", "E:/tmp\\", "E:\\", "\\\\server\\share\\", "\\\\server\\share\\tmp"} {
		t.Run(root, func(t *testing.T) {
			path := filepath.Join(root, "trivy-bdu", "index.json")
			name, err := tarEntryName(root, path, "security")
			require.NoError(t, err)
			require.Equal(t, "security/trivy-bdu/index.json", name)
		})
	}

	_, err := tarEntryName("E:\\tmp", "D:\\tmp\\index.json", "")
	require.Error(t, err)
}

func TestPackRejectsOutsideSource(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside")
	require.NoError(t, os.WriteFile(outside, nil, 0o600))
	info, err := os.Stat(outside)
	require.NoError(t, err)

	write := Source{Dir: filepath.Join(dir, "source")}.WriteEntries(t.Context(), tar.NewWriter(io.Discard))
	require.ErrorContains(t, write(outside, info, nil), "outside source directory")
	require.FileExists(t, outside)
}

func TestSafeJoin(t *testing.T) {
	root := filepath.Join("base", "root")

	tests := []struct {
		give    string
		want    string
		wantErr bool
	}{
		{give: "a/b", want: filepath.Join(root, "a", "b")},
		{give: "dir/foo..bar", want: filepath.Join(root, "dir", "foo..bar")},
		{give: "a/../b", want: filepath.Join(root, "b")},
		{give: "/abs/x", want: filepath.Join(root, "abs", "x")},
		{give: "..", wantErr: true},
		{give: "../x", wantErr: true},
		{give: "a/../../x", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.give, func(t *testing.T) {
			got, err := safeJoin(root, tt.give)
			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
