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

package pipeline

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/snapshot/archive"
)

func TestCheckOutputRoot(t *testing.T) {
	archiveFiles := []string{
		archive.LockFileName,
		archive.SnapshotYAMLName,
		archive.SnapshotYAMLName + ".tmp",
		archive.NodeIdentityMarkerName,
		archive.NodeIdentityMarkerName + ".tmp",
		archive.FsTarName,
		archive.FsTarName + ".tmp",
		archive.DataBlockName(""),
		archive.DataBlockName(".zst"),
		archive.DataBlockName(".zst") + ".tmp",
		publicationTransactionName,
		publicationTransactionName + ".tmp",
		publicationReceiptName,
	}
	archiveDirs := []string{
		archive.ManifestsDirName,
		archive.SnapshotsDirName,
		archive.FsTarStagingDirName,
		archive.BlockChunksDirName,
		archive.DataDirName,
	}

	tests := []struct {
		name    string
		files   []string
		dirs    []string
		wantErr bool
	}{
		{name: "empty"},
		{name: "archive layout", files: archiveFiles, dirs: archiveDirs},
		{name: "foreign file", files: append([]string{".bashrc"}, archiveFiles...), wantErr: true},
		{name: "foreign directory", dirs: append([]string{"logs"}, archiveDirs...), wantErr: true},
		{name: "foreign tmp file", files: []string{"notes.tmp"}, wantErr: true},
		{name: "systemd private directory", dirs: []string{"systemd-private-1234-systemd-logind.service-abc"}, wantErr: true},
		{
			name:  "file system and desktop metadata",
			files: []string{".DS_Store", "Thumbs.db", "desktop.ini"},
			dirs:  []string{archive.LostAndFoundDirName},
		},
		{name: "tmp form of a directory name", files: []string{archive.ManifestsDirName + ".tmp"}, wantErr: true},
		{name: "tmp form of the data directory", files: []string{archive.DataDirName + ".tmp"}, wantErr: true},
		{name: "tmp form of the lock file", files: []string{archive.LockFileName + ".tmp"}, wantErr: true},
		{name: "file named like a directory", files: []string{archive.ManifestsDirName}, wantErr: true},
		{name: "directory named like a file", dirs: []string{archive.SnapshotYAMLName}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()

			for _, name := range tt.files {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
			}

			for _, name := range tt.dirs {
				require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0o700))
			}

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)

			err = CheckOutputRoot(dir, entries)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrForeignOutputDir)

				return
			}

			require.NoError(t, err)
		})
	}
}
