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
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpen(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"plain", map[string]string{"bundle.tar": "plain"}, "plain"},
		{"chunks", map[string]string{"bundle.tar.0000.chunk": "first", "bundle.tar.0001.chunk": "second"}, "firstsecond"},
		{"prefer plain", map[string]string{"bundle.tar": "plain", "bundle.tar.0000.chunk": "chunk"}, "plain"},
		{"missing", nil, ""},
		{"unrelated", map[string]string{"other.tar": "other", "bundle.tar.0001.chunk": "second"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, data := range tc.files {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600))
			}
			r, err := Open(filepath.Join(dir, "bundle.tar"))
			if tc.want == "" {
				require.ErrorIs(t, err, os.ErrNotExist)
				return
			}
			require.NoError(t, err)
			defer r.Close()
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(data))
		})
	}
}
