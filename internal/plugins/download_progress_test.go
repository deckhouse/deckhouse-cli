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

package plugins

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vbauerster/mpb/v8"
)

func TestDownloadProgressEarlyClose(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
	}{
		{"known size", 4096},
		{"unknown size", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			p := mpb.New(mpb.WithOutput(&output), mpb.WithAutoRefresh(), mpb.WithWidth(80))
			data := strings.Repeat("x", 4096)
			body := newDownloadProgressBody(io.NopCloser(strings.NewReader(data)), tc.size, p)

			got, err := io.ReadAll(io.LimitReader(body, 1024))
			require.NoError(t, err)
			require.Equal(t, data[:1024], string(got))
			require.NoError(t, body.Close())

			assert.Contains(t, output.String(), "1.0 KiB")
			assert.Contains(t, output.String(), "/s")
			if tc.size > 0 {
				assert.Contains(t, output.String(), "25%")
			} else {
				assert.NotContains(t, output.String(), "%")
			}
		})
	}
}
