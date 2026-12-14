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
	"io"
	"os"

	pkgerrors "github.com/pkg/errors"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
	"golang.org/x/term"
)

func downloadProgressEnabled() bool {
	return term.IsTerminal(int(os.Stderr.Fd()))
}

func withDownloadProgress(body io.ReadCloser, size int64) io.ReadCloser {
	if !downloadProgressEnabled() {
		return body
	}

	return newDownloadProgressBody(body, size, mpb.New(mpb.WithOutput(os.Stderr)))
}

func newDownloadProgressBody(body io.ReadCloser, size int64, p *mpb.Progress) io.ReadCloser {
	unit := decor.SizeB1024(0)
	speed := decor.EwmaSpeed(unit, "  % .1f", 0)

	var bar *mpb.Bar

	if size > 0 {
		bar = p.AddBar(size, mpb.BarWidth(18),
			mpb.PrependDecorators(decor.Counters(unit, "% .1f / % .1f  ")),
			mpb.AppendDecorators(decor.NewPercentage("  %d"), speed))
	} else {
		bar = p.AddSpinner(0, mpb.BarWidth(1),
			mpb.AppendDecorators(decor.Current(unit, "  % .1f"), speed))
	}

	return &downloadProgressBody{ReadCloser: bar.ProxyReader(body), bar: bar, progress: p}
}

type downloadProgressBody struct {
	io.ReadCloser
	bar      *mpb.Bar
	progress *mpb.Progress
}

func (b *downloadProgressBody) Close() error {
	err := b.ReadCloser.Close()

	// Extraction can stop at the plugin entry before reaching the end of the
	// archive. Flush the actual byte count even on early close or read error.
	b.bar.Abort(false)
	b.progress.Wait()

	return pkgerrors.WithMessage(err, "close plugin download")
}
