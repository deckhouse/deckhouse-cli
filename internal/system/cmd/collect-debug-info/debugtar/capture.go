package debugtar

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const entryMemoryLimit = 16 << 20

// StreamWithContext can return on cancellation while client-go is still
// delivering output. Seal each receiver before reading or releasing its data.
type entryOutput struct {
	mu     sync.Mutex
	dir    string
	cancel context.CancelFunc
	mem    []byte
	file   *os.File
	size   int64
	err    error
	sealed bool
}

func (out *entryOutput) Write(p []byte) (int, error) {
	out.mu.Lock()
	defer out.mu.Unlock()

	if out.sealed {
		return 0, io.ErrClosedPipe
	}

	if out.err != nil {
		return 0, out.err
	}

	n, err := out.store(p)

	out.size += int64(n)
	if err != nil {
		out.err = err
		out.cancel()
	}

	return n, err
}

func (out *entryOutput) store(p []byte) (int, error) {
	if out.file == nil && len(p) <= entryMemoryLimit-len(out.mem) {
		if needed := len(out.mem) + len(p); needed > cap(out.mem) {
			mem := make([]byte, len(out.mem), min(entryMemoryLimit, max(needed, 2*cap(out.mem))))
			copy(mem, out.mem)
			out.mem = mem
		}

		out.mem = append(out.mem, p...)

		return len(p), nil
	}

	if out.file == nil {
		file, err := os.CreateTemp(out.dir, ".deckhouse-debug-entry-*")
		if err != nil {
			return 0, fmt.Errorf("create command output file: %w", err)
		}

		out.file = file
		if _, err := file.Write(out.mem); err != nil {
			return 0, fmt.Errorf("spill buffered command output: %w", err)
		}

		out.mem = nil
	}

	n, err := out.file.Write(p)
	if err != nil {
		return n, fmt.Errorf("write command output file: %w", err)
	}

	return n, nil
}

func (out *entryOutput) writeEntry(ctx context.Context, tw *tar.Writer, name string, notice []byte) error {
	out.mu.Lock()
	out.sealed = true
	out.mu.Unlock()

	if out.err != nil {
		return fmt.Errorf("store command output: %w", out.err)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	var source io.Reader = bytes.NewReader(out.mem)
	if out.file != nil {
		if _, err := out.file.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("rewind command output file: %w", err)
		}

		source = out.file
	}

	content := io.MultiReader(bytes.NewReader(notice), source)

	return writeTarEntry(tw, name, out.size+int64(len(notice)), contextReader{ctx: ctx, source: content})
}

func (out *entryOutput) cleanup() error {
	if out.file == nil {
		return nil
	}

	name := out.file.Name()
	closeErr := out.file.Close()

	removeErr := os.Remove(name)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}

	if err := errors.Join(closeErr, removeErr); err != nil {
		return fmt.Errorf("clean up temporary command output %s: %w", name, err)
	}

	return nil
}

type contextReader struct {
	ctx    context.Context
	source io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	return r.source.Read(p)
}

type entryStderr struct {
	mu                       sync.Mutex
	line, notice, diagnostic []byte
	sealed                   bool
}

func (out *entryStderr) Write(p []byte) (int, error) {
	out.mu.Lock()
	defer out.mu.Unlock()

	if out.sealed {
		return 0, io.ErrClosedPipe
	}

	size := len(p)
	for len(p) > 0 {
		line, rest, complete := bytes.Cut(p, []byte("\n"))
		if len(out.line) == 0 {
			line = bytes.TrimLeft(line, " \t\r")
		}

		out.line = appendBounded(out.line, line)
		if complete {
			out.finishLine()
		}

		p = rest
	}

	return size, nil
}

func (out *entryStderr) finishLine() {
	line := out.line
	if len(line) <= reportStderrLimit {
		line = bytes.TrimSpace(line)
	}

	if len(line) > 0 {
		if bytes.HasPrefix(line, []byte("Defaulted container ")) {
			out.notice = appendBounded(out.notice, line)
			out.notice = appendBounded(out.notice, []byte("\n"))
		} else {
			if len(out.diagnostic) > 0 {
				out.diagnostic = appendBounded(out.diagnostic, []byte("\n"))
			}

			out.diagnostic = appendBounded(out.diagnostic, line)
		}
	}

	out.line = out.line[:0]
}

func (out *entryStderr) seal() ([]byte, string) {
	out.mu.Lock()
	defer out.mu.Unlock()

	out.sealed = true
	out.finishLine()

	notice := string(out.notice)
	if len(notice) > reportStderrLimit {
		notice = truncateForReport(notice) + "\n"
	}

	return []byte(notice), string(out.diagnostic)
}

// Keep one extra byte so the report can distinguish truncation from an exact fit.
func appendBounded(dst, src []byte) []byte {
	return append(dst, src[:min(len(src), reportStderrLimit+1-len(dst))]...)
}
