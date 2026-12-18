package archiveoutput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

func streamArchive(ctx context.Context, output io.Writer, collect func(io.Writer) error) error {
	pipe, cleanup, err := openOutputPipe(output)
	if err != nil {
		return fmt.Errorf("prepare archive stdout pipe: %w", err)
	}

	if pipe == nil {
		return collect(output)
	}

	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)

		_ = pipe.SetWriteDeadline(time.Now())
	})

	err = collect(pipeWriter{ctx: ctx, pipe: pipe})

	if !stop() {
		<-done
	}

	if err == nil {
		err = ctx.Err()
	}

	return errors.Join(err, cleanup())
}

type pipeWriter struct {
	ctx  context.Context
	pipe *os.File
}

func (w pipeWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}

	n, err := w.pipe.Write(p)
	if errors.Is(err, os.ErrDeadlineExceeded) && w.ctx.Err() != nil {
		return n, w.ctx.Err()
	}

	if err != nil {
		return n, fmt.Errorf("write archive to stdout pipe: %w", err)
	}

	return n, nil
}
