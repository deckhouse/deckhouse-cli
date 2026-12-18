//go:build linux || darwin

package debugtar

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/collect-debug-info/archiveoutput"
)

func TestArchiveStdoutPipe(t *testing.T) {
	for _, mode := range []string{"cancel", "broken-pipe"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}

			defer reader.Close()
			defer writer.Close()

			// Model an inherited, blocking stdout descriptor.
			fd := writer.Fd()

			if err := unix.SetNonblock(int(fd), false); err != nil {
				t.Fatal(err)
			}

			deadline, _ := ctx.Deadline()
			if err := reader.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}

			dir := t.TempDir()
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestArchiveStdoutPipeChild$")
			child.Env = append(os.Environ(), "D8_TEST_ARCHIVE_PIPE="+mode, "D8_TEST_ARCHIVE_DIR="+dir)
			child.Stdout = writer

			var stderr bytes.Buffer

			child.Stderr = &stderr
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}

			actionErr := interruptArchivePipe(ctx, mode, reader, int32(fd), child.Process)
			if actionErr != nil {
				cancel()
			}

			if err := errors.Join(actionErr, child.Wait()); err != nil {
				t.Fatalf("%v\n%s", err, &stderr)
			}

			flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
			if err != nil || flags&unix.O_NONBLOCK != 0 {
				t.Fatalf("stdout flags = %#x, want blocking pipe (%v)", flags, err)
			}

			files, err := os.ReadDir(dir)
			if err != nil || len(files) != 0 {
				t.Fatalf("spill files after termination = %v (%v)", files, err)
			}
		})
	}
}

func interruptArchivePipe(ctx context.Context, mode string, reader *os.File, writerFD int32, child *os.Process) error {
	// Wait for gzip data so the child has already collected and spilled an entry.
	var firstByte [1]byte

	if _, err := io.ReadFull(reader, firstByte[:]); err != nil {
		return err
	}

	if mode == "broken-pipe" {
		return reader.Close()
	}

	flags, err := unix.FcntlInt(uintptr(writerFD), unix.F_GETFL, 0)
	if err != nil {
		return err
	}
	if flags&unix.O_NONBLOCK == 0 {
		return errors.New("stdout pipe is still blocking")
	}

	// The reader consumes no more data. EAGAIN confirms backpressure
	// even when poll keeps reporting POLLOUT on macOS.
	var fill [4096]byte
	for ctx.Err() == nil {
		_, err := unix.Write(int(writerFD), fill[:])
		if errors.Is(err, unix.EAGAIN) {
			return child.Signal(os.Interrupt)
		}
		if err != nil && !errors.Is(err, unix.EINTR) {
			return err
		}
	}

	return ctx.Err()
}

func TestArchiveStdoutPipeChild(t *testing.T) {
	mode := os.Getenv("D8_TEST_ARCHIVE_PIPE")
	if mode == "" {
		return
	}

	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt)
	dir := os.Getenv("D8_TEST_ARCHIVE_DIR")
	opts := Options{TempDir: dir, CommandTimeout: time.Minute}
	flags := archiveoutput.Flags{CommandTimeout: time.Minute}
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	cmd.SetErr(os.Stderr)

	chunk := make([]byte, 256<<10)
	_, _ = rand.Read(chunk)

	err := flags.Run(cmd, "unused-", func(out, diagnostics io.Writer, _ string) error {
		opts.Output = out
		opts.Diagnostics = diagnostics

		return writeArchive(ctx, opts, func(_ context.Context, _ []string, stdout, _ io.Writer) error {
			for written := 0; written <= entryMemoryLimit; written += len(chunk) {
				if _, err := stdout.Write(chunk); err != nil {
					return err
				}
			}

			return nil
		}, []command{{File: "large.txt", Cmd: "test"}}, "")
	})
	stop()

	want := error(unix.EPIPE)
	if mode == "cancel" {
		want = context.Canceled
	}

	if !errors.Is(err, want) {
		fmt.Fprintf(os.Stderr, "archive output error = %v, want %v\n", err, want)
		os.Exit(1)
	}

	// Keep the test harness from writing PASS to the broken or full stdout pipe.
	os.Exit(0)
}
