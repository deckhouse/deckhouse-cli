package debugtar

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestEntryOutputSpillBoundary(t *testing.T) {
	chunk := bytes.Repeat([]byte("abcd"), 256<<10)
	for _, size := range []int{entryMemoryLimit - 1, entryMemoryLimit, entryMemoryLimit + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			out := &entryOutput{dir: t.TempDir(), cancel: func() {}}
			for left := size; left > 0; {
				n, err := out.Write(chunk[:min(left, len(chunk))])
				if err != nil {
					t.Fatal(err)
				}
				left -= n
			}
			if (out.file != nil) != (size > entryMemoryLimit) {
				t.Fatalf("temporary file = %v at size %d", out.file, size)
			}

			var data bytes.Buffer
			tw := tar.NewWriter(&data)
			if err := out.writeEntry(t.Context(), tw, "log.txt", nil); err != nil {
				t.Fatal(err)
			}
			if _, err := out.Write(chunk); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("late write: %v", err)
			}
			if err := out.cleanup(); err != nil {
				t.Fatal(err)
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			tr := tar.NewReader(&data)
			header, err := tr.Next()
			if err != nil || header.Size != int64(size) {
				t.Fatalf("header = %v, error = %v", header, err)
			}
			buf := make([]byte, len(chunk))
			for left := size; left > 0; {
				n, err := io.ReadFull(tr, buf[:min(left, len(buf))])
				if err != nil || !bytes.Equal(buf[:n], chunk[:n]) {
					t.Fatalf("entry content differs at %d: %v", size-left, err)
				}
				left -= n
			}
			files, err := os.ReadDir(out.dir)
			if err != nil || len(files) != 0 {
				t.Fatalf("temporary files = %v, error = %v", files, err)
			}
		})
	}
}

func TestEntryStorageFailureCancelsExec(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := &entryOutput{dir: filepath.Join(t.TempDir(), "missing"), cancel: cancel}
	if _, err := out.Write(make([]byte, entryMemoryLimit+1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("write: %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("storage failure did not cancel execution")
	}
	tw := tar.NewWriter(io.Discard)
	if err := out.writeEntry(ctx, tw, "log.txt", nil); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("entry: %v", err)
	}
}

func TestArchiveSpillCleanup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlinking an open spill file")
	}

	for _, mode := range []string{"already removed", "remove fails", "cancel and remove fails"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var data, diagnostics bytes.Buffer

			dir := t.TempDir()
			opts := Options{Output: &data, Diagnostics: &diagnostics, TempDir: dir, CommandTimeout: time.Minute}

			var path string

			collect := func(_ context.Context, _ []string, stdout, _ io.Writer) error {
				if _, err := stdout.Write(make([]byte, entryMemoryLimit+1)); err != nil {
					t.Fatal(err)
				}

				entries, err := os.ReadDir(dir)
				if err != nil || len(entries) != 1 {
					t.Fatalf("expected one spill file, got %v (%v)", entries, err)
				}

				path = filepath.Join(dir, entries[0].Name())
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}

				// Replace the path with a nonempty directory. The open spill file
				// remains readable, but removing the replacement will fail.
				if mode != "already removed" {
					if err := os.MkdirAll(filepath.Join(path, "child"), 0o700); err != nil {
						t.Fatal(err)
					}
				}

				if mode == "cancel and remove fails" {
					cancel()
				}

				return nil
			}

			err := writeArchive(ctx, opts, collect, []command{{File: "log.txt", Cmd: "test"}}, "")
			if mode == "cancel and remove fails" {
				if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), path) {
					t.Fatalf("expected cancellation and cleanup error for %s, got %v", path, err)
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			wantWarning := mode == "remove fails"
			if strings.Contains(diagnostics.String(), path) != wantWarning || (diagnostics.Len() > 0) != wantWarning {
				t.Fatalf("cleanup diagnostics = %q", diagnostics.String())
			}

			zr, err := gzip.NewReader(&data)
			if err != nil {
				t.Fatal(err)
			}

			defer zr.Close()

			tr := tar.NewReader(zr)

			header, err := tr.Next()
			if err != nil || header.Name != "log.txt" || header.Size != entryMemoryLimit+1 {
				t.Fatalf("header = %v (%v)", header, err)
			}

			if _, err := tr.Next(); !errors.Is(err, io.EOF) {
				t.Fatalf("expected end of tar, got %v", err)
			}

			if _, err := io.Copy(io.Discard, zr); err != nil {
				t.Fatalf("invalid gzip trailer: %v", err)
			}
		})
	}
}

func TestArchiveDiagnosticsAndPartialOutput(t *testing.T) {
	var data, diagnostics bytes.Buffer
	opts := Options{Output: &data, Diagnostics: &diagnostics, CommandTimeout: time.Minute}
	commands := []command{{Cmd: "diagnostic", File: "log.txt"}, {Cmd: "timeout", File: "partial.txt"}}
	collect := func(_ context.Context, args []string, stdout, stderr io.Writer) error {
		fmt.Fprint(stdout, "content")
		if args[0] == "timeout" {
			return context.DeadlineExceeded
		}
		fmt.Fprint(stderr, "Defaulted con")
		fmt.Fprint(stderr, "tainer example\nerror: ")
		fmt.Fprint(stderr, strings.Repeat("x", 3*reportStderrLimit))
		return nil
	}
	if err := writeArchive(t.Context(), opts, collect, commands, "module list unavailable\n"); err != nil {
		t.Fatal(err)
	}
	if diagnostics.Len() != 0 {
		t.Fatalf("recoverable diagnostics reached the terminal: %q", diagnostics.String())
	}
	gz, err := gzip.NewReader(&data)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for index, name := range []string{"log.txt", "partial.txt", archiveDiagnosticsFile} {
		header, err := tr.Next()
		if err != nil || header.Name != name {
			t.Fatalf("header = %v, error = %v", header, err)
		}
		content, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		switch index {
		case 0:
			if string(content) != "Defaulted container example\ncontent" {
				t.Fatalf("log = %q", content)
			}
		case 1:
			if string(content) != "content" {
				t.Fatalf("partial = %q", content)
			}
		case 2:
			if !bytes.HasPrefix(content, []byte(collectionReportIntro)) {
				t.Fatal("collection report is missing its introduction")
			}
			for _, want := range []string{"module list unavailable", "exit status 0", "error: ", "(truncated)", "TIMED OUT"} {
				if !strings.Contains(string(content), want) {
					t.Errorf("missing %q in report", want)
				}
			}
			if strings.Contains(string(content), "Defaulted container") || len(content) >= 2*reportStderrLimit {
				t.Fatal("report includes notice or oversized stderr")
			}
		}
	}
}

func TestEmptyLogSelectionReport(t *testing.T) {
	const empty = "No resources found in d8-cloud-instance-manager namespace."
	opts := Options{CommandTimeout: time.Minute}
	for _, tt := range []struct {
		name     string
		args     []string
		stderr   string
		execErr  error
		wantInfo bool
	}{
		{"empty selection", []string{"-n", "d8-cloud-instance-manager", "logs", "-l", "app=example", "--ignore-errors=true"}, empty, nil, true},
		{"other selector form", []string{"logs", "--selector=app=example"}, empty, nil, true},
		{"additional stderr", []string{"logs", "-l", "app=example"}, empty + "\nrequest failed", nil, false},
		{"timeout", []string{"logs", "-l", "app=example"}, empty, context.DeadlineExceeded, false},
		{"nonzero exit", []string{"logs", "-l", "app=example"}, empty, errors.New("exit status 1"), false},
		{"other command", []string{"get", "pods", "-l", "app=example"}, empty, nil, false},
		{"no selector", []string{"logs", "example"}, empty, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			collect := func(_ context.Context, _ []string, _, stderr io.Writer) error {
				fmt.Fprintln(stderr, tt.stderr)
				return tt.execErr
			}
			entry := command{Cmd: "kubectl", Args: tt.args, File: "logs.txt"}
			result, err := collectEntry(t.Context(), opts, collect, tar.NewWriter(io.Discard), entry)
			if err != nil {
				t.Fatal(err)
			}
			report := string(formatCollectionErrors([]commandFailure{result}))
			if strings.Contains(report, "[INFO]") != tt.wantInfo || !strings.Contains(report, tt.stderr) {
				t.Fatalf("unexpected report: %s", report)
			}
		})
	}
}

func TestCollectionCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opts := Options{Output: io.Discard, Diagnostics: io.Discard, CommandTimeout: time.Minute, RequestInterval: time.Hour}
	commands := []command{{Cmd: "first", File: "first.txt"}, {Cmd: "next", File: "next.txt"}}
	commandsStarted := 0
	collect := func(execCtx context.Context, _ []string, _, _ io.Writer) error {
		commandsStarted++
		cancel()
		return execCtx.Err()
	}
	if err := writeArchive(ctx, opts, collect, commands, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("archive error = %v", err)
	}
	if commandsStarted != 1 {
		t.Fatalf("commands started = %d", commandsStarted)
	}
	if err := waitInterval(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait error = %v", err)
	}
}

func TestEntrySealStopsConcurrentWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := &entryOutput{dir: t.TempDir(), cancel: cancel}
	if _, err := out.Write(make([]byte, entryMemoryLimit+1)); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	stopped := make(chan error, 1)
	go func() {
		close(started)
		for {
			if _, err := out.Write([]byte("late")); err != nil {
				stopped <- err
				return
			}
		}
	}()
	<-started
	cancel()
	if err := out.writeEntry(ctx, tar.NewWriter(io.Discard), "log.txt", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("seal canceled entry: %v", err)
	}
	if err := out.cleanup(); err != nil {
		t.Error(err)
	}
	if err := <-stopped; !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("late write: %v", err)
	}
}

type lookupTransport func(*http.Request) (*http.Response, error)

func (transport lookupTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestDeckhousePodLookupCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	config := &rest.Config{Host: "http://cluster.test", Transport: lookupTransport(func(r *http.Request) (*http.Response, error) {
		if _, ok := r.Context().Deadline(); !ok {
			t.Error("leader lookup has no deadline")
		}
		cancel()
		return nil, r.Context().Err()
	})}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := deckhousePod(ctx, client, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatalf("leader lookup error: %v", err)
	}
}
