package archiveoutput

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestWriteFileConcurrentPublication(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deckhouse-debug-2026_12_03-13-46.tar.gz")
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	type result struct {
		path string
		err  error
	}

	results := make(chan result, 2)
	for _, data := range []string{"first", "second"} {
		go func() {
			published, err := writeFile(t.Context(), path, io.Discard, moveExclusive, func(w io.Writer, _ string) error {
				ready <- struct{}{}
				<-release
				_, err := io.WriteString(w, data)
				return err
			})
			results <- result{published, err}
		}()
	}

	<-ready
	<-ready
	close(release)

	publishedData := map[string]string{}
	for range 2 {
		res := <-results
		if res.err != nil {
			t.Fatal(res.err)
		}
		data, err := os.ReadFile(res.path)
		if err != nil {
			t.Fatal(err)
		}
		publishedData[filepath.Base(res.path)] = string(data)
	}

	first := publishedData["deckhouse-debug-2026_12_03-13-46.tar.gz"]
	second := publishedData["deckhouse-debug-2026_12_03-13-46-2.tar.gz"]
	if !((first == "first" && second == "second") || (first == "second" && second == "first")) {
		t.Fatalf("published files: %v", publishedData)
	}

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("archive directory after publication: %v, %v", entries, err)
	}
}

func TestWriteFilePreservesExistingArchives(t *testing.T) {
	dir := t.TempDir()
	base := "deckhouse-debug-2026_12_03-13-46"
	existing := []string{base + ".tar.gz", base + "-2.tar.gz"}

	for _, name := range existing {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	published, err := writeFile(t.Context(), filepath.Join(dir, existing[0]), io.Discard, moveExclusive, func(w io.Writer, _ string) error {
		_, err := io.WriteString(w, "new archive")

		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	if filepath.Base(published) != base+"-3.tar.gz" {
		t.Fatalf("unexpected archive path: %q", published)
	}

	for _, name := range existing {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(data) != name {
			t.Fatalf("existing archive %q: data %q, error %v", name, data, err)
		}
	}
}

func TestFlagsRunSavesTimestampedArchiveWithTerminal(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	var stdout, diagnostics bytes.Buffer

	cmd := &cobra.Command{}
	cmd.SetContext(t.Context())
	cmd.SetOut(&stdout)
	cmd.SetErr(&diagnostics)

	var flags Flags
	flags.Bind(cmd)

	err := flags.run(cmd, "deckhouse-debug-", true, func(w io.Writer, _ io.Writer, tempDir string) error {
		if tempDir != dir {
			t.Fatalf("temporary entry directory: %q, want %q", tempDir, dir)
		}

		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), ".partial") {
			t.Fatalf("working directory during collection: %v, %v", entries, err)
		}

		_, err = io.WriteString(w, "archive")

		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("working directory after collection: %v, %v", entries, err)
	}

	name := entries[0].Name()
	if !regexp.MustCompile(`^deckhouse-debug-\d{4}_\d{2}_\d{2}-\d{2}-\d{2}\.tar\.gz$`).MatchString(name) {
		t.Fatalf("unexpected archive name: %q", name)
	}

	path := filepath.Join(dir, name)
	if stdout.Len() != 0 || !strings.Contains(diagnostics.String(), path) {
		t.Fatalf("stdout %q, diagnostics %q, want archive path %q in diagnostics", &stdout, &diagnostics, path)
	}

	data, err := os.ReadFile(path)
	if err != nil || string(data) != "archive" {
		t.Fatalf("archive data %q, error %v", data, err)
	}
}

func TestFlagsRunCleansUpAfterFailure(t *testing.T) {
	writeFailure := errors.New("injected write failure")
	for _, tc := range []struct {
		name      string
		inject    func(context.CancelFunc) error
		wantError error
	}{
		{"write error", func(context.CancelFunc) error { return writeFailure }, writeFailure},
		{"cancel before publish", func(cancel context.CancelFunc) error { cancel(); return nil }, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			dir := t.TempDir()
			t.Chdir(dir)

			var diagnostics bytes.Buffer
			var flags Flags
			cmd := &cobra.Command{}
			cmd.SetContext(ctx)
			cmd.SetOut(io.Discard)
			cmd.SetErr(&diagnostics)
			flags.Bind(cmd)

			err := flags.run(cmd, "deckhouse-debug-", true, func(out, _ io.Writer, tempDir string) error {
				if tempDir != dir {
					t.Fatalf("temporary entry directory: %q, want %q", tempDir, dir)
				}
				if _, err := io.WriteString(out, "incomplete"); err != nil {
					return err
				}
				return tc.inject(cancel)
			})
			if !errors.Is(err, tc.wantError) || strings.Contains(diagnostics.String(), "saved") {
				t.Fatalf("got error %v, diagnostics %q", err, diagnostics.String())
			}

			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("archive directory after failure: %v, %v", entries, err)
			}
		})
	}
}
