package archiveoutput

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRenameOrLink(t *testing.T) {
	for _, tt := range []struct {
		name        string
		destination string
		renameErr   error
		wantErr     error
	}{
		{name: "unsupported rename", renameErr: unix.EINVAL},
		{name: "unsupported operation", renameErr: unix.EOPNOTSUPP},
		{name: "missing syscall", renameErr: unix.ENOSYS},
		{name: "existing target", destination: "regular", renameErr: unix.EINVAL, wantErr: os.ErrExist},
		{name: "existing symlink", destination: "symlink", renameErr: unix.EINVAL, wantErr: os.ErrExist},
		{name: "link already created", destination: "hardlink", renameErr: unix.EINVAL},
		{name: "other rename error", renameErr: unix.EACCES, wantErr: unix.EACCES},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "archive.partial")
			destination := filepath.Join(dir, "archive.tar.gz")

			if err := os.WriteFile(source, []byte("completed archive"), 0o600); err != nil {
				t.Fatal(err)
			}

			var err error

			switch tt.destination {
			case "regular":
				err = os.WriteFile(destination, []byte("existing archive"), 0o600)
			case "symlink":
				err = os.Symlink(source, destination)
			case "hardlink":
				err = os.Link(source, destination)
			}

			if err != nil {
				t.Fatal(err)
			}

			linked, err := renameOrLink(source, destination, func(string, string) error { return tt.renameErr }, os.Lstat)
			if !errors.Is(err, tt.wantErr) || linked != (tt.wantErr == nil) {
				t.Fatalf("publication returned linked=%v, error=%v, want %v", linked, err, tt.wantErr)
			}

			if linked {
				if same, err := sameArchiveFile(source, destination, os.Lstat); err != nil || !same {
					t.Fatalf("published name does not reference the staged archive: %v", err)
				}
			}

			switch tt.destination {
			case "regular":
				data, readErr := os.ReadFile(destination)
				if readErr != nil || string(data) != "existing archive" {
					t.Fatalf("existing target = %q, error = %v", data, readErr)
				}
			case "symlink":
				target, readErr := os.Readlink(destination)
				if readErr != nil || target != source {
					t.Fatalf("existing link = %q, error = %v", target, readErr)
				}
			default:
				if tt.wantErr != nil {
					if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("unexpected destination after failure: %v", err)
					}
				}
			}
		})
	}
}

func TestCheckLinkPublicationPreservesLinkFailure(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "archive.partial")
	destination := filepath.Join(dir, "archive.tar.gz")

	if err := os.WriteFile(source, []byte("completed archive"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, cause := range []error{unix.EPERM, unix.EOPNOTSUPP} {
		t.Run(cause.Error(), func(t *testing.T) {
			linkErr := &os.LinkError{Op: "link", Old: source, New: destination, Err: cause}

			linked, err := checkLinkPublication(source, destination, linkErr, os.Lstat)
			if linked || !errors.Is(err, cause) || errors.Is(err, os.ErrNotExist) {
				t.Fatalf("publication returned linked=%v, error=%v, want %v", linked, err, cause)
			}
		})
	}
}

func TestWriteFilePublishesViaHardLink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.tar.gz")
	data := testArchive(t)
	move := func(source, destination string) (bool, error) {
		return renameOrLink(source, destination, func(string, string) error { return unix.EINVAL }, os.Lstat)
	}

	published, err := writeFile(t.Context(), path, io.Discard, move, func(w io.Writer, _ string) error {
		_, err := w.Write(data)

		return err
	})
	if err != nil || published != path {
		t.Fatalf("published path = %q, error = %v", published, err)
	}

	got, err := os.ReadFile(published)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("published archive differs from collected archive, read error = %v", err)
	}

	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || files[0].Name() != filepath.Base(path) {
		t.Fatalf("destination directory = %v, error = %v", files, err)
	}
}

func TestWriteFileKeepsStageWhenHardLinkCannotBeVerified(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.tar.gz")
	data := testArchive(t)
	verificationErr := &os.PathError{Op: "lstat", Path: path, Err: unix.EIO}
	attempts := 0
	move := func(source, destination string) (bool, error) {
		attempts++

		if err := os.Link(source, destination); err != nil {
			t.Fatal(err)
		}

		return renameOrLink(source, destination, func(string, string) error { return unix.EINVAL }, func(name string) (os.FileInfo, error) {
			if name == destination {
				return nil, verificationErr
			}

			return os.Lstat(name)
		})
	}

	published, err := writeFile(t.Context(), path, io.Discard, move, func(w io.Writer, _ string) error {
		_, err := w.Write(data)

		return err
	})
	if published != "" || !errors.Is(err, verificationErr) || errors.Is(err, os.ErrExist) {
		t.Fatalf("published path = %q, error = %v", published, err)
	}

	if attempts != 1 {
		t.Fatalf("publication attempted %d times", attempts)
	}

	staged, globErr := filepath.Glob(filepath.Join(dir, "*.partial"))
	if globErr != nil || len(staged) != 1 || !strings.Contains(err.Error(), staged[0]) {
		t.Fatalf("staging files = %v, glob error = %v, publication error = %v", staged, globErr, err)
	}

	for _, name := range []string{staged[0], path} {
		got, err := os.ReadFile(name)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("archive %q differs from collected archive, read error = %v", name, err)
		}
	}
}

func testArchive(t *testing.T) []byte {
	t.Helper()

	var data bytes.Buffer

	const content = "completed archive"

	gz := gzip.NewWriter(&data)
	tw := tar.NewWriter(gz)

	if err := tw.WriteHeader(&tar.Header{Name: "test.txt", Mode: 0o600, Size: int64(len(content))}); err != nil {
		t.Fatal(err)
	}

	if _, err := io.WriteString(tw, content); err != nil {
		t.Fatal(err)
	}

	if err := errors.Join(tw.Close(), gz.Close()); err != nil {
		t.Fatal(err)
	}

	return data.Bytes()
}
