package archiveoutput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/term"
)

// Flags holds the collection limits shared by the debug archive commands.
type Flags struct {
	CommandTimeout  time.Duration
	RequestInterval time.Duration
}

// Bind registers the shared archive flags on cmd.
func (f *Flags) Bind(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.DurationVar(&f.CommandTimeout, "command-timeout", 2*time.Minute, "Timeout for each cluster lookup and diagnostic command")
	flags.DurationVar(&f.RequestInterval, "request-interval", 0, "Pause between diagnostic commands (e.g. 200ms, 1s); zero disables the pause")
}

// Run saves a debug archive locally when stdout is a terminal and streams it otherwise.
func (f Flags) Run(cmd *cobra.Command, prefix string, collect func(io.Writer, io.Writer, string) error) error {
	return f.run(cmd, prefix, isTerminal(cmd.OutOrStdout()), collect)
}

func isTerminal(output io.Writer) bool {
	file, ok := output.(*os.File)
	if !ok {
		return false
	}

	conn, err := file.SyscallConn()
	if err != nil {
		return false
	}

	var terminal bool

	err = conn.Control(func(fd uintptr) { terminal = term.IsTerminal(int(fd)) })

	return err == nil && terminal
}

func (f Flags) run(cmd *cobra.Command, prefix string, terminal bool, collect func(io.Writer, io.Writer, string) error) error {
	if f.CommandTimeout <= 0 {
		return errors.New("--command-timeout must be positive")
	}

	if f.RequestInterval < 0 {
		return errors.New("--request-interval must be non-negative")
	}

	ctx := cmd.Context()
	if err := ctx.Err(); err != nil {
		return err
	}

	diagnostics := cmd.ErrOrStderr()
	if !terminal {
		err := streamArchive(ctx, cmd.OutOrStdout(), func(out io.Writer) error {
			return collect(out, diagnostics, "")
		})
		if err != nil {
			return err
		}

		fmt.Fprintln(diagnostics, "Debug archive collection completed.")

		return nil
	}

	path := prefix + time.Now().Format("2006_01_02-15-04") + ".tar.gz"

	finalPath, err := writeFile(ctx, path, diagnostics, moveExclusive, func(out io.Writer, dir string) error {
		return collect(out, diagnostics, dir)
	})
	if err != nil {
		return err
	}

	fmt.Fprintf(diagnostics, "Debug archive saved to %s\n", finalPath)

	return nil
}

type archiveMover func(source, destination string) (bool, error)

func writeFile(ctx context.Context, path string, diagnostics io.Writer, move archiveMover, collect func(io.Writer, string) error) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve archive path: %w", err)
	}

	dir := filepath.Dir(path)

	staged, err := os.CreateTemp(dir, ".deckhouse-debug-*.partial")
	if err != nil {
		return "", fmt.Errorf("create temporary archive for %q: %w", path, err)
	}

	err = collect(staged, dir)
	if err == nil {
		err = ctx.Err()
	}

	if err == nil {
		err = staged.Sync()
		if err != nil {
			err = fmt.Errorf("sync temporary archive %q: %w", staged.Name(), err)
		}
	}

	if closeErr := staged.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close temporary archive %q: %w", staged.Name(), closeErr))
	}

	stagedPath := staged.Name()
	if err != nil {
		return "", errors.Join(err, removeStagedArchive(stagedPath))
	}

	published, err := publish(ctx, stagedPath, path, move)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return "", errors.Join(err, removeStagedArchive(stagedPath))
	}

	if err != nil {
		return "", fmt.Errorf("%w (completed archive retained at %q)", err, stagedPath)
	}

	if published.linked {
		if err := removeStagedArchive(stagedPath); err != nil {
			fmt.Fprintf(diagnostics, "Warning: %v\n", err)
		}
	}

	return published.path, nil
}

func removeStagedArchive(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove temporary archive %q: %w", path, err)
	}

	return nil
}

type archivePublication struct {
	path   string
	linked bool
}

func publish(ctx context.Context, staged, path string, move archiveMover) (archivePublication, error) {
	candidate := path

	for suffix := 2; ; suffix++ {
		if err := ctx.Err(); err != nil {
			return archivePublication{}, err
		}

		linked, err := move(staged, candidate)
		if err == nil {
			return archivePublication{path: candidate, linked: linked}, nil
		}

		if !errors.Is(err, os.ErrExist) {
			return archivePublication{}, fmt.Errorf("publish archive %q: %w", candidate, err)
		}

		candidate = fmt.Sprintf("%s-%d.tar.gz", strings.TrimSuffix(path, ".tar.gz"), suffix)
	}
}
