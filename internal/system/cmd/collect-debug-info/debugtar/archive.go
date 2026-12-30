package debugtar

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/utils/exec"

	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

const (
	archiveDiagnosticsFile = "archive-diagnostics.txt"
	collectionReportIntro  = "This report contains errors, warnings, and informational messages from debug archive collection. If you see critical errors, contact the debug archive developers.\n\n"
	reportStderrLimit      = 2 << 10
)

// Options supplies the archive destination and collection limits.
type Options struct {
	Output          io.Writer
	Diagnostics     io.Writer
	TempDir         string
	CommandTimeout  time.Duration
	RequestInterval time.Duration
}

type commandFailure struct {
	file           string
	command        string
	err            error
	timedOut       bool
	timeout        time.Duration
	kept           int64
	stderr         string
	emptySelection bool
}

type collector func(context.Context, []string, io.Writer, io.Writer) error

func deckhousePod(ctx context.Context, kubeCl kubernetes.Interface, timeout time.Duration) (*corev1.Pod, error) {
	lookupCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	pod, err := utilk8s.GetDeckhouseLeaderPodContext(lookupCtx, kubeCl)
	if err != nil {
		return nil, fmt.Errorf("failed to get Deckhouse pod: %w", err)
	}

	return pod, nil
}

func deckhouseCollector(config *rest.Config, kubeCl kubernetes.Interface, pod string) collector {
	return func(ctx context.Context, args []string, stdout, stderr io.Writer) error {
		executor, err := utilk8s.ExecInPod(config, kubeCl, args, pod, "d8-system", "deckhouse")
		if err != nil {
			return fmt.Errorf("prepare pod exec: %w", err)
		}

		return executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: stdout, Stderr: stderr})
	}
}

func writeArchive(ctx context.Context, opts Options, collect collector, commands []command, initialReport string) error {
	if err := validateCommands(commands); err != nil {
		return err
	}

	buffered := bufio.NewWriterSize(opts.Output, 256<<10)
	gzipWriter := gzip.NewWriter(buffered)
	tarWriter := tar.NewWriter(gzipWriter)

	failures, err := runCommands(ctx, opts, collect, tarWriter, commands)
	if err != nil {
		return err
	}

	if initialReport != "" || len(failures) > 0 {
		report := command{File: archiveDiagnosticsFile}
		if err := report.writeToTar(tarWriter, []byte(collectionReportIntro), []byte(initialReport), formatCollectionErrors(failures)); err != nil {
			return fmt.Errorf("write %s: %w", report.File, err)
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := tarWriter.Close(); err != nil {
		return fmt.Errorf("finalize tar archive: %w", err)
	}

	if err := gzipWriter.Close(); err != nil {
		return fmt.Errorf("finalize gzip stream: %w", err)
	}

	if err := buffered.Flush(); err != nil {
		return fmt.Errorf("flush debug archive: %w", err)
	}

	return ctx.Err()
}

// validateCommands rejects a command list that cannot produce a well-formed
// archive, before a single command runs: a duplicate entry name means only the
// last copy survives extraction, and an unresolved {module-name} placeholder
// means the entry is stored under a template name nobody can use. Both are
// mistakes in the command tables rather than cluster conditions, and both are
// far cheaper to report up front than after several minutes of collection.
//
// It sits here because runCommands is the only writer of archive entries, so
// this covers the cluster-wide table and the virtualization one alike -- the
// latter never passes through filterAndExpandCommands.
func validateCommands(commands []command) error {
	seen := make(map[string]bool, len(commands))

	for _, cmd := range commands {
		if strings.Contains(cmd.File, "{module-name}") {
			return fmt.Errorf("unresolved {module-name} placeholder in archive entry %q", cmd.File)
		}

		if cmd.File == archiveDiagnosticsFile {
			return fmt.Errorf("archive entry %q is reserved for the collection error report", cmd.File)
		}

		if seen[cmd.File] {
			return fmt.Errorf("duplicate archive entry %q: only the last copy would survive extraction", cmd.File)
		}

		seen[cmd.File] = true
	}

	return nil
}

func runCommands(ctx context.Context, opts Options, collect collector, tarWriter *tar.Writer, commands []command) ([]commandFailure, error) {
	var failures []commandFailure

	for index, cmd := range commands {
		if index > 0 && opts.RequestInterval > 0 {
			if err := waitInterval(ctx, opts.RequestInterval); err != nil {
				return nil, err
			}
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		failure, err := collectEntry(ctx, opts, collect, tarWriter, cmd)
		if err != nil {
			return nil, fmt.Errorf("collect archive entry %s: %w", cmd.File, err)
		}

		if failure.err != nil || failure.stderr != "" {
			failures = append(failures, failure)
		}
	}

	return failures, nil
}

func waitInterval(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func collectEntry(ctx context.Context, opts Options, collect collector, tw *tar.Writer, cmd command) (commandFailure, error) {
	args := append([]string{cmd.Cmd}, cmd.Args...)
	cmdCtx, cancel := context.WithTimeout(ctx, opts.CommandTimeout)
	stdout := &entryOutput{dir: opts.TempDir, cancel: cancel}
	stderr := &entryStderr{}
	streamErr := collect(cmdCtx, args, stdout, stderr)

	cancel()

	notice, diagnostic := stderr.seal()

	if streamErr != nil && cmd.Fallback != nil && ctx.Err() == nil {
		// Discard any partial v2 output before writing a single legacy entry.
		if err := stdout.cleanup(); err != nil {
			return commandFailure{}, err
		}

		fmt.Fprintf(opts.Diagnostics, "%s: Module v2 unavailable, trying legacy resources.\n", cmd.File)

		failure, err := collectEntry(ctx, opts, collect, tw, *cmd.Fallback)
		if failure.err != nil {
			failure.err = fmt.Errorf("Module v2: %w; legacy API: %w", streamErr, failure.err)
		}

		return failure, err
	}

	err := stdout.writeEntry(ctx, tw, cmd.File, notice)
	if cleanupErr := stdout.cleanup(); cleanupErr != nil {
		if err == nil {
			err = ctx.Err()
		}

		if err == nil {
			fmt.Fprintf(opts.Diagnostics, "Warning: %v\n", cleanupErr)
		} else {
			err = errors.Join(err, cleanupErr)
		}
	}

	return commandFailure{
		file: cmd.File, command: strings.Join(args, " "), err: streamErr,
		timedOut: errors.Is(streamErr, context.DeadlineExceeded), timeout: opts.CommandTimeout,
		kept: stdout.size, stderr: diagnostic,
		emptySelection: streamErr == nil && isEmptyLogSelection(cmd, diagnostic),
	}, err
}

func isEmptyLogSelection(cmd command, stderr string) bool {
	if cmd.Cmd != "kubectl" || !slices.Contains(cmd.Args, "logs") {
		return false
	}

	namespace, ok := strings.CutPrefix(stderr, "No resources found in ")
	if !ok {
		return false
	}

	namespace, ok = strings.CutSuffix(namespace, " namespace.")
	if !ok || len(validation.IsDNS1123Label(namespace)) != 0 {
		return false
	}

	return slices.ContainsFunc(cmd.Args, func(arg string) bool {
		return arg == "-l" || arg == "--selector" || strings.HasPrefix(arg, "-l=") || strings.HasPrefix(arg, "--selector=")
	})
}

func formatCollectionErrors(failures []commandFailure) []byte {
	var report strings.Builder

	for _, failure := range failures {
		switch {
		case failure.timedOut:
			fmt.Fprintf(&report, "%s: TIMED OUT after %s, %d bytes kept\n", failure.file, failure.timeout, failure.kept)
		case isLicensingUnavailable(failure):
			fmt.Fprintf(&report, "[INFO] %s: licensing API is unavailable in this cluster, %d bytes kept\n", failure.file, failure.kept)
		case failure.err != nil:
			fmt.Fprintf(&report, "%s: %v, %d bytes kept\n", failure.file, failure.err, failure.kept)
		case failure.emptySelection:
			fmt.Fprintf(&report, "[INFO] %s: no pods matched the selector (exit status 0), %d bytes kept\n", failure.file, failure.kept)
		default:
			fmt.Fprintf(&report, "%s: stderr diagnostics (exit status 0), %d bytes kept\n", failure.file, failure.kept)
		}

		fmt.Fprintf(&report, "  command: %s\n", failure.command)

		if failure.stderr != "" {
			fmt.Fprintf(&report, "  stderr: %s\n", truncateForReport(failure.stderr))
		}

		report.WriteString("\n")
	}

	return []byte(report.String())
}

func isLicensingUnavailable(failure commandFailure) bool {
	if failure.file != licensingArchiveFile {
		return false
	}

	switch failure.stderr {
	case `error: the server doesn't have a resource type "effectivelicenses"`,
		`error: the server doesn't have a resource type "effectivelicenses.deckhouse.io"`:
		var exitErr exec.ExitError

		return errors.As(failure.err, &exitErr) && exitErr.ExitStatus() == 1
	default:
		return false
	}
}

func truncateForReport(s string) string {
	if len(s) <= reportStderrLimit {
		return s
	}

	return s[:reportStderrLimit] + "... (truncated)"
}
