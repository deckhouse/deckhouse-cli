package debugtar

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"slices"
	"strings"
)

// command is one entry of a debug archive: the shell command executed inside
// the Deckhouse pod and the archive file its output lands in. The tables of
// such entries live in debugcommands.go and virtualization.go.
type command struct {
	Cmd  string
	Args []string
	File string

	// Fallback replaces a failed v2 entry with the corresponding legacy data.
	Fallback *command

	// RequiredModule gates the command on a module being Ready.
	// The command runs only when the name of some Ready module starts
	// with this string, so "cloud-provider" matches cloud-provider-aws. An empty
	// string means always run.
	//
	// Together with the {module-name} placeholder it also means "once per
	// matching module": when RequiredModule is set and File or any Args element
	// contains the placeholder (see needsModuleExpansion), the command is
	// duplicated for every matching Ready module, with the placeholder
	// substituted in both File and Args. Put the placeholder in File whenever it
	// appears in Args — copies that differ only in Args all end up under the same
	// archive entry name, and only the last one survives extraction.
	//
	// Leaving RequiredModule empty while the placeholder is present means it is
	// never resolved and stays literal in the output.
	//
	// When the module list cannot be fetched at all, gating is impossible and
	// the fallback differs by shape: commands without the placeholder run anyway
	// (they either produce data or an empty file), commands with it are skipped,
	// since their archive entry name cannot be resolved.
	RequiredModule string
}

// needsModuleExpansion reports whether cmd must be duplicated once per active
// module matching RequiredModule (with {module-name} substituted into File
// and Args), rather than run once as-is.
func needsModuleExpansion(cmd command) bool {
	if strings.Contains(cmd.File, "{module-name}") {
		return true
	}

	return slices.ContainsFunc(cmd.Args, func(arg string) bool {
		return strings.Contains(arg, "{module-name}")
	})
}

func replaceModuleName(args []string, moduleName string) []string {
	expanded := make([]string, len(args))
	for i, arg := range args {
		expanded[i] = strings.ReplaceAll(arg, "{module-name}", moduleName)
	}

	return expanded
}

// writeToTar stores the concatenation of chunks as one archive entry. Taking
// the content in pieces is what keeps a prefix (the "Defaulted container"
// notice) from being prepended by copying: a tar entry needs its size up front,
// but not its bytes in one slice, and the collected output can be hundreds of
// megabytes.
func (c *command) writeToTar(tarWriter *tar.Writer, chunks ...[]byte) error {
	var size int64

	readers := make([]io.Reader, 0, len(chunks))
	for _, chunk := range chunks {
		size += int64(len(chunk))
		readers = append(readers, bytes.NewReader(chunk))
	}

	return writeTarEntry(tarWriter, c.File, size, io.MultiReader(readers...))
}

func writeTarEntry(tw *tar.Writer, name string, size int64, source io.Reader) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: size}); err != nil {
		return fmt.Errorf("write tar header: %w", err)
	}

	n, err := io.Copy(tw, source)
	if err != nil {
		return fmt.Errorf("copy tar entry: %w", err)
	}

	if n != size {
		return io.ErrUnexpectedEOF
	}

	return nil
}
