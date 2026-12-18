//go:build !linux && !darwin

package archiveoutput

import (
	"io"
	"os"
)

func openOutputPipe(io.Writer) (*os.File, func() error, error) {
	return nil, nil, nil
}
