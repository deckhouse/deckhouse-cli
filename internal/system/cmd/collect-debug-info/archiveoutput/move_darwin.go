package archiveoutput

import (
	"fmt"

	"golang.org/x/sys/unix"
)

func moveExclusive(source, destination string) (bool, error) {
	if err := unix.RenameatxNp(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_EXCL); err != nil {
		return false, fmt.Errorf("rename archive without replacing destination: %w", err)
	}

	return false, nil
}
