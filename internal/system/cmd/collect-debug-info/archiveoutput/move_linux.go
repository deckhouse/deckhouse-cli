package archiveoutput

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func moveExclusive(source, destination string) (bool, error) {
	return renameOrLink(source, destination, renameNoReplace, os.Lstat)
}

func renameNoReplace(source, destination string) error {
	if err := unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_NOREPLACE); err != nil {
		return fmt.Errorf("rename archive without replacing destination: %w", err)
	}

	return nil
}

// renameOrLink reports whether publication left a staging name to remove.
func renameOrLink(source, destination string, rename func(string, string) error, lstat func(string) (os.FileInfo, error)) (bool, error) {
	err := rename(source, destination)
	if !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.EOPNOTSUPP) && !errors.Is(err, unix.ENOSYS) {
		return false, err
	}

	linkErr := os.Link(source, destination)
	if linkErr == nil {
		return true, nil
	}

	linkErr = fmt.Errorf("link archive after exclusive rename failed (%v): %w", err, linkErr)

	return checkLinkPublication(source, destination, linkErr, lstat)
}

func checkLinkPublication(source, destination string, linkErr error, lstat func(string) (os.FileInfo, error)) (bool, error) {
	same, checkErr := sameArchiveFile(source, destination, lstat)
	if checkErr != nil && errors.Is(linkErr, os.ErrExist) {
		// An unverified EEXIST must not trigger publication under another name.
		return false, fmt.Errorf("verify archive publication after %v: %w", linkErr, checkErr)
	}

	if same {
		return true, nil
	}

	return false, linkErr
}

// An NFS server can create the link even when the caller receives an error.
// Check the names themselves so a symlink is never mistaken for a publication.
func sameArchiveFile(source, destination string, lstat func(string) (os.FileInfo, error)) (bool, error) {
	staged, err := lstat(source)
	if err != nil {
		return false, err
	}

	final, err := lstat(destination)
	if err != nil {
		return false, err
	}

	return os.SameFile(staged, final), nil
}
