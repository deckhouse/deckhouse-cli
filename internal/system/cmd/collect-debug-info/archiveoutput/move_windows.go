package archiveoutput

import (
	"fmt"

	"golang.org/x/sys/windows"
)

func moveExclusive(source, destination string) (bool, error) {
	from, err := windows.UTF16PtrFromString(source)
	if err != nil {
		return false, fmt.Errorf("encode archive staging path: %w", err)
	}

	to, err := windows.UTF16PtrFromString(destination)
	if err != nil {
		return false, fmt.Errorf("encode archive destination path: %w", err)
	}

	if err := windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH); err != nil {
		return false, fmt.Errorf("move archive without replacing destination: %w", err)
	}

	return false, nil
}
