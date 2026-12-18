//go:build !linux && !darwin && !windows

package archiveoutput

import "errors"

func moveExclusive(_, _ string) (bool, error) {
	return false, errors.ErrUnsupported
}
