//go:build linux || darwin

package archiveoutput

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

func openOutputPipe(output io.Writer) (*os.File, func() error, error) {
	file, ok := output.(*os.File)
	if !ok {
		return nil, nil, nil
	}

	info, err := file.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("stat archive output: %w", err)
	}

	if info.Mode()&os.ModeNamedPipe == 0 {
		return nil, nil, nil
	}

	fd, err := duplicatePipe(file)
	if err != nil {
		return nil, nil, err
	}

	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return nil, nil, errors.Join(err, unix.Close(fd))
	}

	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, nil, errors.Join(err, unix.Close(fd))
	}

	// NewFile sees O_NONBLOCK and registers the duplicate with the Go poller.
	// Using the duplicate also allows Write to return EPIPE when fd 1 is closed
	// at the reading end, without changing the process-wide SIGPIPE handler.
	pipe := os.NewFile(uintptr(fd), file.Name())
	cleanup := func() error {
		// The duplicate shares file status flags with the original stdout.
		// Restore only the bit changed by this command.
		var restoreErr error
		if flags&unix.O_NONBLOCK == 0 {
			restoreErr = unix.SetNonblock(fd, false)
		}

		return errors.Join(restoreErr, pipe.Close())
	}

	if err := pipe.SetWriteDeadline(time.Time{}); err != nil {
		return nil, nil, errors.Join(err, cleanup())
	}

	return pipe, cleanup, nil
}

func duplicatePipe(file *os.File) (int, error) {
	conn, err := file.SyscallConn()
	if err != nil {
		return -1, fmt.Errorf("access stdout file descriptor: %w", err)
	}

	var (
		duplicate int
		dupErr    error
	)

	err = conn.Control(func(fd uintptr) {
		duplicate, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 3)
	})

	return duplicate, errors.Join(err, dupErr)
}
