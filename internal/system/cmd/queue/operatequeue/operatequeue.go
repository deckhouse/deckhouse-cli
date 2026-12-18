package operatequeue

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muesli/termenv"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/deckhousequeue"
)

// fetchFunc returns the current dump of the queue selected on the command line.
type fetchFunc func(ctx context.Context) (string, error)

// OperateQueue prints the queue dump at path once, or redraws it every second in watch mode.
// By default the dump is fetched by running curl against the debug API Unix socket in the leader pod.
// With overHTTP, the request goes through a pods/portforward tunnel.
func OperateQueue(ctx context.Context, config *rest.Config, kubeCl *kubernetes.Clientset, path string, watch, overHTTP bool) error {
	fetch := func(ctx context.Context) (string, error) {
		return deckhousequeue.FetchViaExec(ctx, config, kubeCl, path)
	}

	if overHTTP {
		// Report a protected controller API before entering the watch screen.
		if watch {
			if err := requireTunnelSupport(kubeCl); err != nil {
				return err
			}
		}

		tunnel := newDebugTunnel(config, kubeCl)
		defer tunnel.Close()

		fetch = func(ctx context.Context) (string, error) {
			return tunnel.Get(ctx, path)
		}
	}

	if !watch {
		return executeQueueCommand(ctx, fetch)
	}

	return watchQueueCommand(ctx, fetch)
}

func executeQueueCommand(ctx context.Context, fetch fetchFunc) error {
	out, err := fetch(ctx)
	if err != nil {
		return err
	}

	fmt.Printf("%s\n", out)

	return nil
}

func watchQueueCommand(ctx context.Context, fetch fetchFunc) error {
	// Cancelling the context on a signal also aborts a fetch that is still in flight.
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	output := termenv.DefaultOutput()
	output.AltScreen()
	output.HideCursor()

	defer func() {
		output.ShowCursor()
		output.ExitAltScreen()
	}()

	// Render frames into a single buffer and write them in one syscall so the
	// terminal never has a chance to display a half-cleared screen. The
	// "cursor home, write, clear to end of screen" pattern overwrites the
	// previous frame in place instead of wiping it first, which is what was
	// causing the visible blinking.
	render := func() {
		body, fetchErr := fetch(ctx)

		var content bytes.Buffer
		fmt.Fprintf(&content, "Watching queue - %s (press Ctrl+C to stop)\n\n", time.Now().Format("15:04:05"))

		if fetchErr != nil {
			fmt.Fprintf(&content, "Error fetching queue: %v\n", fetchErr)
		} else {
			content.WriteString(body)

			if content.Len() == 0 || content.Bytes()[content.Len()-1] != '\n' {
				content.WriteByte('\n')
			}
		}

		var frame bytes.Buffer
		// Move cursor to the top-left corner.
		frame.WriteString("\x1b[H")
		// Overwrite the previous frame in place. Because a new line may be
		// shorter than the line it replaces, erase to the end of each line
		// (\x1b[K) before the newline; otherwise the tail of the previous,
		// longer line stays on screen and produces garbled, overlapping text.
		lines := bytes.Split(content.Bytes(), []byte("\n"))
		for i, line := range lines {
			frame.Write(line)
			frame.WriteString("\x1b[K")

			if i < len(lines)-1 {
				frame.WriteByte('\n')
			}
		}
		// Erase everything from the cursor to the end of the screen so that
		// leftover lines from a longer previous frame are cleaned up.
		frame.WriteString("\x1b[J")

		_, _ = os.Stdout.Write(frame.Bytes())
	}

	render()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			render()
		}
	}
}
