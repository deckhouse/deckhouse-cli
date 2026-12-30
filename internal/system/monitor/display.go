/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package monitor

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/muesli/termenv"
	"github.com/rivo/uniseg"
	"golang.org/x/term"

	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

type display struct {
	out    io.Writer
	color  termview.Palette
	size   func() (int, int)
	active bool
}

func newDisplay(out io.Writer) *display {
	d := &display{out: out}

	file, ok := out.(*os.File)
	if !ok || !term.IsTerminal(int(file.Fd())) || os.Getenv("TERM") == "dumb" {
		return d
	}

	d.size = func() (int, int) {
		width, height, _ := term.GetSize(int(file.Fd()))

		return width, height
	}

	if os.Getenv("NO_COLOR") == "" {
		switch termenv.NewOutput(file).Profile {
		case termenv.TrueColor, termenv.ANSI256:
			d.color = termview.FullColor
		case termenv.ANSI:
			d.color = termview.LimitedColor
		}
	}

	return d
}

func (d *display) dimensions() (int, int) {
	if d.size == nil {
		return 0, 0
	}

	return d.size()
}

// Options returns the terminal settings for a one-shot text command.
func Options(out io.Writer) termview.Options {
	d := newDisplay(out)
	width, _ := d.dimensions()

	return termview.Options{Width: width, Color: d.color}
}

func show[T any](d *display, snapshot T, watch bool, render func(T, termview.Options) (string, error)) error {
	width, height := d.dimensions()

	text, err := render(snapshot, termview.Options{Width: width, Color: d.color})
	if err != nil {
		return err
	}

	if !watch {
		return d.write(text)
	}

	return d.refresh(text, width, height)
}

func (d *display) retry(message string, elapsed time.Duration) error {
	width, height := d.dimensions()
	opts := termview.Options{Width: width, Color: d.color}

	if opts.Width <= 0 {
		opts.Width = 100
	}

	var out strings.Builder

	line := opts.Row(&out, "", 0)
	line.Field("", termview.Yellow, "○ ")
	line.Field("", "", message)
	line.Field("   ", termview.Muted, elapsed.Truncate(time.Second).String()+" elapsed")
	out.WriteByte('\n')

	return d.refresh(out.String(), width, height)
}

func (d *display) refresh(text string, width, height int) error {
	if d.size != nil {
		text = watchFrame(text, width, height)

		if !d.active {
			text = "\x1b[?1049h\x1b[?25l" + text
		}
	} else if d.active {
		text = "\n" + text
	}

	d.active = true

	return d.write(text)
}

func (d *display) close() {
	if d.size != nil && d.active {
		_, _ = io.WriteString(d.out, "\x1b[?25h\x1b[?1049l")
	}
}

func (d *display) write(text string) error {
	if _, err := io.WriteString(d.out, text); err != nil {
		return fmt.Errorf("write snapshot: %w", err)
	}

	return nil
}

// Erase each row before writing it. A full-width last character can be
// overwritten by an erase-to-end sequence immediately following it.
func watchFrame(text string, width, height int) string {
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if height > 0 && len(lines) > height {
		shown := height - 1
		footer := fmt.Sprintf("… %d more lines", len(lines)-shown)

		const hint = " (omit --watch to see all)"

		switch {
		case width >= uniseg.StringWidth(footer+hint):
			footer += hint
		case width > 0 && width < uniseg.StringWidth(footer):
			footer = "…"
		}

		lines[shown] = footer
		lines = lines[:height]
	}

	frame := "\x1b[H\x1b[K" + strings.Join(lines, "\r\n\x1b[K")
	if height == 0 || len(lines) < height {
		frame += "\r\n\x1b[J"
	}

	return frame
}

// WriteDump preserves raw controller output and terminates the last line.
func WriteDump(out io.Writer, body []byte) error {
	if len(body) > 0 && body[len(body)-1] != '\n' {
		body = append(body, '\n')
	}

	if _, err := out.Write(body); err != nil {
		return fmt.Errorf("write controller response: %w", err)
	}

	return nil
}
