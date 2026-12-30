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

package termview

import (
	"regexp"
	"strings"
	"unicode"

	"github.com/rivo/uniseg"
)

// Only the renderer may add terminal control sequences.
var escapes = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)

// Plain strips terminal controls from one field received from the controller.
func Plain(text string) string {
	text = escapes.ReplaceAllString(text, "")

	return strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) || r == '\u2028' || r == '\u2029' {
			return ' '
		}

		return r
	}, text))
}

// SplitLine prefers words, then parts of a path or name, and never divides a grapheme cluster.
// Scan only the current line so long unbroken diagnostics stay linear in size.
func SplitLine(text string, width int) (string, string) {
	var space, boundary, used int

	g := uniseg.NewGraphemes(text)
	for g.Next() {
		start, end := g.Positions()
		if g.Str() == " " && start > 1 {
			space = start
		}

		if used+g.Width() > width && start > 0 {
			cut := start
			if space > 0 {
				cut = space
			} else if boundary > 0 {
				cut = boundary
			}

			return text[:cut], strings.TrimLeft(text[cut:], " ")
		}

		switch g.Str() {
		case "-":
			boundary = end
		case "/", "_":
			if used > 0 {
				boundary = end
			}
		}

		used += g.Width()
	}

	return text, ""
}

// Options describe the available terminal columns and color support.
type Options struct {
	Width int
	Color Palette
}

// Row wraps fields without breaking grapheme clusters or the tree's vertical guides.
type Row struct {
	Options
	out  *strings.Builder
	pad  string
	used int
}

// Row starts after used columns. Wrapped lines start with pad.
func (o Options) Row(out *strings.Builder, pad string, used int) Row {
	return Row{Options: o, out: out, pad: pad, used: used}
}

func (l *Row) newline() {
	l.out.WriteString("\n" + l.Color.Paint(Muted, l.pad))
	l.used = uniseg.StringWidth(l.pad)
}

// Field starts on a new line if it cannot fit beside the preceding field.
func (l *Row) Field(separator, style, text string) {
	if text == "" {
		return
	}

	if separator != "" {
		gap := uniseg.StringWidth(separator)
		if l.used+gap+uniseg.StringWidth(text) > l.Width {
			l.newline()
		} else {
			l.out.WriteString(l.Color.Paint(Muted, separator))
			l.used += gap
		}
	}

	for text != "" {
		part, rest := SplitLine(text, l.Width-l.used)
		l.out.WriteString(l.Color.Paint(style, part))
		l.used += uniseg.StringWidth(part)

		text = rest
		if rest != "" {
			l.newline()
		}
	}
}

// Diagnostic keeps all error lines under the task that produced them.
func (o Options) Diagnostic(out *strings.Builder, pad, message string) {
	for line := range strings.SplitSeq(message, "\n") {
		line = Plain(line)
		bullet := strings.HasPrefix(line, "* ") || strings.HasPrefix(line, "- ")
		indent := pad

		for line != "" {
			part, rest := SplitLine(line, o.Width-uniseg.StringWidth(indent))
			out.WriteString(o.Color.Paint(Muted, indent) + o.Color.Paint(Red, part) + "\n")

			line = rest

			if bullet {
				indent = pad + "  "
			}
		}
	}
}
