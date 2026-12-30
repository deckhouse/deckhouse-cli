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

// Package termview formats plain or styled output for the controller commands.
package termview

// Palette controls only styling. Zero produces plain text.
type Palette uint8

const (
	NoColor Palette = iota
	LimitedColor
	FullColor
)

const (
	Red    = "31"
	Green  = "32"
	Yellow = "33"
	Muted  = "90"
	Accent = "38;5;110"
)

// Paint applies a trusted SGR style to plain text.
func (p Palette) Paint(style, text string) string {
	if p == NoColor || style == "" || text == "" || text == " " {
		return text
	}

	if p == LimitedColor && (style == Muted || style == Accent) {
		style = "2"
	}

	return "\x1b[" + style + "m" + text + "\x1b[0m"
}
