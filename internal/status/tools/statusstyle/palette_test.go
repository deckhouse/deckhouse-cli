package statusstyle

import (
	"bytes"
	"strings"
	"testing"

	"github.com/muesli/termenv"
)

func TestPalette(t *testing.T) {
	for _, tt := range []struct {
		light                  bool
		blue, frame, secondary string
	}{
		{false, "143;183;207", "104;132;153", "143;166;181"},
		{true, "54;91;115", "104;127;145", "82;107;126"},
	} {
		p := New(termenv.TrueColor, tt.light)
		if got, want := p.Heading("Title"), "\x1b[38;2;"+tt.frame+"m┌\x1b[0m \x1b[38;2;"+tt.blue+";1mTitle\x1b[0m"; got != want {
			t.Errorf("light=%v: got heading %q, want %q", tt.light, got, want)
		}
		if got, want := p.Column("NAME"), "\x1b[38;2;"+tt.blue+"mNAME\x1b[0m"; got != want {
			t.Errorf("light=%v: got column %q, want %q", tt.light, got, want)
		}
		if got, want := p.Secondary("version"), "\x1b[38;2;"+tt.secondary+"mversion\x1b[0m"; got != want {
			t.Errorf("light=%v: got secondary text %q, want %q", tt.light, got, want)
		}
	}
	for _, profile := range []termenv.Profile{termenv.ANSI, termenv.ANSI256} {
		if got := New(profile, false).Heading("Title"); !strings.Contains(got, "\x1b[") || strings.Contains(got, "38;2;") {
			t.Errorf("profile %v did not use its supported palette: %q", profile, got)
		}
	}
	if got := ForOutput(&bytes.Buffer{}).Heading("Title"); got != "┌ Title" {
		t.Errorf("redirected heading contains formatting: %q", got)
	}
}

func TestLightBackground(t *testing.T) {
	for value, want := range map[string]bool{"0;15": true, "15;0": false, "0;231": true, "": false, "fake": false, "0;256": false} {
		if got := lightBackground(value); got != want {
			t.Errorf("lightBackground(%q) = %t, want %t", value, got, want)
		}
	}
}
