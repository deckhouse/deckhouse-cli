package statusstyle

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/muesli/termenv"
	"golang.org/x/term"
)

// Palette contains the styles used in a status report. Its zero value renders plain text.
type Palette struct {
	title, column, frame, secondary, warn, yellow, success, failure termenv.Style
}

// ForOutput selects the palette without querying the terminal over stdout.
func ForOutput(out io.Writer) Palette {
	file, ok := out.(*os.File)
	if !ok || !term.IsTerminal(int(file.Fd())) || os.Getenv("NO_COLOR") != "" || os.Getenv("TERM") == "dumb" {
		return Palette{}
	}

	return New(termenv.NewOutput(file).Profile, lightBackground(os.Getenv("COLORFGBG")))
}

func lightBackground(value string) bool {
	index, err := strconv.Atoi(value[strings.LastIndexByte(value, ';')+1:])
	if err != nil || index < 0 || index > 255 {
		return false
	}

	_, _, lightness := termenv.ConvertToRGB(termenv.ANSI256.Color(strconv.Itoa(index))).Hsl()

	return lightness >= 0.5
}

// New uses the closest colors supported by profile.
func New(profile termenv.Profile, light bool) Palette {
	blue, frame, secondary, orange := rgbColor(0x8FB7CF), rgbColor(0x688499), rgbColor(0x8FA6B5), rgbColor(0xD78D4C)
	if light {
		blue, frame, secondary, orange = 0x365B73, 0x687F91, 0x526B7E, 0x9A4D10
	}

	style := profile.String()
	column := style.Foreground(blue.forProfile(profile))

	return Palette{
		title: column.Bold(), column: column, frame: style.Foreground(frame.forProfile(profile)),
		secondary: style.Foreground(secondary.forProfile(profile)), warn: style.Foreground(orange.forProfile(profile)),
		yellow:  style.Foreground(profile.Color("3")),
		success: style.Foreground(profile.Color("2")), failure: style.Foreground(profile.Color("1")),
	}
}

// rgbColor preserves exact channel values when producing 24-bit sequences.
type rgbColor uint32

func (c rgbColor) forProfile(profile termenv.Profile) termenv.Color {
	if profile == termenv.TrueColor {
		return c
	}

	return profile.Color(fmt.Sprintf("#%06x", uint32(c)))
}

func (c rgbColor) Sequence(background bool) string {
	prefix := 38
	if background {
		prefix = 48
	}

	return fmt.Sprintf("%d;2;%d;%d;%d", prefix, uint8(c>>16), uint8(c>>8), uint8(c))
}

func (p Palette) Heading(text string) string   { return p.Frame("┌") + " " + p.Title(text) }
func (p Palette) Title(text string) string     { return p.title.Styled(text) }
func (p Palette) Column(text string) string    { return p.column.Styled(text) }
func (p Palette) Frame(text string) string     { return p.frame.Styled(text) }
func (p Palette) Secondary(text string) string { return p.secondary.Styled(text) }
func (p Palette) Warn(text string) string      { return p.warn.Styled(text) }
func (p Palette) OK(text string) string        { return p.success.Styled(text) }
func (p Palette) Error(text string) string     { return p.failure.Styled(text) }
func (p Palette) Yellow(text string) string    { return p.yellow.Styled(text) }
