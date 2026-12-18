package status

import (
	"fmt"
	"io"
	"strings"

	"github.com/mattn/go-runewidth"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

const summaryError statusresult.SummaryState = "ERROR"

func writeClusterSummary(out io.Writer, results []statusresult.StatusResult, palette statusstyle.Palette) int {
	rows := make([]statusresult.Summary, 0, len(results))
	collected, labelWidth := 0, 0

	for _, result := range results {
		row := result.Summary
		if result.Err != nil {
			row.State = summaryError
			if row.Text == "" {
				row.Text = "Collection failed"
			}
		} else if !result.Unavailable {
			collected++
		}

		if row.Text == "" {
			continue
		}

		if row.Label == "" {
			row.Label = result.Title
		}

		labelWidth = max(labelWidth, runewidth.StringWidth(row.Label))
		rows = append(rows, row)
	}

	fmt.Fprintln(out, palette.Heading("Cluster Summary:"))
	fmt.Fprintf(out, "%s %s\n", palette.Frame(summaryBranch(len(rows) == 0)), palette.Secondary(fmt.Sprintf("Collected %d of %d sections", collected, len(results))))

	printed := 0

	for _, state := range []statusresult.SummaryState{summaryError, statusresult.SummaryWarn, statusresult.SummaryInfo, statusresult.SummaryOK, statusresult.SummaryEmpty, ""} {
		for _, row := range rows {
			if row.State != state {
				continue
			}

			printed++
			mark := summaryMark(state)
			fmt.Fprintf(out, "%s %s%s %s   %s\n", palette.Frame(summaryBranch(printed == len(rows))),
				colorSummaryMark(mark, row, palette), strings.Repeat(" ", len("[ERROR]")-len(mark)),
				runewidth.FillRight(row.Label, labelWidth), row.Text)
		}
	}

	fmt.Fprintln(out)

	return collected
}

func summaryBranch(last bool) string {
	if last {
		return "└"
	}

	return "├"
}

func summaryMark(state statusresult.SummaryState) string {
	if state == "" {
		return ""
	}

	return "[" + string(state) + "]"
}

func colorSummaryMark(mark string, row statusresult.Summary, palette statusstyle.Palette) string {
	switch row.State {
	case summaryError:
		return palette.Error(mark)
	case statusresult.SummaryWarn:
		switch row.WarningTone {
		case statusresult.WarningYellow:
			return palette.Yellow(mark)
		case statusresult.WarningRed:
			return palette.Error(mark)
		}

		return palette.Warn(mark)
	case statusresult.SummaryInfo:
		return palette.Column(mark)
	case statusresult.SummaryOK:
		return palette.OK(mark)
	default:
		return mark
	}
}
