package licensing

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/dynamic"

	license "github.com/deckhouse/deckhouse-cli/internal/licensing"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

const title = "Deckhouse Licensing key"

// Status returns false when the cluster does not serve the EffectiveLicense resource.
func Status(ctx context.Context, client dynamic.Interface, palette statusstyle.Palette) (statusresult.StatusResult, bool) {
	result := statusresult.StatusResult{Title: title, Summary: statusresult.Summary{Label: "Licensing"}}

	obj, err := license.GetEffective(ctx, client)
	switch {
	case apierrors.IsNotFound(err):
		var status apierrors.APIStatus
		if !errors.As(err, &status) {
			return statusresult.StatusResult{}, false
		}

		details := status.Status().Details
		if details == nil || details.Name == "" {
			return statusresult.StatusResult{}, false
		}

		if details.Name == license.EffectiveLicenseName {
			return licensingNotice(result, palette, "not started yet"), true
		}
	case apierrors.IsForbidden(err):
		result.Unavailable = true
		return licensingNotice(result, palette, "no permission to read effectivelicenses.deckhouse.io"), true
	}

	if err != nil {
		result.Err = license.APIError("unable to read effective license", err)
		result.Output = render(palette, []row{{"Licensing", palette.Error(result.Err.Error())}})

		return result, true
	}

	var effective effectiveStatus
	if err := license.DecodeStatus(obj, &effective); err != nil {
		result.Err = errors.New("invalid effective license status")
		result.Output = render(palette, []row{{"Licensing", palette.Error(result.Err.Error())}})

		return result, true
	}

	keys := keyCounts{keyReasons: map[string]struct{}{}, recordReasons: map[string]struct{}{}}
	err = license.VisitKeys(ctx, client.Resource(license.ClusterLicenses), func(_ string, key license.KeyStatus) { keys.add(key) })

	var keySummary string
	if err != nil {
		keySummary = palette.Warn("unavailable: " + err.Error())
	} else {
		keySummary = keys.String()
	}

	result.Summary = effective.summary()
	result.Output = render(palette, effective.rows(keySummary, time.Now(), palette))

	return result, true
}

func licensingNotice(result statusresult.StatusResult, palette statusstyle.Palette, message string) statusresult.StatusResult {
	result.Summary.State = statusresult.SummaryInfo
	result.Summary.Text = message
	result.Output = render(palette, []row{{"Licensing", message}})

	return result
}

type condition = license.Condition
type keyStatus = license.KeyStatus

func falseCondition(conditions []condition, kind string) (condition, bool) {
	for _, entry := range conditions {
		if entry.Type == kind && entry.Status == "False" {
			return entry, true
		}
	}

	return condition{}, false
}

type keyCounts struct {
	accepted, rejected, pending, rejectedRecords int
	keyReasons, recordReasons                    map[string]struct{}
}

func (counts *keyCounts) add(key keyStatus) {
	switch {
	case key.Accepted == nil:
		counts.pending++
	case *key.Accepted:
		counts.accepted++
	default:
		counts.rejected++
		if entry, ok := falseCondition(key.Conditions, "Valid"); ok && isCode(entry.Reason) {
			counts.keyReasons[entry.Reason] = struct{}{}
		}
	}

	for _, record := range key.Records {
		if record.Accepted == nil || *record.Accepted {
			continue
		}
		// Match the Deckhouse licensing controller's benign record rejections.
		switch record.Reason {
		case "UnsupportedType", "Renewed", "Superseded", "Expired", "NotYetValid":
			continue
		}

		counts.rejectedRecords++
		if isCode(record.Reason) {
			counts.recordReasons[record.Reason] = struct{}{}
		}
	}
}

func (counts keyCounts) String() string {
	total := counts.accepted + counts.rejected + counts.pending
	if total == 0 {
		return "none installed"
	}

	var parts []string
	if counts.accepted != 0 {
		parts = append(parts, quantity(int64(counts.accepted), "accepted key"))
	}

	if counts.rejected != 0 {
		parts = append(parts, quantity(int64(counts.rejected), "rejected key")+formatReasons(counts.keyReasons))
	}

	if counts.pending != 0 {
		parts = append(parts, quantity(int64(counts.pending), "key")+" pending validation")
	}

	text := strings.Join(parts, ", ")
	if len(parts) > 1 {
		text = quantity(int64(total), "key") + " total: " + text
	}

	if counts.rejectedRecords != 0 {
		text += "; " + quantity(int64(counts.rejectedRecords), "rejected record") + formatReasons(counts.recordReasons)
	}

	return text
}

func formatReasons(reasons map[string]struct{}) string {
	if len(reasons) == 0 {
		return ""
	}

	codes := make([]string, 0, len(reasons))
	for reason := range reasons {
		codes = append(codes, reason)
	}

	slices.Sort(codes)

	return " (" + strings.Join(codes, ", ") + ")"
}
