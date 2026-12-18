package licensing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

const (
	title                = "Deckhouse Licensing key"
	effectiveLicenseName = "deckhouse-platform"
)

var (
	effectiveLicenses = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "effectivelicenses"}
	clusterLicenses   = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "clusterlicenses"}
)

// Status returns false when the cluster does not serve the EffectiveLicense resource.
func Status(ctx context.Context, client dynamic.Interface, palette statusstyle.Palette) (statusresult.StatusResult, bool) {
	result := statusresult.StatusResult{Title: title, Summary: statusresult.Summary{Label: "Licensing"}}

	obj, err := client.Resource(effectiveLicenses).Get(ctx, effectiveLicenseName, metav1.GetOptions{})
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

		if details.Name == effectiveLicenseName {
			return licensingNotice(result, palette, "not started yet"), true
		}
	case apierrors.IsForbidden(err):
		result.Unavailable = true
		return licensingNotice(result, palette, "no permission to read effectivelicenses.deckhouse.io"), true
	}

	if err != nil {
		result.Err = licenseReadError("unable to read effective license", err)
		result.Output = render(palette, []row{{"Licensing", palette.Error(result.Err.Error())}})

		return result, true
	}

	var effective effectiveStatus
	if err := decodeStatus(obj, &effective); err != nil {
		result.Err = errors.New("invalid effective license status")
		result.Output = render(palette, []row{{"Licensing", palette.Error(result.Err.Error())}})

		return result, true
	}

	keys, err := collectKeyCounts(ctx, client.Resource(clusterLicenses))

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

func licenseReadError(message string, err error) error {
	var status apierrors.APIStatus
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", message, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", message, context.DeadlineExceeded)
	case errors.As(err, &status) && status.Status().Code != 0:
		return fmt.Errorf("%s (HTTP %d)", message, status.Status().Code)
	default:
		return errors.New(message)
	}
}

func decodeStatus(obj *unstructured.Unstructured, dest any) error {
	// Only decode status. Raw API objects and conversion errors can contain private data.
	status, found, err := unstructured.NestedFieldNoCopy(obj.Object, "status")
	if err != nil {
		return errors.New("cannot read license status field")
	}

	if !found || status == nil {
		return nil
	}

	fields, ok := status.(map[string]any)
	if !ok {
		return errors.New("status is not an object")
	}

	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, dest); err != nil {
		return errors.New("cannot decode license status")
	}

	return nil
}

type condition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Reason string `json:"reason"`
}

func falseCondition(conditions []condition, kind string) (condition, bool) {
	for _, entry := range conditions {
		if entry.Type == kind && entry.Status == "False" {
			return entry, true
		}
	}

	return condition{}, false
}

type keyStatus struct {
	Accepted   *bool       `json:"accepted"`
	Conditions []condition `json:"conditions"`
	Records    []struct {
		Accepted *bool  `json:"accepted"`
		Reason   string `json:"reason"`
	} `json:"records"`
}

type keyCounts struct {
	accepted, rejected, pending, rejectedRecords int
	keyReasons, recordReasons                    map[string]struct{}
}

func collectKeyCounts(ctx context.Context, resource dynamic.ResourceInterface) (keyCounts, error) {
	counts := keyCounts{keyReasons: map[string]struct{}{}, recordReasons: map[string]struct{}{}}

	options := metav1.ListOptions{Limit: 100}
	for {
		page, err := resource.List(ctx, options)
		if err != nil {
			if apierrors.IsForbidden(err) {
				return keyCounts{}, errors.New("no permission to list clusterlicenses.deckhouse.io")
			}

			return keyCounts{}, licenseReadError("unable to list clusterlicenses.deckhouse.io", err)
		}

		for i := range page.Items {
			var key keyStatus
			if err := decodeStatus(&page.Items[i], &key); err != nil {
				return keyCounts{}, errors.New("invalid ClusterLicense status")
			}

			counts.add(key)
		}

		options.Continue = page.GetContinue()
		if options.Continue == "" {
			return counts, nil
		}
	}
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
