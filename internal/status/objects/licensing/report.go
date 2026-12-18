package licensing

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

const dateTimeLayout = "2006-01-02 15:04"

var codePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

func isCode(value string) bool { return codePattern.MatchString(value) }

type effectiveStatus struct {
	Compliance struct {
		State  string `json:"state"`
		Reason string `json:"reason"`
		Since  string `json:"since"`
	} `json:"compliance"`
	Licensed    *bool               `json:"licensed"`
	Key         *effectiveKey       `json:"key"`
	Consumption *clusterConsumption `json:"consumption"`
	Nodes       []struct {
		VCPU int64 `json:"vCPU"`
	} `json:"nodes"`
	Allocation struct {
		Servers    metricAllocation `json:"servers"`
		VCPU       metricAllocation `json:"vCPU"`
		Cores      metricAllocation `json:"cores"`
		Unlicensed struct {
			Nodes int64 `json:"nodes"`
			VCPU  int64 `json:"vCPU"`
		} `json:"unlicensed"`
	} `json:"allocation"`
	UncoveredSince  string       `json:"uncoveredSince"`
	OverLimitSince  string       `json:"overLimitSince"`
	OverLimitEndsAt string       `json:"overLimitEndsAt"`
	Conditions      []condition  `json:"conditions"`
	AutoRenewal     *autoRenewal `json:"autoRenewal"`
}

type clusterConsumption struct {
	Servers   int64  `json:"servers"`
	VCPU      int64  `json:"vCPU"`
	FreeNodes *int64 `json:"freeNodes"`
}

type metricAllocation struct {
	Used  int64 `json:"used"`
	Limit int64 `json:"limit"`
}

type effectiveKey struct {
	Name       string `json:"name"`
	ValidUntil string `json:"validUntil"`
	GraceDays  *int64 `json:"graceDays"`
}

type autoRenewal struct {
	State           string `json:"state"`
	TokenSource     string `json:"tokenSource"`
	LastSuccessTime string `json:"lastSuccessTime"`
	NextAttemptTime string `json:"nextAttemptTime"`
	LastError       struct {
		Code string `json:"code"`
	} `json:"lastError"`
}

type row struct {
	label string
	value string
}

func (s effectiveStatus) summary() statusresult.Summary {
	state := s.Compliance.State
	if !isCode(state) {
		state = "unknown"
	}

	summary := statusresult.Summary{Label: "Licensing", Text: state, State: statusresult.SummaryInfo}
	if isCode(s.Compliance.Reason) {
		summary.Text += " (" + s.Compliance.Reason + ")"
	}

	switch state {
	case "Valid":
		summary.State = statusresult.SummaryOK
	case "Warning", "Grace":
		summary.State = statusresult.SummaryWarn
		summary.WarningTone = statusresult.WarningYellow
	case "Violation", "NoUpdateRight":
		summary.State = statusresult.SummaryWarn
		summary.WarningTone = statusresult.WarningRed
	}

	return summary
}

func (s effectiveStatus) rows(keySummary string, now time.Time, palette statusstyle.Palette) []row {
	summary := s.summary()

	state := summary.Text
	if since := formatTime(s.Compliance.Since); since != "" {
		state += " since " + since
	}

	switch {
	case summary.State == statusresult.SummaryOK:
		state = palette.OK(state)
	case summary.WarningTone == statusresult.WarningYellow:
		state = palette.Warn(state)
	case summary.WarningTone == statusresult.WarningRed:
		state = palette.Error(state)
	}

	rows := []row{{"State", state}}
	if s.Licensed != nil {
		rows = append(rows, row{"Licensed", strconv.FormatBool(*s.Licensed)})
	}

	if s.Key != nil {
		rows = append(rows, row{"Key", s.Key.format(now)})
	}

	if usage := s.usage(); usage != "" {
		rows = append(rows, row{"Usage", usage})
	}

	if quotaUsage := s.quotaUsage(); quotaUsage != "" {
		rows = append(rows, row{"Quota usage", quotaUsage})
	}

	if unlicensed := s.unlicensed(); unlicensed != "" {
		rows = append(rows, row{"Unlicensed", unlicensed})
	}

	if keySummary != "" {
		rows = append(rows, row{"Keys", keySummary})
	}

	if entry, ok := falseCondition(s.Conditions, "ClusterKeyValid"); ok {
		value := "invalid"
		if isCode(entry.Reason) {
			value += " (" + entry.Reason + ")"
		}

		rows = append(rows, row{"Cluster key", palette.Error(value)})
	}

	if s.AutoRenewal != nil {
		rows = append(rows, row{"Auto-renewal", s.AutoRenewal.format()})
	}

	return rows
}

func (k effectiveKey) format(now time.Time) string {
	var expiry string

	switch until, err := time.Parse(time.RFC3339, k.ValidUntil); {
	case k.ValidUntil == "":
		expiry = "no expiry"
	case err != nil:
		expiry = "expiry unknown"
	case !until.After(now):
		expiry = fmt.Sprintf("valid until %s (expired)", until.UTC().Format(time.DateOnly))
	default:
		days := int64(math.Ceil(until.Sub(now).Hours() / 24))
		expiry = fmt.Sprintf("valid until %s (%s)", until.UTC().Format(time.DateOnly), quantity(days, "day"))
	}

	if len(validation.IsDNS1123Subdomain(k.Name)) == 0 {
		expiry = k.Name + ", " + expiry
	}

	if k.GraceDays != nil {
		expiry += ", grace " + quantity(*k.GraceDays, "day")
	}

	return expiry
}

func (s effectiveStatus) usage() string {
	var total, licensable string

	if s.Consumption != nil {
		consumption := s.Consumption

		licensable = fmt.Sprintf("licensable: %s, %d vCPU", quantity(consumption.Servers, "node"), consumption.VCPU)
		if consumption.FreeNodes != nil {
			total = quantity(consumption.Servers+*consumption.FreeNodes, "node") + " total"
			if *consumption.FreeNodes == 0 {
				total = fmt.Sprintf("%s, %d vCPU total", quantity(consumption.Servers, "node"), consumption.VCPU)
			}
		}
	}

	if s.Nodes != nil {
		var vCPU int64
		for _, node := range s.Nodes {
			vCPU += node.VCPU
		}

		total = fmt.Sprintf("%s, %d vCPU total", quantity(int64(len(s.Nodes)), "node"), vCPU)
	}

	if total == "" {
		return licensable
	}

	if licensable == "" {
		return total
	}

	return total + " (" + licensable + ")"
}

func (s effectiveStatus) quotaUsage() string {
	var parts []string

	for _, metric := range []struct {
		name string
		metricAllocation
	}{
		{"servers", s.Allocation.Servers},
		{"vCPU", s.Allocation.VCPU},
		{"cores", s.Allocation.Cores},
	} {
		if metric.Used != 0 || metric.Limit != 0 {
			parts = append(parts, fmt.Sprintf("%s %d/%d used", metric.name, metric.Used, metric.Limit))
		}
	}

	return strings.Join(parts, ", ")
}

func (s effectiveStatus) unlicensed() string {
	since, ends := formatTime(s.UncoveredSince), formatTime(s.OverLimitEndsAt)

	nodes := s.Allocation.Unlicensed
	if nodes.Nodes == 0 && since == "" {
		if ends != "" {
			return "violation ends at " + ends
		}

		return ""
	}

	text := fmt.Sprintf("%s, %d vCPU", quantity(nodes.Nodes, "node"), nodes.VCPU)
	if over := formatTime(s.OverLimitSince); over != "" {
		text += " — over limit since " + over
	} else if since != "" {
		text += " — uncovered since " + since
	}

	if ends != "" {
		text += ", violation ends at " + ends
	}

	return text
}

func (a autoRenewal) format() string {
	state := a.State
	if !isCode(state) {
		state = "unknown"
	}

	var details []string
	if a.State == "Failing" && isCode(a.LastError.Code) {
		details = append(details, a.LastError.Code)
	}

	if a.TokenSource == "None" {
		details = append(details, "no token")
	}

	if len(details) != 0 {
		state += " — " + strings.Join(details, ", ")
	}

	if a.State != "Failing" {
		return state
	}

	var times []string
	if last := formatTime(a.LastSuccessTime); last != "" {
		times = append(times, "last success "+last)
	}

	if next := formatTime(a.NextAttemptTime); next != "" {
		times = append(times, "next try "+next)
	}

	if len(times) != 0 {
		state += " (" + strings.Join(times, ", ") + ")"
	}

	return state
}

func formatTime(value string) string {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return ""
	}

	return parsed.UTC().Format(dateTimeLayout)
}

func quantity(n int64, singular string) string {
	if n != 1 {
		singular += "s"
	}

	return fmt.Sprintf("%d %s", n, singular)
}

func render(palette statusstyle.Palette, rows []row) string {
	width := 0
	for _, entry := range rows {
		width = max(width, len(entry.label)+1)
	}

	var out strings.Builder
	fmt.Fprintln(&out, palette.Heading(title))

	for i, entry := range rows {
		branch := "├"
		if i == len(rows)-1 {
			branch = "└"
		}

		label := entry.label + ":"
		fmt.Fprintf(&out, "%s %s%s %s\n", palette.Frame(branch), palette.Column(label), strings.Repeat(" ", width-len(label)), entry.value)
	}

	return out.String()
}
