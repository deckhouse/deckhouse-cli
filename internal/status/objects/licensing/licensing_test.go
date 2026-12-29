package licensing

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muesli/termenv"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	license "github.com/deckhouse/deckhouse-cli/internal/licensing"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (fn transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestStatus(t *testing.T) {
	const effective = `{"apiVersion":"deckhouse.io/v1alpha1","kind":"EffectiveLicense","status":{
		"licensed":false,"compliance":{"state":"Violation","reason":"Unregistered","since":"2026-12-02T10:50:55Z"},
		"allocation":{"servers":{"used":0,"limit":0},"vCPU":{"used":0,"limit":0},"cores":{"used":0,"limit":0},"unlicensed":{"nodes":1,"vCPU":4}},
		"consumption":{"servers":1,"vCPU":4,"cores":2,"freeNodes":1},
		"conditions":[{"type":"ClusterKeyValid","status":"True","message":"private-condition"}],
		"registrationRequest":"private-registration","nodes":[{"name":"private-node","billing":"Unlicensed","vCPU":4},{"name":"private-platform-node","billing":"Free","vCPU":5}]}}`
	const firstPage = `{"apiVersion":"deckhouse.io/v1alpha1","kind":"ClusterLicenseList","metadata":{"continue":"page-2"},"items":[
		{"metadata":{"name":"private-key-name"},"spec":{"licenseKey":"private-jwt"},"status":{"accepted":false,
		"conditions":[{"type":"Valid","status":"False","reason":"BadSignature","message":"private-key-condition"}]}},
		{"status":{"accepted":true,"records":[{"accepted":false,"reason":"ClusterMismatch","message":"private-record"},{"accepted":false,"reason":"Expired"},{"accepted":false,"reason":"ClusterMismatch"}]}}]}`
	const secondPage = `{"apiVersion":"deckhouse.io/v1alpha1","kind":"ClusterLicenseList","items":[
		{"status":{"accepted":true,"records":[{"accepted":false,"reason":"SchemaViolation"},{"accepted":false,"reason":"ClusterKeyMissing"},{"accepted":true,"reason":"Ignored"},{"reason":"Unknown"}]}},
		{"metadata":{"name":"private-pending"}}]}`
	const forbidden = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"private-api-error"}`
	const objectMissing = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"details":{"group":"deckhouse.io","kind":"effectivelicenses","name":"deckhouse-platform"}}`
	const serverError = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","code":500,"message":"private-api-error"}`
	const reportThroughUnlicensed = "┌ Deckhouse Licensing key\n" +
		"├ State:      Violation (Unregistered) since 2026-12-02 10:50\n" +
		"├ Licensed:   false\n" +
		"├ Usage:      2 nodes, 9 vCPU total (licensable: 1 node, 4 vCPU)\n" +
		"├ Unlicensed: 1 node, 4 vCPU\n"

	for _, tt := range []struct {
		name, body, want, summary, lastListBody string
		status, lastListStatus                  int
		pages                                   int
		err, unavailable                        bool
	}{
		{name: "resource missing", status: 404, body: "404 page not found\n"},
		{name: "object missing", status: 404, body: objectMissing, want: "┌ Deckhouse Licensing key\n└ Licensing: not started yet\n", summary: "not started yet"},
		{name: "get forbidden", status: 403, body: forbidden, want: "┌ Deckhouse Licensing key\n└ Licensing: no permission to read effectivelicenses.deckhouse.io\n",
			summary: "no permission to read effectivelicenses.deckhouse.io", unavailable: true},
		{name: "get failed", status: 500, body: serverError, want: "┌ Deckhouse Licensing key\n└ Licensing: unable to read effective license (HTTP 500)\n", err: true},
		{name: "list forbidden", status: 200, body: effective, pages: 1, lastListStatus: 403, summary: "Violation (Unregistered)",
			want: reportThroughUnlicensed + "└ Keys:       unavailable: no permission to list clusterlicenses.deckhouse.io\n"},
		{name: "second page failed", status: 200, body: effective, pages: 2, lastListStatus: 500, summary: "Violation (Unregistered)",
			want: reportThroughUnlicensed + "└ Keys:       unavailable: unable to list clusterlicenses.deckhouse.io (HTTP 500)\n"},
		{name: "invalid key status", status: 200, body: effective, pages: 1, lastListStatus: 200, summary: "Violation (Unregistered)",
			lastListBody: `{"apiVersion":"deckhouse.io/v1alpha1","kind":"ClusterLicenseList","items":[{"status":"private-bad-status"}]}`,
			want:         reportThroughUnlicensed + "└ Keys:       unavailable: invalid ClusterLicense status\n"},
		{name: "success", status: 200, body: effective, pages: 2, lastListStatus: 200, summary: "Violation (Unregistered)",
			want: reportThroughUnlicensed +
				"└ Keys:       4 keys total: 2 accepted keys, 1 rejected key (BadSignature), 1 key pending validation; 4 rejected records (ClusterKeyMissing, ClusterMismatch, SchemaViolation)\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gets, lists := 0, 0
			client, err := dynamic.NewForConfig(&rest.Config{Host: "http://status-test.invalid", Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
				code, body := tt.status, tt.body
				contentType := "application/json"
				if req.Method != http.MethodGet {
					t.Fatalf("unexpected method %s", req.Method)
				}
				switch req.URL.Path {
				case "/apis/deckhouse.io/v1alpha1/effectivelicenses/deckhouse-platform":
					gets++
					if !strings.HasPrefix(body, "{") {
						contentType = "text/plain"
					}
				case "/apis/deckhouse.io/v1alpha1/clusterlicenses":
					lists++
					wantContinue := ""
					code, body = 200, firstPage
					if lists == 2 {
						wantContinue, body = "page-2", secondPage
					}
					if req.URL.Query().Get("limit") != "100" || req.URL.Query().Get("continue") != wantContinue {
						t.Fatalf("unexpected query %q", req.URL.RawQuery)
					}
					if lists == tt.pages && tt.lastListStatus != 200 {
						code, body = tt.lastListStatus, forbidden
						if code == 500 {
							body = serverError
						}
					}
					if lists == tt.pages && tt.lastListBody != "" {
						body = tt.lastListBody
					}
				default:
					t.Fatalf("unexpected request %s", req.URL.Path)
				}
				return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			})})
			if err != nil {
				t.Fatal(err)
			}
			result, show := Status(t.Context(), client, statusstyle.Palette{})
			if gets != 1 || lists != tt.pages {
				t.Fatalf("got %d GETs and %d LISTs, want 1 GET and %d LISTs", gets, lists, tt.pages)
			}
			if show != (tt.want != "") || result.Output != tt.want || (result.Err != nil) != tt.err || result.Unavailable != tt.unavailable {
				t.Errorf("show=%v, error=%v, unavailable=%v\noutput:\n%s\nwant:\n%s", show, result.Err, result.Unavailable, result.Output, tt.want)
			}
			if result.Summary.Text != tt.summary {
				t.Errorf("summary text = %q, want %q", result.Summary.Text, tt.summary)
			}
			if strings.Contains(result.Output+result.Summary.Text+fmt.Sprint(result.Err), "private-") {
				t.Error("private input leaked into the licensing result")
			}
		})
	}
}

func TestDetailRows(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	palette := statusstyle.New(termenv.TrueColor, false)
	var status effectiveStatus
	if got := render(statusstyle.Palette{}, status.rows("", now, statusstyle.Palette{})); got != "┌ Deckhouse Licensing key\n└ State: unknown\n" {
		t.Fatalf("empty status output: %q", got)
	}
	status.Compliance.State = "Grace"
	status.Key = &effectiveKey{Name: "key-2c80fad5", ValidUntil: "2026-12-03T11:00:00Z", GraceDays: new(int64)}
	status.Allocation.Servers = metricAllocation{Used: 2, Limit: 4}
	status.Allocation.VCPU = metricAllocation{Limit: 16}
	status.Allocation.Cores = metricAllocation{Limit: 10}
	status.OverLimitEndsAt = "2026-12-02T17:10:00+04:00"
	status.Conditions = []condition{{Type: "ClusterKeyValid", Status: "False", Reason: "Malformed"}}
	obj := &unstructured.Unstructured{}
	err := obj.UnmarshalJSON([]byte(`{"apiVersion":"deckhouse.io/v1alpha1","kind":"EffectiveLicense","status":{"autoRenewal":{
		"state":"Failing","lastSuccessTime":"2026-12-01T10:15:00Z","nextAttemptTime":"2026-12-02T10:25:00Z",
		"tokenSource":"None","lastError":{"code":"token_scope","message":"private-token"},"token":"private-token"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	var decoded effectiveStatus
	if err := license.DecodeStatus(obj, &decoded); err != nil {
		t.Fatal(err)
	}
	status.AutoRenewal = decoded.AutoRenewal
	wantRows := []row{
		{"State", palette.Warn("Grace")},
		{"Key", "key-2c80fad5, valid until 2026-12-03 (2 days), grace 0 days"},
		{"Quota usage", "servers 2/4 used, vCPU 0/16 used, cores 0/10 used"},
		{"Unlicensed", "violation ends at 2026-12-02 13:10"},
		{"Cluster key", palette.Error("invalid (Malformed)")},
		{"Auto-renewal", "Failing — token_scope, no token (last success 2026-12-01 10:15, next try 2026-12-02 10:25)"},
	}
	got := status.rows("", now, palette)
	if !slices.Equal(got, wantRows) {
		t.Fatalf("rows = %v, want %v", got, wantRows)
	}
	if summary := status.summary(); summary.State != statusresult.SummaryWarn || summary.WarningTone != statusresult.WarningYellow {
		t.Errorf("summary = %+v, want yellow WARN", summary)
	}
	status.Key.ValidUntil = ""
	if got := formatKey(*status.Key, now); got != "key-2c80fad5, no expiry, grace 0 days" {
		t.Errorf("perpetual key = %q", got)
	}
	status.Key.ValidUntil = "2026-12-01T11:00:00Z"
	if got := formatKey(*status.Key, now); got != "key-2c80fad5, valid until 2026-12-01 (expired), grace 0 days" {
		t.Errorf("expired key = %q", got)
	}
	status.AutoRenewal.State = "Idle"
	if got := formatAutoRenewal(*status.AutoRenewal); got != "Idle — no token" {
		t.Errorf("idle auto-renewal = %q", got)
	}
	status.Allocation.Unlicensed.Nodes, status.Allocation.Unlicensed.VCPU = 2, 8
	status.UncoveredSince, status.OverLimitEndsAt = "2026-12-02T09:00:00Z", ""
	if got := status.unlicensed(); got != "2 nodes, 8 vCPU — uncovered since 2026-12-02 09:00" {
		t.Errorf("uncovered = %q", got)
	}
	status.OverLimitSince = "2026-12-02T09:00:00Z"
	if got := status.unlicensed(); got != "2 nodes, 8 vCPU — over limit since 2026-12-02 09:00" {
		t.Errorf("over limit = %q", got)
	}
}

func TestKeyCounts(t *testing.T) {
	accepted, rejected := true, false
	valid := keyStatus{Accepted: &accepted}
	invalid := keyStatus{Accepted: &rejected, Conditions: []condition{{Type: "Valid", Status: "False", Reason: "BadSignature"}}}
	pending := keyStatus{}
	for _, tt := range []struct {
		want string
		keys []keyStatus
	}{
		{want: "none installed"},
		{want: "1 accepted key", keys: []keyStatus{valid}},
		{want: "1 rejected key (BadSignature)", keys: []keyStatus{invalid}},
		{want: "1 key pending validation", keys: []keyStatus{pending}},
		{want: "2 rejected keys (BadSignature)", keys: []keyStatus{invalid, invalid}},
		{want: "4 keys total: 2 accepted keys, 2 rejected keys (BadSignature)", keys: []keyStatus{valid, invalid, valid, invalid}},
	} {
		t.Run(tt.want, func(t *testing.T) {
			counts := keyCounts{keyReasons: map[string]struct{}{}}
			for _, key := range tt.keys {
				counts.add(key)
			}
			if got := counts.String(); got != tt.want {
				t.Errorf("keys = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestUsageWithoutNodeList(t *testing.T) {
	for _, tt := range []struct {
		want      string
		freeNodes *int64
	}{
		{want: "licensable: 1 node, 4 vCPU"},
		{want: "1 node, 4 vCPU total (licensable: 1 node, 4 vCPU)", freeNodes: new(int64(0))},
		{want: "2 nodes total (licensable: 1 node, 4 vCPU)", freeNodes: new(int64(1))},
	} {
		status := effectiveStatus{Consumption: &clusterConsumption{Servers: 1, VCPU: 4, FreeNodes: tt.freeNodes}}
		if got := status.usage(); got != tt.want {
			t.Errorf("usage = %q, want %q", got, tt.want)
		}
	}
}
