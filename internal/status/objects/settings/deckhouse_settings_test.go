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

package deckhousesettings

import (
	"strings"
	"testing"

	"github.com/muesli/termenv"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

func TestFormatModuleConfigSettingsTree(t *testing.T) {
	settings := configSettingsFromMapProcessing(map[string]interface{}{
		"releaseChannel": "EarlyAccess",
		"update": map[string]interface{}{
			"mode": "Auto",
			"windows": []interface{}{
				map[string]interface{}{
					"days": []interface{}{"Tue"},
					"from": "06:00",
					"to":   "07:00",
				},
				map[string]interface{}{
					"days": []interface{}{"Fri", "Sat"},
					"from": "20:00",
					"to":   "21:00",
				},
			},
		},
		"zEmptyList": []interface{}{},
		"zEmptyMap":  map[string]interface{}{},
	})
	rows := [][2]string{
		{"├", "releaseChannel: EarlyAccess"},
		{"├", "update:"},
		{"│   ├", "mode: Auto"},
		{"│   └", "windows:"},
		{"│       ├", "#0:"},
		{"│       │   ├", "days:"},
		{"│       │   │   └", "Tue"},
		{"│       │   ├", "from: 06:00"},
		{"│       │   └", "to: 07:00"},
		{"│       └", "#1:"},
		{"│           ├", "days:"},
		{"│           │   ├", "Fri"},
		{"│           │   └", "Sat"},
		{"│           ├", "from: 20:00"},
		{"│           └", "to: 21:00"},
		{"├", "zEmptyList: []"},
		{"└", "zEmptyMap: {}"},
	}

	for _, mode := range []struct {
		name    string
		profile termenv.Profile
	}{
		{name: "plain", profile: termenv.Ascii},
		{name: "color", profile: termenv.TrueColor},
	} {
		t.Run(mode.name, func(t *testing.T) {
			palette := statusstyle.New(mode.profile, false)

			var want strings.Builder
			want.WriteString(palette.Heading("ModuleConfig Deckhouse Settings:") + "\n")
			for _, row := range rows {
				want.WriteString(palette.Frame(row[0]) + " " + row[1] + "\n")
			}

			got := formatModuleConfigSettings(settings, palette, "ModuleConfig")
			if got != want.String() {
				t.Fatalf("want tree %q, got %q", want.String(), got)
			}
		})
	}
}

func TestFormatModuleConfigSettingsNestedArrays(t *testing.T) {
	settings := map[string]interface{}{
		"matrix": []interface{}{
			"first",
			[]interface{}{
				"second",
				map[string]interface{}{"name": "nested-object"},
				[]interface{}{"third"},
			},
			[]interface{}{},
			map[string]interface{}{"name": "last-object"},
			"last-scalar",
		},
	}

	output := formatModuleConfigSettings(configSettingsFromMapProcessing(settings), statusstyle.Palette{}, "ModuleConfig")
	remaining := output
	for _, line := range []string{
		"first", "#1:", "second", "name: nested-object", "#2:", "third",
		"#2: []", "name: last-object", "last-scalar",
	} {
		_, rest, found := strings.Cut(remaining, line)
		if !found {
			t.Fatalf("missing %q in order in output:\n%s", line, output)
		}

		remaining = rest
	}
}

func TestFormatModuleConfigSettingsMasksNestedArrayValues(t *testing.T) {
	settings := map[string]interface{}{
		"credentials": []interface{}{
			[]interface{}{
				[]interface{}{"fixture-first", "fixture-second"},
			},
		},
	}

	output := formatModuleConfigSettings(configSettingsFromMapProcessing(settings), statusstyle.Palette{}, "ModuleConfig")
	if strings.Contains(output, "fixture-") || strings.Count(output, "***") != 2 {
		t.Fatalf("expected both nested values to be masked, got:\n%s", output)
	}
}

func TestIsSensitiveKey(t *testing.T) {
	tests := []struct {
		key  string
		want bool
	}{
		{"password", true},
		{"Password", true},
		{"license", true},
		{"licenseKey", true},
		{"dockerCfg", true},
		{"registryDockerCfg", true},
		{"token", true},
		{"bearerToken", true},
		{"apiKey", true},
		{"accessKey", true},
		{"secretAccessKey", true},
		{"credentials", true},
		{"imagesRepo", false},
		{"username", false},
		{"mode", false},
		{"scheme", false},
		{"", false},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			if got := isSensitiveKey(tt.key); got != tt.want {
				t.Errorf("isSensitiveKey(%q) = %v, want %v", tt.key, got, tt.want)
			}
		})
	}
}

func TestConfigSettingsProcessingMasksCredentials(t *testing.T) {
	settings := map[string]interface{}{
		"registry": map[string]interface{}{
			"mode": "Direct",
			"direct": map[string]interface{}{
				"imagesRepo": "registry.example.com/deckhouse",
				"username":   "reg-user",
				"password":   "SuperSecret123",
				"license":    "LICENSE-KEY-42",
			},
		},
		"dockerCfg":      "eyJhdXRocyI6e319",
		"emptyPassword":  "",
		"nullToken":      nil,
		"tokens":         []interface{}{"tok-a", "tok-b"},
		"releaseChannel": "Stable",
	}

	result := configSettingsFromMapProcessing(settings)
	output := formatModuleConfigSettings(result, statusstyle.Palette{}, "ModuleConfig")

	for _, secret := range []string{"SuperSecret123", "LICENSE-KEY-42", "eyJhdXRocyI6e319", "tok-a", "tok-b"} {
		if strings.Contains(output, secret) {
			t.Errorf("output leaks secret %q:\n%s", secret, output)
		}
	}

	// Scalar array items are printed without the "#N:" key, mask only.
	for _, masked := range []string{"password: ***", "license: ***", "dockerCfg: ***", "├ ***", "└ ***"} {
		if !strings.Contains(output, masked) {
			t.Errorf("output missing masked line %q:\n%s", masked, output)
		}
	}

	// Non-credential values stay readable.
	for _, plain := range []string{"imagesRepo: registry.example.com/deckhouse", "username: reg-user", "mode: Direct", "releaseChannel: Stable"} {
		if !strings.Contains(output, plain) {
			t.Errorf("output missing plain line %q:\n%s", plain, output)
		}
	}

	// Empty and null credential values are not replaced with the mask.
	if strings.Contains(output, "emptyPassword: ***") {
		t.Errorf("empty credential value must not be masked:\n%s", output)
	}

	if strings.Contains(output, "nullToken: ***") {
		t.Errorf("null credential value must not be masked:\n%s", output)
	}
}

func TestConfigSettingsProcessingMasksNestedUnderCredentialKey(t *testing.T) {
	// A map under a credential key: all nested scalars are masked.
	settings := map[string]interface{}{
		"registryCredentials": map[string]interface{}{
			"user": "admin",
			"pass": "qwerty",
		},
	}

	output := formatModuleConfigSettings(configSettingsFromMapProcessing(settings), statusstyle.Palette{}, "ModuleConfig")

	for _, secret := range []string{"admin", "qwerty"} {
		if strings.Contains(output, secret) {
			t.Errorf("output leaks nested secret %q:\n%s", secret, output)
		}
	}

	for _, masked := range []string{"user: ***", "pass: ***"} {
		if !strings.Contains(output, masked) {
			t.Errorf("output missing masked line %q:\n%s", masked, output)
		}
	}
}

func TestModuleConfigSettingsStatus(t *testing.T) {
	const sensitiveFixture = "fixture-secret-value"
	for _, tt := range []struct {
		name          string
		spec          map[string]any
		wantSubstring string
		wantError     bool
	}{
		{name: "settings absent", spec: map[string]any{"enabled": true}},
		{name: "settings empty", spec: map[string]any{"settings": map[string]any{}}},
		{
			name:          "settings populated",
			spec:          map[string]any{"settings": map[string]any{"password": sensitiveFixture}},
			wantSubstring: "password: ***",
		},
		{
			name:          "invalid settings type",
			spec:          map[string]any{"settings": sensitiveFixture},
			wantSubstring: "invalid ModuleConfig spec.settings: expected an object",
			wantError:     true,
		},
		{
			name:          "settings null",
			spec:          map[string]any{"settings": nil},
			wantSubstring: "invalid ModuleConfig spec.settings: expected an object",
			wantError:     true,
		},
		{name: "resource not found", wantSubstring: "failed to get ModuleConfig", wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var objects []runtime.Object
			if tt.spec != nil {
				objects = append(objects, &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "deckhouse.io/v1alpha1",
					"kind":       "ModuleConfig",
					"metadata":   map[string]any{"name": "deckhouse"},
					"spec":       tt.spec,
				}})
			}

			client := fake.NewSimpleDynamicClient(runtime.NewScheme(), objects...)
			got := Status(t.Context(), &moduleapi.Client{Interface: client}, statusstyle.Palette{})

			if (got.Err != nil) != tt.wantError || got.Unavailable {
				t.Errorf("unexpected collection status: %+v", got)
			}

			if tt.wantSubstring == "" && got.Output != "" || !strings.Contains(got.Output, tt.wantSubstring) {
				t.Errorf("output = %q, want %q", got.Output, tt.wantSubstring)
			}

			if strings.Contains(got.Output, sensitiveFixture) || strings.Contains(got.Output, "%!w(") {
				t.Error("report contains a sensitive value or an invalid error format")
			}
		})
	}
}

func TestModuleV2MaskedSettings(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "deckhouse.io/v1beta1", "kind": "Module", "metadata": map[string]any{"name": "deckhouse"},
		"spec": map[string]any{"settings": map[string]any{"password": "sensitive", "bundle": "Default"}},
	}}
	c := &moduleapi.Client{Interface: fake.NewSimpleDynamicClient(runtime.NewScheme(), obj), V2: true}
	got := Status(t.Context(), c, statusstyle.Palette{})
	if got.Err != nil || !strings.Contains(got.Output, "Default") || strings.Contains(got.Output, "sensitive") || !strings.Contains(got.Output, "***") {
		t.Fatalf("unexpected status: %+v", got)
	}
}
