/*
Copyright 2025 Flant JSC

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

package cnimodules

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	constant "github.com/deckhouse/deckhouse-cli/internal/status/tools/constants"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

func TestCNIModuleProcessingUsesManagerCondition(t *testing.T) {
	config := map[string]interface{}{"type": constant.ModuleConditionEnabledByModuleConfig, "status": "True"}
	manager := map[string]interface{}{"type": constant.ModuleConditionEnabledByModuleManager, "status": "False"}
	ready := map[string]interface{}{"type": constant.ModuleConditionIsReady, "status": "True"}

	tests := []struct {
		name       string
		conditions []interface{}
		enabled    string
		ready      string
	}{
		{name: "config first", conditions: []interface{}{config, manager, ready}, enabled: "False", ready: "True"},
		{name: "manager first", conditions: []interface{}{manager, config, ready}, enabled: "False", ready: "True"},
		{name: "manager missing", conditions: []interface{}{config, ready}, ready: "True"},
		{name: "conditions missing", ready: "False"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			status := map[string]interface{}{"phase": "Ready"}
			if test.conditions != nil {
				status["conditions"] = test.conditions
			}

			module, ok := CNIModuleProcessing(map[string]interface{}{
				"metadata":   map[string]interface{}{"name": "cni-cilium"},
				"properties": map[string]interface{}{"source": "Embedded"},
				"status":     status,
			})
			if !ok {
				t.Fatal("expected module to appear in report")
			}
			if module.Enabled != test.enabled || module.Ready != test.ready {
				t.Errorf("got ENABLED=%q READY=%q, want ENABLED=%q READY=%q",
					module.Enabled, module.Ready, test.enabled, test.ready)
			}
		})
	}
}

func TestCNISummary(t *testing.T) {
	ready := CNIModule{Name: "cni-cilium", Enabled: "True", Ready: "True"}
	unready := CNIModule{Name: "cni-flannel", Enabled: "True", Ready: "False"}
	disabled := CNIModule{Name: "cni-simple-bridge", Enabled: "False"}
	unknown := CNIModule{Name: "cni-flannel", Enabled: "Unknown"}
	tests := []struct {
		name    string
		modules []CNIModule
		state   statusresult.SummaryState
		text    string
	}{
		{"ready", []CNIModule{ready, disabled}, statusresult.SummaryOK, "cni-cilium ready"},
		{"not ready", []CNIModule{unready, disabled}, statusresult.SummaryWarn, "cni-flannel not ready"},
		{"multiple", []CNIModule{ready, unready, disabled}, statusresult.SummaryWarn, "Multiple CNI modules enabled: cni-cilium, cni-flannel"},
		{"disabled", []CNIModule{disabled}, statusresult.SummaryWarn, "No CNI modules enabled"},
		{"unknown", []CNIModule{disabled, unknown}, statusresult.SummaryWarn, "No enabled CNI module confirmed; enabled state unknown"},
		{"no modules", nil, statusresult.SummaryWarn, "No CNI modules found"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := summarizeModules(tt.modules)
			if got.State != tt.state || got.Text != tt.text {
				t.Fatalf("got state %v, text %q, want %v, %q", got.State, got.Text, tt.state, tt.text)
			}
		})
	}
}

func TestModuleV2Row(t *testing.T) {
	item := unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "cni-cilium"},
		"spec":     map[string]any{"packageRepositoryName": "embedded", "enabled": false},
		"status": map[string]any{
			"enabled": true, "summary": map[string]any{"state": "Degraded"},
			"conditions": []any{
				map[string]any{"type": "IsReady", "status": "True"},
				map[string]any{"type": "Ready", "status": "False"},
			},
		},
	}}
	m := moduleV2Row(item)
	require.Equal(t, CNIModule{Name: "cni-cilium", Source: "embedded", Phase: "Degraded", Enabled: "True", Ready: "False"}, m)
	summary := summarizeModules([]CNIModule{m})
	require.Equal(t, statusresult.SummaryWarn, summary.State)
	require.Equal(t, "cni-cilium not ready", summary.Text)

	item.Object["status"] = map[string]any{"enabled": true}
	m = moduleV2Row(item)
	require.Equal(t, "-", m.Ready)
	require.Equal(t, "cni-cilium readiness unknown", summarizeModules([]CNIModule{m}).Text)
	item.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "Unknown"}}}
	m = moduleV2Row(item)
	require.Equal(t, "Unknown", m.Ready)
	require.Equal(t, "-", m.Enabled)
	require.Equal(t, "-", m.Phase)
	require.Equal(t, statusresult.SummaryWarn, summarizeModules([]CNIModule{m}).State)
}

func TestCNITables(t *testing.T) {
	active := CNIModule{Name: "cni-cilium", Weight: "21", Source: "embedded", Phase: "Ready", Enabled: "True", Ready: "True"}
	disabled := CNIModule{Name: "cni-flannel", Source: "embedded", Phase: "Disabled", Enabled: "False", Ready: "-"}
	got := formatModules([]CNIModule{active, disabled}, true, statusstyle.Palette{})
	require.Equal(t, "┌ CNI in cluster:\n"+
		"├ NAME               REPOSITORY     STATE         ENABLED  READY\n"+
		"├ cni-cilium         embedded       Ready         True     True\n"+
		"└ cni-flannel        embedded       Disabled      False    -\n", got)
	disabled.Source = "long-repository-name"
	rows := strings.Split(formatModules([]CNIModule{active, disabled}, true, statusstyle.Palette{}), "\n")
	require.Equal(t, strings.Index(rows[1], "STATE"), strings.Index(rows[3], "Disabled"))

	got = formatModules([]CNIModule{active}, false, statusstyle.Palette{})
	require.Equal(t, "┌ CNI in cluster:\n"+
		"├ NAME               WEIGHT   SOURCE     PHASE        ENABLED  READY   \n"+
		"└ cni-cilium         21       embedded   Ready        True     True    \n", got)
}

func TestCNIModuleV2(t *testing.T) {
	m := moduleV2Row(unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "deckhouse.io/v1beta1", "metadata": map[string]any{"name": "cni-test"},
		"spec":   map[string]any{"packageRepositoryName": "embedded"},
		"status": map[string]any{"enabled": true, "summary": map[string]any{"state": "Ready"}, "conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}})
	if m.Enabled != "True" || m.Source != "embedded" || m.Phase != "Ready" || m.Ready != "True" {
		t.Fatalf("unexpected CNI module: %+v", m)
	}
}
