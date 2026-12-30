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
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	constant "github.com/deckhouse/deckhouse-cli/internal/status/tools/constants"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

// Status reports CNI modules in the format of the API that served them.
func Status(ctx context.Context, client *moduleapi.Client, palette statusstyle.Palette) statusresult.StatusResult {
	var moduleV2 bool

	modules, err := moduleapi.WithFallback(client, func(c *moduleapi.Client) ([]CNIModule, error) {
		moduleV2 = c.V2
		return getModules(ctx, c)
	})

	output := fmt.Sprintf("Error getting modules: %v\n", err)
	summary := statusresult.Summary{Label: "CNI"}

	if err == nil {
		output = formatModules(modules, moduleV2, palette)
		summary = summarizeModules(modules)
	}

	return statusresult.StatusResult{
		Title:   "Modules",
		Level:   0,
		Output:  output,
		Err:     err,
		Summary: summary,
	}
}

func summarizeModules(modules []CNIModule) statusresult.Summary {
	summary := statusresult.Summary{Label: "CNI", State: statusresult.SummaryWarn}

	var (
		enabled []string
		ready   string
		unknown bool
	)

	for _, module := range modules {
		switch module.Enabled {
		case "True":
			enabled = append(enabled, module.Name)
			ready = module.Ready
		case "False":
		default:
			unknown = true
		}
	}

	switch {
	case len(modules) == 0:
		summary.Text = "No CNI modules found"
	case len(enabled) > 1:
		summary.Text = "Multiple CNI modules enabled: " + strings.Join(enabled, ", ")
	case len(enabled) == 1 && ready == "True":
		summary.State, summary.Text = statusresult.SummaryOK, enabled[0]+" ready"
	case len(enabled) == 1 && (ready == "-" || ready == "Unknown"):
		summary.Text = enabled[0] + " readiness unknown"
	case len(enabled) == 1:
		summary.Text = enabled[0] + " not ready"
	case unknown:
		summary.Text = "No enabled CNI module confirmed; enabled state unknown"
	default:
		summary.Text = "No CNI modules enabled"
	}

	return summary
}

// CNIModule holds a CNI row. Module v2 supplies the repository and lifecycle
// state in place of the classic source and phase, and has no weight.
type CNIModule struct {
	Name    string
	Weight  string
	Source  string
	Phase   string
	Enabled string
	Ready   string
}

func getModules(ctx context.Context, client *moduleapi.Client) ([]CNIModule, error) {
	moduleList, err := client.Modules().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list modules: %w", err)
	}

	modules := make([]CNIModule, 0, len(moduleList.Items))
	for _, item := range moduleList.Items {
		if !strings.Contains(item.GetName(), "cni") {
			continue
		}

		if client.V2 {
			modules = append(modules, moduleV2Row(item))
			continue
		}

		module, ok := CNIModuleProcessing(item.Object)
		if !ok {
			continue
		}

		modules = append(modules, module)
	}

	return modules, nil
}

func moduleV2Row(item unstructured.Unstructured) CNIModule {
	repository, _, _ := unstructured.NestedString(item.Object, "spec", "packageRepositoryName")
	state, _, _ := unstructured.NestedString(item.Object, "status", "summary", "state")
	module := CNIModule{
		Name:    termview.Plain(item.GetName()),
		Source:  field(repository),
		Phase:   field(state),
		Enabled: "-",
		Ready:   "-",
	}

	// status.enabled is the controller's decision. spec.enabled is only the requested setting.
	if enabled, found, _ := unstructured.NestedBool(item.Object, "status", "enabled"); found {
		module.Enabled = "False"
		if enabled {
			module.Enabled = "True"
		}
	}

	conditions, _, _ := unstructured.NestedSlice(item.Object, "status", "conditions")
	for _, raw := range conditions {
		condition, _ := raw.(map[string]any)
		if condition["type"] == "Ready" {
			value, _ := condition["status"].(string)
			module.Ready = field(value)

			break
		}
	}

	return module
}

func field(value string) string {
	if v := termview.Plain(value); v != "" {
		return v
	}

	return "-"
}

// CNIModuleProcessing reads the classic Module conditions.
func CNIModuleProcessing(item map[string]interface{}) (CNIModule, bool) {
	metadataRaw, ok := item["metadata"].(map[string]interface{})
	if !ok {
		return CNIModule{}, false
	}

	name, ok := metadataRaw["name"].(string)
	if !ok {
		return CNIModule{}, false
	}

	properties, ok := item["properties"].(map[string]interface{})
	if !ok {
		return CNIModule{}, false
	}

	moduleStatus, _ := item["status"].(map[string]interface{})
	conditionsRaw, _ := moduleStatus["conditions"].([]interface{})
	enabled := ""
	ready := "False"

	for _, c := range conditionsRaw {
		cond, ok := c.(map[string]interface{})
		if !ok {
			continue
		}

		conditionType, ok := cond["type"].(string)
		if !ok {
			continue
		}

		status, ok := cond["status"].(string)
		if !ok {
			continue
		}

		if conditionType == constant.ModuleConditionEnabledByModuleManager {
			enabled = status
		}

		if conditionType == constant.ModuleConditionIsReady {
			ready = status
		}
	}

	weight := "-"
	if properties["weight"] != nil {
		weight = fmt.Sprint(properties["weight"])
	}

	return CNIModule{
		Name:    name,
		Weight:  weight,
		Source:  fmt.Sprintf("%v", properties["source"]),
		Phase:   fmt.Sprintf("%v", moduleStatus["phase"]),
		Enabled: enabled,
		Ready:   ready,
	}, true
}

func formatModules(modules []CNIModule, moduleV2 bool, palette statusstyle.Palette) string {
	if len(modules) == 0 {
		return palette.Warn("❗ No CNI modules found\n")
	}

	nameWidth, sourceWidth := 18, 14

	if moduleV2 {
		for _, module := range modules {
			nameWidth = max(nameWidth, len(module.Name))
			sourceWidth = max(sourceWidth, len(module.Source))
		}
	}

	header := CNIModule{Name: "NAME", Weight: "WEIGHT", Source: "SOURCE", Phase: "PHASE", Enabled: "ENABLED", Ready: "READY"}
	if moduleV2 {
		header.Source, header.Phase = "REPOSITORY", "STATE"
	}

	row := func(m CNIModule) string {
		if moduleV2 {
			return fmt.Sprintf("%-*s %-*s %-13s %-8s %s", nameWidth, m.Name, sourceWidth, m.Source, m.Phase, m.Enabled, m.Ready)
		}

		return fmt.Sprintf("%-18s %-8s %-10s %-12s %-8s %-8s", m.Name, m.Weight, m.Source, m.Phase, m.Enabled, m.Ready)
	}

	var sb strings.Builder
	fmt.Fprintln(&sb, palette.Heading("CNI in cluster:"))
	fmt.Fprintln(&sb, palette.Frame("├"), palette.Column(row(header)))

	for i, module := range modules {
		prefix := "├"
		if i == len(modules)-1 {
			prefix = "└"
		}

		fmt.Fprintln(&sb, palette.Frame(prefix), row(module))
	}

	return sb.String()
}
