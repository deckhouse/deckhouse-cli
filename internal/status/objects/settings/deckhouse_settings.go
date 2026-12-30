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

package deckhousesettings

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusresult"
	"github.com/deckhouse/deckhouse-cli/internal/status/tools/statusstyle"
)

// Status orchestrates retrieval, processing, and formatting of the resource's current status.
func Status(ctx context.Context, dynamicClient *moduleapi.Client, palette statusstyle.Palette) statusresult.StatusResult {
	var kind string

	settings, err := moduleapi.WithFallback(dynamicClient, func(c *moduleapi.Client) ([]ConfigSetting, error) {
		kind = "ModuleConfig"
		if c.V2 {
			kind = "Module"
		}

		return getModuleConfigSettings(ctx, c, kind)
	})

	output := fmt.Sprintf("Error getting %s settings: %v", kind, err)
	if err == nil {
		output = formatModuleConfigSettings(settings, palette, kind)
	}

	return statusresult.StatusResult{
		Title:  "Deckhouse " + kind,
		Level:  0,
		Output: output,
		Err:    err,
	}
}

// Get fetches raw resource data from the Kubernetes API.
type ConfigSetting struct {
	Key      string
	Value    string
	Children []ConfigSetting
	Items    []ConfigSetting
}

func getModuleConfigSettings(ctx context.Context, dynamicClient *moduleapi.Client, kind string) ([]ConfigSetting, error) {
	mc, err := dynamicClient.Config().Get(ctx, "deckhouse", metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", kind, err)
	}

	rawSettings, found, err := unstructured.NestedMap(mc.Object, "spec", "settings")
	if err != nil {
		// The accessor error may contain the raw value, including credentials.
		return nil, errors.New("invalid " + kind + " spec.settings: expected an object")
	}

	if !found {
		return nil, nil
	}

	return configSettingsFromMapProcessing(rawSettings), nil
}

// sensitiveValueMask replaces credential values in output.
// Fixed length: must not reveal the secret's length.
const sensitiveValueMask = "***"

// sensitiveKeyMarkers match settings keys that may hold credentials,
// e.g. registry password/license in ModuleConfig deckhouse.
// Checked as case-insensitive substrings; false positives are acceptable.
var sensitiveKeyMarkers = []string{
	"password",
	"secret",
	"token",
	"license",
	"dockercfg",
	"apikey",
	"accesskey",
	"credential",
}

// isSensitiveKey reports whether a settings key likely holds credentials.
func isSensitiveKey(key string) bool {
	lowerKey := strings.ToLower(key)
	for _, marker := range sensitiveKeyMarkers {
		if strings.Contains(lowerKey, marker) {
			return true
		}
	}

	return false
}

// Processing converts raw resource data into a structured format for easier output and analysis.
func configSettingsFromMapProcessing(settings map[string]interface{}) []ConfigSetting {
	if len(settings) == 0 {
		return nil
	}

	result := make([]ConfigSetting, 0, len(settings))
	for key, value := range settings {
		result = append(result, configSettingsProcessing(key, value, false))
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Key < result[j].Key
	})

	return result
}

func configSettingsProcessing(key string, data interface{}, sensitive bool) ConfigSetting {
	if key == "" {
		return ConfigSetting{}
	}

	// Sensitivity is inherited: everything nested under a credential key is masked.
	sensitive = sensitive || isSensitiveKey(key)

	// map[string]interface{}
	if m, ok := data.(map[string]interface{}); ok {
		children := make([]ConfigSetting, 0, len(m))
		for k, v := range m {
			children = append(children, configSettingsProcessing(k, v, sensitive))
		}

		sort.Slice(children, func(i, j int) bool {
			return children[i].Key < children[j].Key
		})

		return ConfigSetting{
			Key:      key,
			Children: children,
		}
	}

	// []interface{}
	if arr, ok := data.([]interface{}); ok {
		items := make([]ConfigSetting, 0, len(arr))
		for i, elem := range arr {
			itemKey := fmt.Sprintf("#%d", i)
			items = append(items, configSettingsProcessing(itemKey, elem, sensitive))
		}

		return ConfigSetting{
			Key:   key,
			Items: items,
		}
	}

	// default
	value := fmt.Sprintf("%v", data)
	if sensitive && data != nil && value != "" {
		value = sensitiveValueMask
	}

	return ConfigSetting{
		Key:   key,
		Value: value,
	}
}

func formatModuleConfigSettings(settings []ConfigSetting, palette statusstyle.Palette, kind string) string {
	if len(settings) == 0 {
		return ""
	}

	var out strings.Builder
	out.WriteString(palette.Heading(kind + " Deckhouse Settings:"))
	out.WriteByte('\n')
	writeSettingsTree(&out, settings, "", false, palette)

	return out.String()
}

func writeSettingsTree(out *strings.Builder, settings []ConfigSetting, prefix string, listItems bool, palette statusstyle.Palette) {
	for i, setting := range settings {
		branch, childIndent := "├", "│   "
		if i == len(settings)-1 {
			branch, childIndent = "└", "    "
		}

		out.WriteString(palette.Frame(prefix + branch))
		out.WriteByte(' ')

		children, value := setting.Children, setting.Value
		switch {
		case setting.Items != nil:
			children = setting.Items
			if len(children) == 0 {
				value = "[]"
			}
		case children != nil && len(children) == 0:
			value = "{}"
		}

		// Collection indices keep adjacent list items visually distinct.
		if !listItems || children != nil {
			out.WriteString(setting.Key)
			out.WriteByte(':')

			if value != "" {
				out.WriteByte(' ')
			}
		}

		out.WriteString(value)
		out.WriteByte('\n')

		if len(children) > 0 {
			writeSettingsTree(out, children, prefix+childIndent, setting.Items != nil, palette)
		}
	}
}
