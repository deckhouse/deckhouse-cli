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

package apiclient

import (
	"context"
	"encoding/json"
	"fmt"

	"sigs.k8s.io/yaml"
)

// ModuleValues reads computed values separately from the non-sensitive
// diagnostics used by the packages text view.
func (c *Client) ModuleValues(ctx context.Context, name, format string) ([]byte, error) {
	var pkg struct {
		Info *struct {
			Values json.RawMessage `json:"values"`
		} `json:"info"`
	}
	if name == "global" {
		found, err := c.getJSON(ctx, packagesPrefix+"global/dump", nil, &pkg)
		if err != nil {
			return nil, err
		}

		if !found {
			return nil, ErrGlobalNotLoaded
		}
	} else if err := c.readPackage(ctx, name, &pkg); err != nil {
		return nil, err
	}

	if pkg.Info == nil {
		return nil, fmt.Errorf("module %q has no active revision", name)
	}

	// The controller omits an empty values map even for an active revision.
	values := pkg.Info.Values
	if len(values) == 0 {
		values = json.RawMessage(`{}`)
	}

	if values[0] != '{' {
		return nil, fmt.Errorf("decode module %q: info.values must be an object", name)
	}

	if format == OutputJSON {
		return values, nil
	}

	body, err := yaml.JSONToYAML(values)
	if err != nil {
		return nil, fmt.Errorf("encode module values as YAML: %w", err)
	}

	return body, nil
}

// SnapshotsRaw preserves the controller's encoding and all hook-specific fields.
func (c *Client) SnapshotsRaw(ctx context.Context, name, format string) ([]byte, error) {
	return c.get(ctx, snapshotsPath(name), withOutput(nil, format))
}
