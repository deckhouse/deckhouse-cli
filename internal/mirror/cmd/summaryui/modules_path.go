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

package summaryui

import (
	"fmt"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

// ModulesPathWarning is the single-line form of the moved-modules-path warning, for the
// start of the pull/push log: it names the path modules go through and the
// standard path they would go through by default. Empty for a standard path.
//
// The same warning closes the run as a multi-line block in the summary (see
// summaryui.WriteModulesPathWarning), where the module count is known.
func ModulesPathWarning(m bundle.ModulesPathReport) string {
	if !m.Moved {
		return ""
	}

	return fmt.Sprintf(
		"Modules use a non-default path (--modules-path-suffix): %s (default: %s)",
		m.Path, m.DefaultPath,
	)
}
