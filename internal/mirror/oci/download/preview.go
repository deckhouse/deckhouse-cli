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

package download

import (
	"maps"
	"slices"
)

type PlanLogger interface{ InfoLn(args ...any) }

// PrintPlan separates the known outputs from work deferred until transfer.
func PrintPlan(logger PlanLogger, title string, sets ...map[string]*ImageMeta) {
	logger.InfoLn("[dry-run] " + title + " images that would be pulled:")

	for _, set := range sets {
		for _, ref := range slices.Sorted(maps.Keys(set)) {
			logger.InfoLn("  " + ref)
		}
	}
}
