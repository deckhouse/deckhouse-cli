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

package selection

// PlanVersions records the same main images for preview and transfer.
// In extra-only mode version images are metadata sources, never output.
func PlanVersions[T any](dst map[string]*T, versions []string, extraOnly bool, ref func(string) string) {
	if extraOnly {
		return
	}

	for _, version := range versions {
		dst[ref(version)] = nil
	}
}
