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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanVersions(t *testing.T) {
	planned := map[string]*struct{}{}
	ref := func(tag string) string { return "host/modules/foo:" + tag }
	versions := []string{"v1.0.0", "v1.0.0", "v1.1.0"}
	PlanVersions(planned, versions, true, ref)
	require.Empty(t, planned, "extra-only reads metadata without storing version images")
	PlanVersions(planned, versions, false, ref)
	require.Len(t, planned, 2)
	require.Contains(t, planned, ref("v1.0.0"))
	require.Contains(t, planned, ref("v1.1.0"))
}
