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

package pull

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtraOnlyPhases(t *testing.T) {
	opts := Options{SkipModules: true, SkipPackages: true}
	require.Equal(t, phasePlan{platform: true, installer: true, security: true, distribution: true}, opts.phases())
	opts.OnlyExtraImages = true
	require.Equal(t, phasePlan{platform: true, installer: true, security: true, modules: true, packages: true}, opts.phases())
}
