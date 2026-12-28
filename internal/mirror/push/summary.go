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

package push

import (
	"time"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

// Summary is the end-of-push accounting handed to the renderer. Push has no
// per-image or version detail, so it reports which components the bundle carried
// and how many module/package repositories and security databases were pushed.
type Summary struct {
	// Cancelled marks a graceful interrupt (Ctrl+C); the summary reflects what
	// completed before it.
	Cancelled bool
	// Failed marks a hard-error abort. The summary still renders, in a FAILED
	// state. Mutually exclusive with Cancelled.
	Failed bool
	// ModulesPath is where modules were written in the target registry. The
	// summary warns about it only when the path was moved off the default and
	// modules were actually pushed. Filled by Service.
	ModulesPath bundle.ModulesPathReport
	// Elapsed is the wall-clock duration of the push, filled by Run.
	Elapsed time.Duration

	// PlatformPushed is true when platform layouts were pushed: the root images,
	// release channels, or the install / install-standalone installers.
	PlatformPushed bool
	// InstallerPushed is true when the standalone installer repo was pushed.
	InstallerPushed bool
	// SecurityDatabases is the number of security database layouts pushed.
	SecurityDatabases int
	// Modules is the number of module repositories pushed.
	Modules int
	// DeckhouseCLIPushed is true when the bundle carried the d8 binary
	// repository (deckhouse-cli itself, not the plugins catalog under it).
	DeckhouseCLIPushed bool
	// Plugins is the number of CLI plugin repositories pushed, counted from
	// the plugins index step.
	Plugins int
	// Packages is the number of package repositories pushed.
	Packages int
}
