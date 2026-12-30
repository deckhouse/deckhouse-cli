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

package view

import (
	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
)

var styles = [...]struct{ color, symbol, label string }{
	converge.Failed:  {termview.Red, "×", "error"},
	converge.Running: {termview.Green, "●", "running"},
	converge.Waiting: {termview.Yellow, "○", "waiting"},
}

func nameStyle(p termview.Palette, n *node) string {
	if p != termview.FullColor {
		return ""
	}

	color := styles[n.pkg.State()].color
	if n.depth == 0 {
		return "1;" + color
	}

	return color
}
