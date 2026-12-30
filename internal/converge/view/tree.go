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
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
)

type node struct {
	name     string
	pkg      converge.Package
	children []*node
	depth    int
	height   int
}

// forest keeps each package under its deepest visible blocker. Ties go by name.
func forest(packages map[string]converge.Package) ([]*node, error) {
	var roots []*node

	nodes := make(map[string]*node, len(packages))

	var visit func(string) (*node, error)

	visit = func(name string) (*node, error) {
		if n, seen := nodes[name]; seen {
			if n == nil {
				return nil, fmt.Errorf("convergence dependency cycle at %q", name)
			}

			return n, nil
		}

		nodes[name] = nil
		n := &node{name: name, pkg: packages[name]}

		var parent *node

		for _, dep := range n.pkg.WaitsFor {
			if _, present := packages[dep]; !present {
				continue
			}

			p, err := visit(dep)
			if err != nil {
				return nil, err
			}

			if parent == nil || p.depth > parent.depth || (p.depth == parent.depth && p.name < parent.name) {
				parent = p
			}
		}

		if parent == nil {
			roots = append(roots, n)
		} else {
			n.depth = parent.depth + 1
			parent.children = append(parent.children, n)
		}

		nodes[name] = n

		return n, nil
	}

	for _, name := range slices.Sorted(maps.Keys(packages)) {
		if _, err := visit(name); err != nil {
			return nil, err
		}
	}

	// Show long chains before standalone roots. Inside a chain, short branches
	// come first so the next sibling stays in sight.
	for _, root := range roots {
		root.orderChildren()
	}

	slices.SortFunc(roots, func(a, b *node) int {
		return cmp.Or(cmp.Compare(a.pkg.State(), b.pkg.State()), cmp.Compare(b.height, a.height), cmp.Compare(a.name, b.name))
	})

	return roots, nil
}

func (n *node) orderChildren() {
	for _, child := range n.children {
		child.orderChildren()
		n.height = max(n.height, child.height+1)
	}

	slices.SortFunc(n.children, func(a, b *node) int {
		return cmp.Or(cmp.Compare(a.pkg.State(), b.pkg.State()), cmp.Compare(a.height, b.height), cmp.Compare(a.name, b.name))
	})
}

// The continuation carries the vertical lines of every unfinished branch.
// A long diagnostic never changes the indentation of the next node.
func (r *renderer) branch(n *node, guide, continuation string) {
	pad := continuation + "  "
	if len(n.children) > 0 {
		pad = continuation + "│ "
	}

	r.row(n, guide, pad)

	// Bound the indentation of very deep trees on narrow screens.
	prefix := continuation
	if len([]rune(prefix))+2 > max(4, r.Width/3) {
		prefix = "… " + string([]rune(prefix)[4:])
	}

	for i, child := range n.children {
		arm, below := "├─", "│ "
		if i == len(n.children)-1 {
			arm, below = "└─", "  "
		}

		r.branch(child, prefix+arm, prefix+below)
	}
}
