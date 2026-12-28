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

package push

import (
	"path"
	"strings"

	client "github.com/deckhouse/deckhouse/pkg/registry"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/pkg"
	pkgclient "github.com/deckhouse/deckhouse-cli/pkg/registry/client"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

// modulesPathReport resolves the target modules path for the push summary,
// honoring --modules-path-suffix.
func (svc *Service) modulesPathReport() bundle.ModulesPathReport {
	return bundle.BuildModulesPathReport(svc.client.GetRegistry(), svc.options.ModulesPathSuffix)
}

type destination struct {
	root bool
	path string
}

// route uses the original layout to choose the base before rewriting modules.
// A modules suffix such as "installer" must never change the edition scope.
func route(layout, modulesSuffix string) destination {
	first, rest, _ := strings.Cut(layout, "/")
	switch first {
	case internal.InstallerSegment, internal.D8CLISegment:
		return destination{root: true, path: layout}
	case internal.ModulesSegment:
		base := registryservice.NormalizeModulesPath(modulesSuffix)
		if rest != "" {
			base = path.Join(base, rest)
		}

		return destination{path: base}
	default:
		return destination{path: layout}
	}
}

func (svc *Service) destinationClient(layout string) client.Client {
	dst := route(layout, svc.options.ModulesPathSuffix)

	base := svc.client
	if dst.root {
		base = svc.rootClient
	}

	return base.WithSegment(pkgclient.PathToSegments(dst.path)...)
}

// SplitTargetEdition splits the repo path of a push target into the root
// above the edition and the edition the path ends with:
//
//	/deckhouse/ee  ->  /deckhouse, ee
//
// Any other path comes back unchanged, with NoEdition. That includes a path
// whose only segment is an edition, like "/ee": its root would be the bare
// registry host, so the path names a project that happens to be called "ee",
// not an edition repo. The in-cluster registry-packages-proxy applies the same
// rule when it looks for deckhouse-cli above a cluster's edition repo.
func SplitTargetEdition(repoPath string) (string, pkg.Edition) {
	rootPath, last := path.Split(strings.TrimRight(repoPath, "/"))
	rootPath = strings.TrimRight(rootPath, "/")

	edition := pkg.Edition(last)
	if !edition.IsValid() || rootPath == "" {
		return repoPath, pkg.NoEdition
	}

	return rootPath, edition
}
