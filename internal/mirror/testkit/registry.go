// Copyright 2026 Flant JSC
// SPDX-License-Identifier: Apache-2.0

package testkit

import (
	"encoding/base64"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"

	"github.com/deckhouse/deckhouse/pkg/registry/fake"
)

const pluginsCatalogRepo = "deckhouse-cli/plugins"

// versionImage builds a minimal module image the modules phase can read:
// version.json plus the OCI version label.
func versionImage(version string) v1.Image {
	return fake.NewImageBuilder().
		WithFile("version.json", `{"version":"`+version+`"}`).
		WithLabel("org.opencontainers.image.version", version).
		MustBuild()
}

// AddModule populates the registry with one module's worth of refs, the same
// shape the modules phase discovers against a real registry:
//
//	modules:<name>                    - modules-list entry
//	modules/<name>:<v>                - one image per distinct channel version
//	modules/<name>/release:<channel>  - the given release channels
//	modules/<name>/release:<v>        - version-tagged release images
//
// channels maps a release-channel tag to the version it points at; the
// module's bundled versions are exactly the distinct channel versions.
// Channels absent from the map are tolerated by the modules phase.
func AddModule(reg *fake.Registry, name string, channels map[string]string) {
	versions := make(map[string]struct{}, len(channels))

	for channel, version := range channels {
		reg.MustAddImage("modules/"+name+"/release", channel, versionImage(version))
		versions[version] = struct{}{}
	}

	for version := range versions {
		reg.MustAddImage("modules/"+name, version, versionImage(version))
		reg.MustAddImage("modules/"+name+"/release", version, versionImage(version))
	}

	reg.MustAddImage("modules", name, fake.NewImageBuilder().WithFile("name", name).MustBuild())
}

// AddPluginVersion publishes one plugin version with the given contract JSON
// (base64-encoded into the "contract" annotation) plus the catalog's
// directory-as-tags name entry.
func AddPluginVersion(reg *fake.Registry, name, tag, contractJSON string) {
	img := fake.NewImageBuilder().WithFile("plugin", "binary-"+name+"-"+tag).MustBuild()

	encoded := base64.StdEncoding.EncodeToString([]byte(contractJSON))
	annotated := mutate.Annotations(img, map[string]string{"contract": encoded}).(v1.Image)

	reg.MustAddImage(pluginsCatalogRepo+"/"+name, tag, annotated)
	reg.MustAddImage(pluginsCatalogRepo, name, fake.NewImageBuilder().WithFile("name", name).MustBuild())
}
