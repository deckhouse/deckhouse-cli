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

package modules

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/deckhouse/deckhouse-cli/internal"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/oci"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

// applyChannelAliases applies release channel tags to images with exact tag constraints
func (svc *Service) applyChannelAliases(moduleName string) error {
	constraint, ok := svc.options.Filter.GetConstraint(moduleName)
	if !ok || !constraint.IsExact() {
		return nil
	}

	moduleLayout := svc.layout.Module(moduleName)
	if moduleLayout == nil || moduleLayout.ModulesReleaseChannels == nil {
		return nil
	}

	exacts := selection.ExactConstraintsOf(constraint)

	// A single pinned tag without an explicit +channel suffix is published to
	// every release channel (the historical --deckhouse-tag-like behaviour).
	// When several tags are pinned at once, propagating each to all channels
	// would just clobber one another, so only tags that name their own channel
	// (=vX.Y.Z+stable) are aliased; the rest are simply pulled as-is.
	propagateToAllChannels := len(exacts) == 1 && !exacts[0].HasChannelAlias()

	for _, exact := range exacts {
		desc, err := oci.FindImageDescriptorByTag(moduleLayout.ModulesReleaseChannels.Path(), exact.Tag())
		if err != nil {
			if errors.Is(err, oci.ErrImageNotFound) {
				continue
			}

			return fmt.Errorf("find image for channel alias: %w", err)
		}

		var channels []string

		switch {
		case exact.HasChannelAlias():
			channels = []string{exact.Channel()}
		case propagateToAllChannels:
			channels = append(internal.GetAllDefaultReleaseChannels(), internal.LTSChannel)
		}

		for _, channel := range channels {
			if err := oci.TagImage(moduleLayout.ModulesReleaseChannels.Path(), desc.Digest, channel); err != nil {
				return fmt.Errorf("tag channel alias: %w", err)
			}
		}
	}

	return nil
}

func (svc *Service) packModules(ctx context.Context, modules []moduleData) error {
	logger := svc.userLogger

	bundleDir := svc.options.BundleDir
	bundleChunkSize := svc.options.BundleChunkSize

	for _, module := range modules {
		// Honor cancellation between modules so a Ctrl+C during the pack
		// phase doesn't keep producing more (potentially useless) tars.
		if err := ctx.Err(); err != nil {
			return err
		}

		pkgName := "module-" + module.name + ".tar"

		moduleLayout := svc.layout.Module(module.name)
		if moduleLayout == nil {
			return fmt.Errorf("no layout found for module %s", module.name)
		}

		// Skip modules that produced no images silently to avoid spamming
		// the user with "Pack/Skipping/succeeded" triples for empty layouts.
		if !moduleLayout.HasImages() {
			continue
		}

		if err := logger.Process("Pack "+pkgName, func() error {
			// Pack from the module's working directory with prefix to create correct registry structure.
			// This ensures the tar contains paths like "modules/<name>/index.json" instead of just "index.json".
			moduleDir := filepath.Join(svc.layout.workingDir, module.name)
			tarPrefix := filepath.Join("modules", module.name)

			return archive.Bundle(ctx, bundleDir, pkgName, bundleChunkSize, func(w io.Writer) error {
				return bundle.PackOCI(ctx, w, archive.Source{Dir: moduleDir, Prefix: tarPrefix})
			})
		}); err != nil {
			return err
		}
	}

	return nil
}

func getModuleNames(modules []moduleData) []string {
	names := make([]string, len(modules))
	for i, m := range modules {
		names[i] = m.name
	}

	return names
}

func createOCIImageLayoutsForModules(
	rootFolder string,
	modules []string,
) (*ModulesImageLayouts, error) {
	layouts := NewModulesImageLayouts(rootFolder)

	for _, moduleName := range modules {
		moduleLayouts, err := createOCIImageLayoutsForModule(
			filepath.Join(rootFolder, moduleName),
		)
		if err != nil {
			return nil, fmt.Errorf("create OCI image layouts for module %s: %w", moduleName, err)
		}

		layouts.list[moduleName] = moduleLayouts
	}

	return layouts, nil
}

func createOCIImageLayoutsForModule(
	rootFolder string,
) (*ImageLayouts, error) {
	layouts := NewImageLayouts(rootFolder)

	// Only create layouts for main module and release channels.
	// Extra image layouts are created dynamically when extra images are discovered.
	mirrorTypes := []internal.MirrorType{
		internal.MirrorTypeModules,
		internal.MirrorTypeModulesReleaseChannels,
	}

	for _, mtype := range mirrorTypes {
		err := layouts.setLayoutByMirrorType(rootFolder, mtype)
		if err != nil {
			return nil, fmt.Errorf("set layout by mirror type %v: %w", mtype, err)
		}
	}

	return layouts, nil
}
