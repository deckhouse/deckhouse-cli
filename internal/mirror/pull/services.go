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
	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/dist"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/installer"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/modules"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/packages"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/platform"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/security"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/log"
	registryservice "github.com/deckhouse/deckhouse-cli/pkg/registry/service"
)

func NewService(
	registryService *registryservice.Service,
	tmpDir string,
	targetTag string,
	options *Options,
	logger *dkplog.Logger,
	userLogger *log.SLogger,
) *Service {
	if options == nil {
		options = &Options{}
	}

	return &Service{
		registry:   registryService,
		workingDir: tmpDir,
		targetTag:  targetTag,
		options:    *options,
		logger:     logger,
		userLogger: userLogger,
	}
}

func (svc *Service) newPlatform() *platform.Service {
	return platform.NewService(svc.registry, svc.workingDir, &platform.Options{
		SinceVersion:      svc.options.SinceVersion,
		TargetTag:         svc.targetTag,
		IncludeConstraint: svc.options.PlatformConstraint,
		BundleDir:         svc.options.BundleDir,
		NoTar:             svc.options.NoTar,
		BundleChunkSize:   svc.options.BundleChunkSize,
		IgnoreSuspend:     svc.options.IgnoreSuspend,
		SkipVexImages:     svc.options.SkipVexImages,
		Timeout:           svc.options.Timeout,
		DryRun:            svc.options.DryRun,
		ProxyRegistry:     svc.options.ProxyRegistry,
	}, svc.logger, svc.userLogger)
}

func (svc *Service) newInstaller() *installer.Service {
	return installer.NewService(svc.registry, svc.workingDir, &installer.Options{
		TargetTag:       svc.options.InstallerTag,
		BundleDir:       svc.options.BundleDir,
		NoTar:           svc.options.NoTar,
		BundleChunkSize: svc.options.BundleChunkSize,
		Timeout:         svc.options.Timeout,
		DryRun:          svc.options.DryRun,
	}, svc.logger, svc.userLogger)
}

func (svc *Service) newSecurity() *security.Service {
	return security.NewService(svc.registry, svc.workingDir, &security.Options{
		BundleDir:       svc.options.BundleDir,
		NoTar:           svc.options.NoTar,
		BundleChunkSize: svc.options.BundleChunkSize,
		Timeout:         svc.options.Timeout,
		DryRun:          svc.options.DryRun,
	}, svc.logger, svc.userLogger)
}

func (svc *Service) newModules() *modules.Service {
	return modules.NewService(svc.registry, svc.workingDir, &modules.Options{
		Filter:          svc.options.ModuleFilter,
		OnlyExtraImages: svc.options.OnlyExtraImages,
		SkipVexImages:   svc.options.SkipVexImages,
		BundleDir:       svc.options.BundleDir,
		NoTar:           svc.options.NoTar,
		BundleChunkSize: svc.options.BundleChunkSize,
		Timeout:         svc.options.Timeout,
		DryRun:          svc.options.DryRun,
		ProxyRegistry:   svc.options.ProxyRegistry,
	}, svc.logger, svc.userLogger)
}

func (svc *Service) newPackages() *packages.Service {
	return packages.NewService(svc.registry, svc.workingDir, &packages.Options{
		Filter:          svc.options.PackageFilter,
		OnlyExtraImages: svc.options.OnlyExtraImages,
		SkipVexImages:   svc.options.SkipVexImages,
		BundleDir:       svc.options.BundleDir,
		NoTar:           svc.options.NoTar,
		BundleChunkSize: svc.options.BundleChunkSize,
		Timeout:         svc.options.Timeout,
		DryRun:          svc.options.DryRun,
		ProxyRegistry:   svc.options.ProxyRegistry,
	}, svc.logger, svc.userLogger)
}

func (svc *Service) newDist() *dist.Service {
	return dist.NewService(svc.registry, svc.workingDir, &dist.Options{
		CLITag:          svc.options.DeckhouseCLITag,
		Filter:          svc.options.PluginFilter,
		Builtins:        builtinsSet(svc.options.PluginBuiltins),
		BundleDir:       svc.options.BundleDir,
		NoTar:           svc.options.NoTar,
		BundleChunkSize: svc.options.BundleChunkSize,
		DryRun:          svc.options.DryRun,
		ProxyRegistry:   svc.options.ProxyRegistry,
	}, svc.logger, svc.userLogger)
}
