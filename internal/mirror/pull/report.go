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
	"github.com/deckhouse/deckhouse-cli/internal/mirror/dist"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/modules"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/packages"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/security"
)

func toSecurityStats(s security.SecurityStats) SecurityStats {
	return SecurityStats{
		Attempted:          s.Attempted,
		Available:          s.Available,
		Databases:          s.Databases,
		AvailableDatabases: s.AvailableDatabases,
	}
}

func toModulesStats(s modules.ModulesStats) ModulesStats {
	mods := make([]ModuleStat, 0, len(s.Modules))
	for _, m := range s.Modules {
		mods = append(mods, ModuleStat{Name: m.Name, Images: m.Images, VEX: m.VEX, Versions: m.Versions})
	}

	return ModulesStats{
		Attempted:       s.Attempted,
		OnlyExtraImages: s.OnlyExtraImages,
		Modules:         mods,
		TotalImages:     s.TotalImages,
		TotalVEX:        s.TotalVEX,
	}
}

func toDeckhouseCLIStats(s dist.CLIStats) DeckhouseCLIStats {
	return DeckhouseCLIStats{
		Attempted:  s.Attempted,
		Version:    s.Version,
		Images:     s.Images,
		SkipReason: s.SkipReason,
	}
}

func toPluginsStats(s dist.PluginsStats) PluginsStats {
	stats := PluginsStats{
		Attempted:   s.Attempted,
		Warnings:    s.Warnings,
		TotalImages: s.TotalImages,
	}

	for _, p := range s.Plugins {
		versions := make([]PluginVersionStat, 0, len(p.Versions))

		for _, v := range p.Versions {
			reasons := make([]PluginReason, 0, len(v.Reasons))
			for _, r := range v.Reasons {
				reasons = append(reasons, PluginReason{Kind: r.Kind.String(), Subject: r.Subject, Constraint: r.Constraint})
			}

			versions = append(versions, PluginVersionStat{Version: v.Version, Reasons: reasons})
		}

		stats.Plugins = append(stats.Plugins, PluginStat{Name: p.Name, Images: p.Images, Versions: versions})
	}

	for _, skip := range s.Skipped {
		stats.SkippedPlugins = append(stats.SkippedPlugins, SkippedPluginStat{Name: skip.Name, Reason: skip.Reason})
	}

	return stats
}

func toPackagesStats(s packages.PackagesStats) PackagesStats {
	pkgs := make([]PackageStat, 0, len(s.Packages))
	for _, p := range s.Packages {
		pkgs = append(pkgs, PackageStat{Name: p.Name, Images: p.Images, VEX: p.VEX, Versions: p.Versions})
	}

	return PackagesStats{
		Attempted:       s.Attempted,
		OnlyExtraImages: s.OnlyExtraImages,
		Packages:        pkgs,
		TotalImages:     s.TotalImages,
		TotalVEX:        s.TotalVEX,
	}
}
