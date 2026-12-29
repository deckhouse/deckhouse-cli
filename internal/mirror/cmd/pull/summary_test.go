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

package pull

import (
	"strings"
	"testing"
	"time"

	"github.com/fatih/color"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/pull"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/testkit"
)

func TestRenderPullSummary(t *testing.T) {
	// Make the bold header deterministic across TTY/non-TTY test runs.
	color.NoColor = true

	manyModules := make([]pull.ModuleStat, 0, 20)
	for i := range 20 {
		manyModules = append(manyModules, pull.ModuleStat{Name: "mod" + string(rune('a'+i)), Images: i + 1})
	}

	tests := []struct {
		name         string
		summary      *pull.Summary
		verbose      bool
		contains     []string
		notContains  []string
		skippedCount int // -1 to skip the assertion
	}{
		{
			name: "real pull verbose lists modules and packages",
			summary: &pull.Summary{
				Elapsed:   14*time.Minute + 32*time.Second,
				Platform:  pull.ComponentStats{Attempted: true, Images: 412},
				Installer: pull.ComponentStats{Attempted: true, Images: 3},
				Security:  pull.SecurityStats{Attempted: true, Available: true, Databases: 4, AvailableDatabases: 4},
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 100,
					Modules: []pull.ModuleStat{
						{Name: "commander", Images: 57},
						{Name: "console", Images: 43},
					},
				},
				Packages: pull.PackagesStats{
					Attempted:   true,
					TotalImages: 30,
					Packages: []pull.PackageStat{
						{Name: "scanner", Images: 30, Versions: []string{"v1.45.2"}},
					},
				},
				Bundle: bundle.Stats{
					TotalBytes: 9_800_000_000,
					Files: []bundle.File{
						{Name: "module-commander.tar", Bytes: 801_500_000, Chunks: 2},
						{Name: "platform.tar", Bytes: 3_100_000_000},
					},
				},
			},
			verbose: true,
			contains: []string{
				"Pull summary",
				"Platform:", "included",
				"Installer:",
				"Security:", "4/4 databases",
				"Modules:    2",
				"commander", "console",
				"Packages:   1",
				"scanner", "[v1.45.2]",
				"Bundle artifacts (3 files)", // 2 chunks + 1 single tar
				"(2 chunks)",
				"TOTAL",
				"Elapsed: 14m32s",
			},
			notContains:  []string{"dry-run", "skipped", "cancelled", "images"},
			skippedCount: 0,
		},
		{
			name: "platform releases shown on the platform line",
			summary: &pull.Summary{
				Platform: pull.ComponentStats{
					Attempted: true, Images: 327,
					Versions: []string{"v1.69.0"},
					Channels: []string{"alpha", "beta", "early-access", "stable", "rock-solid"},
				},
			},
			verbose: false,
			contains: []string{
				"v1.69.0 (5 channels)",
			},
			// No Edition set -> no Edition line.
			notContains:  []string{"327", "Edition"},
			skippedCount: -1,
		},
		{
			name: "edition shown above platform when known",
			summary: &pull.Summary{
				Edition:  "ce",
				Platform: pull.ComponentStats{Attempted: true, Versions: []string{"v1.75.9"}, Channels: []string{"a", "b", "c", "d", "e"}},
			},
			verbose: false,
			contains: []string{
				"Edition:", "CE", // uppercased for display
				"v1.75.9 (5 channels)",
			},
			skippedCount: -1,
		},
		{
			name: "module versions listed per module in verbose",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 84,
					TotalVEX:    17,
					Modules: []pull.ModuleStat{
						{Name: "code", Images: 84, VEX: 17, Versions: []string{"v1.10.3", "v1.9.16"}},
					},
				},
			},
			verbose: true,
			contains: []string{
				"code", "[v1.10.3, v1.9.16]", "(17 VEX)", "17 VEXes",
			},
			notContains:  []string{"84", "images", "including"},
			skippedCount: -1,
		},
		{
			name: "module versions are sorted newest-first by semver",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 14,
					Modules: []pull.ModuleStat{
						// Resolved in arbitrary order; must render sorted, newest first.
						{Name: "code", Images: 14, Versions: []string{"v1.5.4", "v10.0.1", "v1.10.3", "v1.9.16"}},
					},
				},
			},
			verbose:      true,
			contains:     []string{"[v10.0.1, v1.10.3, v1.9.16, v1.5.4]"},
			skippedCount: -1,
		},
		{
			name: "default hides per-module breakdown",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 100,
					Modules: []pull.ModuleStat{
						{Name: "commander", Images: 57},
						{Name: "console", Images: 43},
					},
				},
			},
			verbose: false,
			contains: []string{
				"Modules:    2",
			},
			// Without --verbose-summary the individual module names must not appear.
			notContains:  []string{"commander", "console", "images"},
			skippedCount: -1,
		},
		{
			name: "verbose lists every module without truncation",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 210,
					Modules:     manyModules,
				},
			},
			verbose: true,
			contains: []string{
				"Modules:    20",
				"moda", "modt", // first and last of the 20
			},
			notContains:  []string{"more modules", "images"},
			skippedCount: -1,
		},
		{
			name: "dry-run, security unavailable",
			summary: &pull.Summary{
				DryRun:    true,
				Elapsed:   22 * time.Second,
				Platform:  pull.ComponentStats{Attempted: true, Images: 412},
				Installer: pull.ComponentStats{Attempted: true, Images: 1},
				Security:  pull.SecurityStats{Attempted: true, Available: false, AvailableDatabases: 4},
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 356,
					Modules:     []pull.ModuleStat{{Name: "commander", Images: 18}},
				},
			},
			contains: []string{
				"Pull plan (dry-run)",
				"not available in this edition",
				"No bundle was written (dry-run). Registry metadata may have been downloaded.",
			},
			notContains:  []string{"Bundle artifacts", "databases", "4/4"},
			skippedCount: -1,
		},
		{
			name: "skipped categories",
			summary: &pull.Summary{
				Platform:  pull.ComponentStats{Skipped: true},
				Installer: pull.ComponentStats{Attempted: true, Images: 2},
				Security:  pull.SecurityStats{Skipped: true},
				Modules:   pull.ModulesStats{Skipped: true},
				Packages:  pull.PackagesStats{Skipped: true},
			},
			contains: []string{
				"Platform:", "Security:", "Modules:", "Packages:",
				"Installer:", "included",
			},
			skippedCount: 4, // Platform, Security, Modules, Packages
		},
		{
			name: "zero modules and packages attempted",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 0,
					Modules:     []pull.ModuleStat{},
				},
				Packages: pull.PackagesStats{
					Attempted:   true,
					TotalImages: 0,
					Packages:    []pull.PackageStat{},
				},
			},
			contains:     []string{"Modules:    0", "Packages:   0"},
			notContains:  []string{"skipped", "more modules", "more packages", "images"},
			skippedCount: 0,
		},
		{
			name: "vex present, verbose shows per-module VEX",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 100,
					TotalVEX:    12,
					Modules: []pull.ModuleStat{
						{Name: "commander", Images: 57, VEX: 12},
						{Name: "console", Images: 43, VEX: 0},
					},
				},
			},
			verbose: true,
			contains: []string{
				"Modules:    2", "12 VEXes",
				"commander", "(12 VEX)",
			},
			// console has 0 VEX -> no per-module VEX note for it.
			notContains:  []string{"(0 VEX)", "images", "including"},
			skippedCount: -1,
		},
		{
			name: "vex absent omits the parenthetical",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:   true,
					TotalImages: 100,
					TotalVEX:    0,
					Modules:     []pull.ModuleStat{{Name: "commander", Images: 57}},
				},
			},
			verbose:      true,
			contains:     []string{"Modules:    1"},
			notContains:  []string{"VEX", "including", "images"},
			skippedCount: -1,
		},
		{
			name: "only extra images",
			summary: &pull.Summary{
				Modules: pull.ModulesStats{
					Attempted:       true,
					OnlyExtraImages: true,
					TotalImages:     12,
					Modules:         []pull.ModuleStat{{Name: "commander", Images: 12}},
				},
			},
			contains:     []string{"Modules:    1", "extra images only"},
			skippedCount: -1,
		},
		{
			name: "package versions and VEX listed per package in verbose",
			summary: &pull.Summary{
				Packages: pull.PackagesStats{
					Attempted:   true,
					TotalImages: 84,
					TotalVEX:    9,
					Packages: []pull.PackageStat{
						{Name: "scanner", Images: 60, VEX: 9, Versions: []string{"v2.1.0", "v2.0.3"}},
						{Name: "console", Images: 24, VEX: 0, Versions: []string{"v1.45.2"}},
					},
				},
			},
			verbose: true,
			contains: []string{
				"Packages:   2", "9 VEXes",
				"scanner", "[v2.1.0, v2.0.3]", "(9 VEX)",
				"console", "[v1.45.2]",
			},
			// No image counts; console has 0 VEX -> no per-package VEX note for it.
			notContains:  []string{"84", "(0 VEX)", "images", "including"},
			skippedCount: -1,
		},
		{
			name: "package versions are sorted newest-first by semver",
			summary: &pull.Summary{
				Packages: pull.PackagesStats{
					Attempted:   true,
					TotalImages: 5,
					Packages: []pull.PackageStat{
						// Resolved in arbitrary order; must render sorted, newest first.
						{Name: "scanner", Images: 5, Versions: []string{"v1.5.4", "v10.0.1", "v1.10.3", "v1.9.16"}},
					},
				},
			},
			verbose:      true,
			contains:     []string{"[v10.0.1, v1.10.3, v1.9.16, v1.5.4]"},
			skippedCount: -1,
		},
		{
			name: "only extra packages",
			summary: &pull.Summary{
				Packages: pull.PackagesStats{
					Attempted:       true,
					OnlyExtraImages: true,
					TotalImages:     8,
					Packages:        []pull.PackageStat{{Name: "scanner", Images: 8}},
				},
			},
			contains:     []string{"Packages:   1", "extra images only"},
			skippedCount: -1,
		},
		{
			name: "packages skipped while other phases never ran",
			summary: &pull.Summary{
				Packages: pull.PackagesStats{Skipped: true},
			},
			// Packages: skipped; the other phases are zero-valued -> "not pulled".
			contains:     []string{"Packages:", "skipped"},
			notContains:  []string{"Packages:   0"},
			skippedCount: 1,
		},
		{
			name: "cancelled partial",
			summary: &pull.Summary{
				Cancelled: true,
				Elapsed:   3 * time.Minute,
				Platform:  pull.ComponentStats{Attempted: true, Images: 10, Versions: []string{"v1.69.0"}},
				// Installer / Security / Modules never ran -> "not pulled".
			},
			contains: []string{
				"Pull was cancelled; the above reflects what completed.",
				"not pulled",
			},
			// A phase that never ran must not masquerade as available/empty.
			notContains:  []string{"not available in this edition", "Modules:    0"},
			skippedCount: -1,
		},
		{
			name: "hard failure renders partial summary in failed state",
			summary: &pull.Summary{
				Failed:   true,
				Elapsed:  5 * time.Minute,
				Platform: pull.ComponentStats{Attempted: true, Versions: []string{"v1.69.0"}, Channels: []string{"stable"}},
				// Installer / Security / Modules never ran -> "not pulled".
			},
			contains: []string{
				"Pull failed",
				"v1.69.0",
				"not pulled",
				"Pull failed; the above reflects what completed before the error.",
			},
			notContains:  []string{"Pull summary", "included", "not available in this edition"},
			skippedCount: -1,
		},
		{
			name: "cancelled during dry-run shows cancellation, not the dry-run footer",
			summary: &pull.Summary{
				DryRun:    true,
				Cancelled: true,
				Elapsed:   2 * time.Second,
				Platform:  pull.ComponentStats{Attempted: true, Versions: []string{"v1.69.0"}},
			},
			// Ctrl+C during a dry-run sets both flags; cancellation must win the footer.
			contains:     []string{"Pull was cancelled; the above reflects what completed."},
			notContains:  []string{"No bundle was written (dry-run). Registry metadata may have been downloaded."},
			skippedCount: -1,
		},
		{
			name: "everything skipped renders seven skipped lines and no body",
			summary: &pull.Summary{
				Platform:     pull.ComponentStats{Skipped: true},
				Installer:    pull.ComponentStats{Skipped: true},
				Security:     pull.SecurityStats{Skipped: true},
				Modules:      pull.ModulesStats{Skipped: true},
				Packages:     pull.PackagesStats{Skipped: true},
				DeckhouseCLI: pull.DeckhouseCLIStats{Skipped: true},
				Plugins:      pull.PluginsStats{Skipped: true},
			},
			contains:     []string{"Platform:", "Installer:", "Security:", "Modules:", "Packages:", "d8 dist:", "d8 plugins:"},
			notContains:  []string{"Bundle artifacts", "VEX", "not pulled"},
			skippedCount: 7,
		},
		{
			name: "moved modules path with modules pulled is warned about",
			summary: &pull.Summary{
				Platform: pull.ComponentStats{Attempted: true, Versions: []string{"v1.69.0"}},
				Modules: pull.ModulesStats{
					Attempted: true,
					Modules:   []pull.ModuleStat{{Name: "console", Images: 1}},
				},
				ModulesPath: bundle.BuildModulesPathReport("registry.deckhouse.io/deckhouse/ee", "/"),
			},
			verbose: false,
			contains: []string{
				"Warning: modules use a non-default path (--modules-path-suffix)",
				"Root Segment: registry.deckhouse.io/deckhouse/ee",
				"default: registry.deckhouse.io/deckhouse/ee/modules",
			},
			// Only the moved modules path: no full layout, no other component paths.
			notContains:  []string{"Registry:", "registry.deckhouse.io/deckhouse/ee/security"},
			skippedCount: -1,
		},
		{
			name: "moved modules path but no modules pulled is silent even in verbose",
			summary: &pull.Summary{
				Platform:    pull.ComponentStats{Attempted: true, Versions: []string{"v1.69.0"}},
				Modules:     pull.ModulesStats{Attempted: true, Modules: []pull.ModuleStat{}},
				ModulesPath: bundle.BuildModulesPathReport("registry.deckhouse.io/deckhouse/ee", "/"),
			},
			verbose:      true,
			notContains:  []string{"Warning", "default:", "Registry:"},
			skippedCount: -1,
		},
		{
			name: "default modules path is silent even with modules pulled",
			summary: &pull.Summary{
				Platform: pull.ComponentStats{Attempted: true, Versions: []string{"v1.69.0"}},
				Modules: pull.ModulesStats{
					Attempted: true,
					Modules:   []pull.ModuleStat{{Name: "console", Images: 1}},
				},
				ModulesPath: bundle.BuildModulesPathReport("registry.deckhouse.io/deckhouse/ee", "/modules"),
			},
			verbose:      true,
			notContains:  []string{"Warning", "default:", "Registry:"},
			skippedCount: -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := renderPullSummary(tt.summary, tt.verbose)

			// Sanity: the block is framed.
			require.Contains(t, out, "╔══", "missing top border")
			require.Contains(t, out, "╚", "missing bottom border")

			for _, want := range tt.contains {
				require.Contains(t, out, want)
			}

			for _, notWant := range tt.notContains {
				require.NotContains(t, out, notWant)
			}

			if tt.skippedCount >= 0 {
				require.Equal(t, tt.skippedCount, strings.Count(out, "skipped"))
			}
		})
	}
}

// TestRenderPullSummary_ColorGating verifies that colour is emitted only when
// enabled and fully suppressed otherwise - the contract that keeps escape codes
// out of pipes, files, and captured logs (fatih/color flips color.NoColor from
// the stdout TTY check and NO_COLOR, which the logger writes to).
// TestRenderPullSummary_Plugins pins the plugins section: the aggregate line
// with the provenance breakdown, the module-grouped tree in verbose mode, the
// dependency nesting, and skipped plugins plus resolver warnings visible
// without verbose.
func TestRenderPullSummary_Plugins(t *testing.T) {
	color.NoColor = true

	pluginsStats := pull.PluginsStats{
		Attempted: true,
		Plugins: []pull.PluginStat{
			{
				Name:   "package",
				Images: 1,
				Versions: []pull.PluginVersionStat{{
					Version: "v0.0.34",
					Reasons: []pull.PluginReason{{Kind: "platform", Subject: "platform"}},
				}},
			},
			{
				Name:   "db-connector",
				Images: 1,
				Versions: []pull.PluginVersionStat{{
					Version: "v0.9.1",
					Reasons: []pull.PluginReason{{Kind: "dependency", Subject: "postgresql-mgr@v1.2.0", Constraint: ">=0.9.0"}},
				}},
			},
			{
				Name:   "postgresql-mgr",
				Images: 2,
				Versions: []pull.PluginVersionStat{
					{Version: "v1.2.0", Reasons: []pull.PluginReason{{Kind: "module", Subject: "postgresql", Constraint: ">=1.5.0"}}},
					{Version: "v1.1.0", Reasons: []pull.PluginReason{{Kind: "module", Subject: "postgresql", Constraint: ">=1.0.0 <1.5.0"}}},
				},
			},
			{
				Name:   "velero-helper",
				Images: 1,
				Versions: []pull.PluginVersionStat{{
					Version: "v0.3.0",
					Reasons: []pull.PluginReason{{Kind: "explicit", Subject: "--include-plugin velero-helper"}},
				}},
			},
		},
		SkippedPlugins: []pull.SkippedPluginStat{
			{Name: "backup-tool", Reason: `for module postgresql v1.0.0: requires module "postgresql" >=3.0.0`},
		},
		Warnings: []string{
			`plugin velero-helper@v0.3.0 (explicitly included): requires module "velero" which is not in the bundle; the target cluster must provide it`,
		},
		TotalImages: 5,
	}

	base := func() *pull.Summary {
		return &pull.Summary{
			Elapsed:  time.Minute,
			Platform: pull.ComponentStats{Attempted: true},
			Security: pull.SecurityStats{Attempted: true, Available: true},
			Modules:  pull.ModulesStats{Attempted: true},
			Packages: pull.PackagesStats{Attempted: true},
			Plugins:  pluginsStats,
		}
	}

	t.Run("aggregate line with provenance breakdown", func(t *testing.T) {
		out := renderPullSummary(base(), false)

		require.Contains(t, out, "d8 plugins:")
		require.Contains(t, out, "1 with the platform")
		require.Contains(t, out, "1 for modules")
		require.Contains(t, out, "1 dependency")
		require.Contains(t, out, "1 explicit")
	})

	t.Run("skips are visible without verbose", func(t *testing.T) {
		out := renderPullSummary(base(), false)

		require.Contains(t, out, "skipped: backup-tool")
		require.Contains(t, out, `requires module "postgresql" >=3.0.0`)
		require.NotContains(t, out, "└", "the tree is verbose-only")
	})

	t.Run("warnings are visible without verbose", func(t *testing.T) {
		out := renderPullSummary(base(), false)

		require.Contains(t, out, "warning: plugin velero-helper@v0.3.0 (explicitly included)")
		require.Contains(t, out, `requires module "velero" which is not in the bundle`)
	})

	t.Run("verbose renders the module-grouped tree", func(t *testing.T) {
		out := renderPullSummary(base(), true)

		require.Contains(t, out, "postgresql\n", "the module group header must be present")
		require.Contains(t, out, "postgresql-mgr")
		require.Contains(t, out, "[v1.2.0, v1.1.0]", "versions are sorted newest-first, like modules")
		require.Contains(t, out, "└ db-connector")
		require.Contains(t, out, "(dependency)")
		require.Contains(t, out, "explicit\n", "explicit-only plugins get their own group")
		require.Contains(t, out, "velero-helper")
	})

	t.Run("phase skipped renders skipped", func(t *testing.T) {
		s := base()
		s.Plugins = pull.PluginsStats{Skipped: true}

		out := renderPullSummary(s, false)
		require.Regexp(t, `d8 plugins:\s+skipped`, out)
	})

	t.Run("phase never ran renders not pulled", func(t *testing.T) {
		s := base()
		s.Plugins = pull.PluginsStats{}

		out := renderPullSummary(s, false)
		require.Regexp(t, `d8 plugins:\s+not pulled`, out)
	})

	t.Run("zero plugins render a bare count", func(t *testing.T) {
		s := base()
		s.Plugins = pull.PluginsStats{Attempted: true}

		out := renderPullSummary(s, false)
		require.Regexp(t, `d8 plugins:\s+0`, out)
	})
}

func TestRenderPullSummary_ColorGating(t *testing.T) {
	testkit.RunWithoutNoColor(t, func(t *testing.T) {
		orig := color.NoColor
		defer func() { color.NoColor = orig }()

		s := &pull.Summary{
			Security: pull.SecurityStats{Attempted: true, Available: true, Databases: 4, AvailableDatabases: 4},
			Modules: pull.ModulesStats{
				Attempted:   true,
				TotalImages: 1,
				TotalVEX:    1,
				Modules:     []pull.ModuleStat{{Name: "code", Images: 1, VEX: 1, Versions: []string{"v1.0.0"}}},
			},
		}

		color.NoColor = false
		require.Contains(t, renderPullSummary(s, true), "\x1b[",
			"ANSI escape codes must be present when colour is enabled")

		color.NoColor = true
		require.NotContains(t, renderPullSummary(s, true), "\x1b[",
			"no ANSI escape codes when colour is disabled (NO_COLOR / non-TTY / piped)")
	})
}

func TestHumanSize(t *testing.T) {
	cases := map[int64]string{
		0:             "0 B",
		-5:            "-5 B", // negatives fall through the < 1024 branch unchanged
		512:           "512 B",
		1023:          "1023 B",
		1024:          "1.0 KiB",
		1536:          "1.5 KiB",
		1024 * 1024:   "1.0 MiB",
		3_100_000_000: "2.9 GiB",
		1 << 40:       "1.0 TiB",
		1 << 50:       "1.0 PiB",
		1 << 60:       "1.0 EiB", // top of the KMGTPE unit string
	}

	for in, want := range cases {
		require.Equal(t, want, humanSize(in))
	}
}

func TestFormatDuration(t *testing.T) {
	cases := map[time.Duration]string{
		0:                               "0s",
		500 * time.Millisecond:          "500ms", // sub-second keeps ms precision
		time.Second:                     "1s",
		1500 * time.Millisecond:         "2s", // rounds to the nearest second
		14*time.Minute + 32*time.Second: "14m32s",
		1*time.Hour + 47*time.Minute:    "1h47m0s",
	}

	for in, want := range cases {
		require.Equal(t, want, formatDuration(in))
	}
}

func TestSortVersions(t *testing.T) {
	cases := []struct {
		name string
		in   []string
		want []string
	}{
		{"empty", nil, nil},
		{"single", []string{"v1.2.3"}, []string{"v1.2.3"}},
		{"semver newest-first, numeric not lexical", []string{"v1.9.16", "v1.10.3", "v1.5.4"}, []string{"v1.10.3", "v1.9.16", "v1.5.4"}},
		{"major jump", []string{"v1.10.3", "v10.0.1", "v1.5.4"}, []string{"v10.0.1", "v1.10.3", "v1.5.4"}},
		{"all non-semver sort lexically", []string{"release-b", "release-a", "custom"}, []string{"custom", "release-a", "release-b"}},
		{"mixed: semver first (desc), non-semver after (lexical)", []string{"latest", "v1.2.3", "edge", "v2.0.0"}, []string{"v2.0.0", "v1.2.3", "edge", "latest"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sortVersions(tc.in))
		})
	}
}

// TestConfigureSummaryColor verifies the env-var precedence that re-enables
// colour for intentional piping: NO_COLOR wins over FORCE_COLOR / CLICOLOR_FORCE.
func TestConfigureSummaryColor(t *testing.T) {
	cases := []struct {
		name             string
		noColor          string
		forceColor       string
		cliColorForce    string
		startNoColor     bool
		wantNoColorAfter bool
	}{
		{name: "FORCE_COLOR re-enables colour", forceColor: "1", startNoColor: true, wantNoColorAfter: false},
		{name: "CLICOLOR_FORCE re-enables colour", cliColorForce: "1", startNoColor: true, wantNoColorAfter: false},
		{name: "NO_COLOR wins over FORCE_COLOR", noColor: "1", forceColor: "1", startNoColor: true, wantNoColorAfter: true},
		{name: "no env vars leaves it untouched", startNoColor: true, wantNoColorAfter: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NO_COLOR", tc.noColor)
			t.Setenv("FORCE_COLOR", tc.forceColor)
			t.Setenv("CLICOLOR_FORCE", tc.cliColorForce)

			orig := color.NoColor
			defer func() { color.NoColor = orig }()

			color.NoColor = tc.startNoColor
			configureSummaryColor()
			require.Equal(t, tc.wantNoColorAfter, color.NoColor)
		})
	}
}

func TestPhysicalFileCount(t *testing.T) {
	cases := []struct {
		name  string
		files []bundle.File
		want  int
	}{
		{"no files", nil, 0},
		{"single tar counts as one", []bundle.File{{Name: "platform.tar"}}, 1},
		{"chunks=1 counts as one chunk", []bundle.File{{Name: "a.tar", Chunks: 1}}, 1},
		{
			name: "mix of single and chunked",
			files: []bundle.File{
				{Name: "platform.tar"},            // single -> 1
				{Name: "module-a.tar", Chunks: 3}, // chunked -> 3
				{Name: "installer.tar"},           // single -> 1
			},
			want: 5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, physicalFileCount(bundle.Stats{Files: tc.files}))
		})
	}
}

// TestRenderPullSummary_PlatformPluginGroup: plugins that ship with the platform get
// their own tree group, rendered before the module groups - they are in every bundle
// that carries the platform, so they are not "other".
func TestRenderPullSummary_PlatformPluginGroup(t *testing.T) {
	color.NoColor = true

	summary := &pull.Summary{
		Elapsed:  time.Minute,
		Platform: pull.ComponentStats{Attempted: true},
		Security: pull.SecurityStats{Attempted: true, Available: true},
		Modules:  pull.ModulesStats{Attempted: true},
		Packages: pull.PackagesStats{Attempted: true},
		Plugins: pull.PluginsStats{
			Attempted: true,
			Plugins: []pull.PluginStat{
				{
					Name:   "system",
					Images: 1,
					Versions: []pull.PluginVersionStat{{
						Version: "v1.2.0",
						Reasons: []pull.PluginReason{{Kind: "platform", Subject: "platform"}},
					}},
				},
				{
					Name:   "postgresql-mgr",
					Images: 1,
					Versions: []pull.PluginVersionStat{{
						Version: "v1.2.0",
						Reasons: []pull.PluginReason{{Kind: "module", Subject: "postgresql", Constraint: ">=1.5.0"}},
					}},
				},
			},
			TotalImages: 2,
		},
	}

	out := renderPullSummary(summary, true)

	require.Contains(t, out, "platform")
	require.Contains(t, out, "system")
	require.Less(t, strings.Index(out, "platform\n"), strings.Index(out, "postgresql\n"),
		"the platform group leads the module groups")
}
