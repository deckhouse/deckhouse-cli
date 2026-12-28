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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidationValidateSourceRegistry(t *testing.T) {
	o := newOptions()
	tests := []struct {
		name        string
		registry    string
		expectError bool
		errorMsg    string
	}{
		{
			name:        "default enterprise edition repo",
			registry:    EnterpriseEditionRepo,
			expectError: false,
		},
		{
			name:        "valid registry with host and path",
			registry:    "registry.example.com/deckhouse/ee",
			expectError: false,
		},
		{
			name:        "valid registry with port",
			registry:    "registry.example.com:8080/deckhouse/ee",
			expectError: false,
		},
		{
			name:        "invalid registry format - no host",
			registry:    "/deckhouse/ee",
			expectError: true,
			errorMsg:    "no registry host",
		},
		{
			name:        "invalid registry format - no path",
			registry:    "registry.example.com",
			expectError: true,
			errorMsg:    "is missing the repository path",
		},
		{
			name:        "host with port but no path",
			registry:    "localhost:5000",
			expectError: true,
			errorMsg:    `--source "localhost:5000" is missing the repository path: expected format registry-host[:port]/path, e.g. "localhost:5000/deckhouse/ee"`,
		},
		{
			name:        "trailing slash without path",
			registry:    "registry.example.com/",
			expectError: true,
			errorMsg:    "is missing the repository path",
		},
		{
			name:        "invalid registry - malformed",
			registry:    "invalid-registry-format",
			expectError: true,
		},
		{
			name:        "registry with invalid characters",
			registry:    "registry.example.com/path with spaces",
			expectError: true,
		},
		{
			name:        "valid registry with nested path",
			registry:    "registry.example.com/path/subpath/deckhouse",
			expectError: false,
		},
		{
			name:        "registry with IP address",
			registry:    "192.168.1.1:5000/deckhouse/ee",
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.SourceRegistryRepo = tt.registry
			err := o.validateSourceRegistry()

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationParseAndValidateParameters(t *testing.T) {
	o := newOptions()
	// Since parseAndValidateParameters calls multiple validation functions,
	// we test it by setting up valid/invalid states and checking the overall result.
	// This is more of an integration test.

	tempDir := t.TempDir()
	validBundlePath := filepath.Join(tempDir, "bundle")

	tests := []struct {
		name        string
		args        []string
		setup       func()
		expectError bool
		errorMsg    string
	}{
		{
			name: "valid parameters",
			args: []string{validBundlePath},
			setup: func() {
				o.SourceRegistryRepo = EnterpriseEditionRepo
				o.SinceVersionString = ""
				o.DeckhouseTag = ""
				o.ImagesBundleChunkSizeGB = 0
				o.TempDir = ""
				o.ImagesBundlePath = ""
			},
			expectError: false,
		},
		{
			name: "invalid source registry",
			args: []string{validBundlePath},
			setup: func() {
				o.SourceRegistryRepo = "invalid"
				o.SinceVersionString = ""
				o.DeckhouseTag = ""
				o.ImagesBundleChunkSizeGB = 0
				o.TempDir = ""
				o.ImagesBundlePath = ""
			},
			expectError: true,
		},
		{
			name: "invalid version flags",
			args: []string{validBundlePath},
			setup: func() {
				o.SourceRegistryRepo = EnterpriseEditionRepo
				o.SinceVersionString = "1.50.0"
				o.DeckhouseTag = "v1.57.3"
				o.ImagesBundleChunkSizeGB = 0
				o.TempDir = ""
				o.ImagesBundlePath = ""
			},
			expectError: true,
			errorMsg:    "ambiguous",
		},
		{
			name: "invalid bundle path - no args",
			args: []string{},
			setup: func() {
				o.SourceRegistryRepo = EnterpriseEditionRepo
				o.SinceVersionString = ""
				o.DeckhouseTag = ""
				o.ImagesBundleChunkSizeGB = 0
				o.TempDir = ""
				o.ImagesBundlePath = ""
			},
			expectError: true,
			errorMsg:    "exactly 1 argument",
		},
		{
			name: "invalid chunk size",
			args: []string{validBundlePath},
			setup: func() {
				o.SourceRegistryRepo = EnterpriseEditionRepo
				o.SinceVersionString = ""
				o.DeckhouseTag = ""
				o.ImagesBundleChunkSizeGB = -1
				o.TempDir = ""
				o.ImagesBundlePath = ""
			},
			expectError: true,
			errorMsg:    "less than zero",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			tt.setup()
			err := o.parseAndValidateParameters(nil, tt.args)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationValidateImagesBundlePathArg(t *testing.T) {
	o := newOptions()
	tempDir := t.TempDir()
	existingDir := filepath.Join(tempDir, "existing")
	existingFile := filepath.Join(tempDir, "file.txt")
	nonEmptyDir := filepath.Join(tempDir, "nonempty")
	onlyTmpDir := filepath.Join(tempDir, "onlytmp")

	// Setup test directories/files
	require.NoError(t, os.MkdirAll(existingDir, 0755))
	require.NoError(t, os.WriteFile(existingFile, []byte("test"), 0644))
	require.NoError(t, os.MkdirAll(nonEmptyDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(nonEmptyDir, "test.txt"), []byte("test"), 0644))
	require.NoError(t, os.MkdirAll(filepath.Join(onlyTmpDir, ".tmp"), 0755))

	tests := []struct {
		name        string
		args        []string
		forcePull   bool
		expectError bool
		errorMsg    string
	}{
		{
			name:        "valid new directory",
			args:        []string{filepath.Join(tempDir, "newdir")},
			forcePull:   false,
			expectError: false,
		},
		{
			name:        "existing empty directory",
			args:        []string{existingDir},
			forcePull:   false,
			expectError: false,
		},
		{
			name:        "existing file",
			args:        []string{existingFile},
			forcePull:   false,
			expectError: true,
			errorMsg:    "is not a directory",
		},
		{
			name:        "non-empty directory without force",
			args:        []string{nonEmptyDir},
			forcePull:   false,
			expectError: true,
			errorMsg:    "is not empty",
		},
		{
			name:        "non-empty directory with force",
			args:        []string{nonEmptyDir},
			forcePull:   true,
			expectError: false,
		},
		{
			name:        "directory with only .tmp subdirectory",
			args:        []string{onlyTmpDir},
			forcePull:   false,
			expectError: false,
		},
		{
			name:        "no arguments",
			args:        []string{},
			forcePull:   false,
			expectError: true,
			errorMsg:    "exactly 1 argument",
		},
		{
			name:        "multiple arguments",
			args:        []string{"arg1", "arg2"},
			forcePull:   false,
			expectError: true,
			errorMsg:    "exactly 1 argument",
		},
		{
			name:        "relative path",
			args:        []string{"./relative/path"},
			forcePull:   false,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.ForcePull = tt.forcePull
			o.ImagesBundlePath = ""

			err := o.validateImagesBundlePathArg(tt.args)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationParseAndValidateVersionFlags(t *testing.T) {
	o := newOptions()
	tests := []struct {
		name                     string
		sinceVersionString       string
		platformConstraintString string
		deckhouseTag             string
		expectError              bool
		errorMsg                 string
	}{
		{
			name:               "no version flags",
			sinceVersionString: "",
			deckhouseTag:       "",
			expectError:        false,
		},
		{
			name:               "valid since version",
			sinceVersionString: "1.50.0",
			deckhouseTag:       "",
			expectError:        false,
		},
		{
			name:               "valid deckhouse tag",
			sinceVersionString: "",
			deckhouseTag:       "v1.57.3",
			expectError:        false,
		},
		{
			name:               "conflicting flags",
			sinceVersionString: "1.50.0",
			deckhouseTag:       "v1.57.3",
			expectError:        true,
			errorMsg:           "ambiguous",
		},
		{
			name:               "invalid version format",
			sinceVersionString: "invalid",
			deckhouseTag:       "",
			expectError:        true,
		},
		{
			name:               "empty since version string",
			sinceVersionString: "",
			deckhouseTag:       "",
			expectError:        false,
		},
		{
			name:               "since version with pre-release",
			sinceVersionString: "1.50.0-beta.1",
			deckhouseTag:       "",
			expectError:        false,
		},
		{
			name:               "since version with build metadata",
			sinceVersionString: "1.50.0+build.1",
			deckhouseTag:       "",
			expectError:        false,
		},
		{
			name:               "invalid version with letters",
			sinceVersionString: "1.50.0abc",
			deckhouseTag:       "",
			expectError:        true,
		},
		{
			name:                     "valid include-platform range",
			platformConstraintString: ">=1.64 <=1.68",
			expectError:              false,
		},
		{
			name:                     "valid include-platform caret shorthand",
			platformConstraintString: "1.65.0",
			expectError:              false,
		},
		{
			name:                     "valid include-platform exact tag",
			platformConstraintString: "=v1.65.3",
			expectError:              false,
		},
		{
			name:                     "valid include-platform exact tag with channel suffix",
			platformConstraintString: "=v1.65.3+stable",
			expectError:              false,
		},
		{
			name:                     "include-platform conflicts with deckhouse-tag",
			platformConstraintString: ">=1.64 <=1.68",
			deckhouseTag:             "v1.65.0",
			expectError:              true,
			errorMsg:                 "ambiguous",
		},
		{
			name:                     "include-platform conflicts with since-version",
			platformConstraintString: ">=1.64 <=1.68",
			sinceVersionString:       "1.64.0",
			expectError:              true,
			errorMsg:                 "ambiguous",
		},
		{
			name:                     "invalid include-platform constraint",
			platformConstraintString: "not-a-constraint",
			expectError:              true,
			errorMsg:                 "Parse --include-platform constraint",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.SinceVersionString = tt.sinceVersionString
			o.DeckhouseTag = tt.deckhouseTag
			o.SinceVersion = nil
			o.PlatformConstraintString = tt.platformConstraintString
			o.PlatformConstraint = nil

			err := o.parseAndValidateVersionFlags()

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
				if tt.sinceVersionString != "" {
					assert.NotNil(t, o.SinceVersion)
					assert.Equal(t, tt.sinceVersionString, o.SinceVersion.String())
				}
				if tt.platformConstraintString != "" {
					assert.NotNil(t, o.PlatformConstraint, "constraint must be parsed")
				}
			}
		})
	}
}

func TestValidationValidateProxyRegistryFlag(t *testing.T) {
	tests := []struct {
		name                     string
		proxyRegistry            bool
		platformConstraintString string
		deckhouseTag             string
		sinceVersionString       string
		modulesWhitelist         []string
		pluginsWhitelist         []string
		noPlatform               bool
		noModules                bool
		onlyExtraImages          bool
		expectError              bool
		errorMsg                 string
	}{
		{
			name:          "flag off — every other combination is a no-op",
			proxyRegistry: false,
			expectError:   false,
		},
		{
			name:                     "happy path: platform constraint + module whitelist with explicit version",
			proxyRegistry:            true,
			platformConstraintString: ">=1.64.0 <=1.68.0",
			modulesWhitelist:         []string{"prometheus@^1.0.0"},
			expectError:              false,
		},
		{
			name:                     "missing --include-platform when platform is on",
			proxyRegistry:            true,
			platformConstraintString: "",
			modulesWhitelist:         []string{"prometheus@^1.0.0"},
			expectError:              true,
			errorMsg:                 "requires --include-platform",
		},
		{
			name:                     "missing --include-module when modules are on",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			modulesWhitelist:         nil,
			expectError:              true,
			errorMsg:                 "requires --include-module",
		},
		{
			name:                     "--include-module without explicit version is rejected",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			modulesWhitelist:         []string{"prometheus"},
			expectError:              true,
			errorMsg:                 "explicit version constraint",
		},
		{
			name:             "--no-platform skips the include-platform requirement",
			proxyRegistry:    true,
			noPlatform:       true,
			modulesWhitelist: []string{"prometheus@^1.0.0"},
			expectError:      false,
		},
		{
			name:                     "--no-modules skips the include-module requirement",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			noModules:                true,
			modulesWhitelist:         nil,
			expectError:              false,
		},
		{
			name:          "--no-platform and --no-modules together is a no-op",
			proxyRegistry: true,
			noPlatform:    true,
			noModules:     true,
			expectError:   true,
			errorMsg:      "nothing to do",
		},
		{
			name:             "--no-platform and --no-modules with an exact plugin pin is a plugins-only pull",
			proxyRegistry:    true,
			noPlatform:       true,
			noModules:        true,
			pluginsWhitelist: []string{"stronghold@=v1.2.3"},
			expectError:      false,
		},
		{
			name:             "plugins-only pull still rejects a ranged plugin pin",
			proxyRegistry:    true,
			noPlatform:       true,
			noModules:        true,
			pluginsWhitelist: []string{"stronghold@^1.0.0"},
			expectError:      true,
			errorMsg:         "exact version",
		},
		{
			name:                     "--only-extra-images still requires --include-module even with --no-modules",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			noModules:                true,
			onlyExtraImages:          true,
			modulesWhitelist:         nil,
			expectError:              true,
			errorMsg:                 "requires --include-module",
		},
		{
			name:                     "conflicts with --deckhouse-tag",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			modulesWhitelist:         []string{"prometheus@^1.0.0"},
			deckhouseTag:             "v1.65.0",
			expectError:              true,
			errorMsg:                 "deckhouse-tag",
		},
		{
			name:                     "conflicts with --since-version",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			modulesWhitelist:         []string{"prometheus@^1.0.0"},
			sinceVersionString:       "1.50.0",
			expectError:              true,
			errorMsg:                 "since-version",
		},
		{
			// The example must be copy-pasteable: quotes go around the whole
			// value, the same form the flag help teaches.
			name:                     "bare --include-module: example quotes the whole value",
			proxyRegistry:            true,
			platformConstraintString: "^1.64.0",
			modulesWhitelist:         []string{"console"},
			expectError:              true,
			errorMsg:                 `(e.g. "console@^1.0.0")`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOptions()

			o.ProxyRegistry = tt.proxyRegistry
			o.PlatformConstraintString = tt.platformConstraintString
			o.DeckhouseTag = tt.deckhouseTag
			o.SinceVersionString = tt.sinceVersionString
			o.ModulesWhitelist = tt.modulesWhitelist
			o.PluginsWhitelist = tt.pluginsWhitelist
			o.NoPlatform = tt.noPlatform
			o.NoModules = tt.noModules
			o.OnlyExtraImages = tt.onlyExtraImages

			err := o.validateProxyRegistryFlag()

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestValidateProxyRegistryFlag_PluginPins: with --proxy-registry every
// --include-plugin entry must pin an exact version - the registry serves no
// catalog, so version ranges have nothing to resolve against.
func TestValidateProxyRegistryFlag_PluginPins(t *testing.T) {
	tests := []struct {
		name             string
		pluginsWhitelist []string
		expectError      bool
	}{
		{name: "no plugin includes", pluginsWhitelist: nil, expectError: false},
		{name: "exact pin passes", pluginsWhitelist: []string{"stronghold@=v1.2.3"}, expectError: false},
		{name: "bare name rejected", pluginsWhitelist: []string{"stronghold"}, expectError: true},
		{name: "semver range rejected", pluginsWhitelist: []string{"stronghold@^1.0.0"}, expectError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOptions()

			// A valid proxy-registry context, so only the plugin rule fires.
			o.ProxyRegistry = true
			o.PlatformConstraintString = "^1.64.0"
			o.NoModules = true
			o.PluginsWhitelist = tt.pluginsWhitelist

			err := o.validateProxyRegistryFlag()

			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "include-plugin")
				assert.Contains(t, err.Error(), "exact version")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationResolveModuleFlags(t *testing.T) {
	tests := []struct {
		name              string
		noModules         bool
		modulesWhitelist  []string
		expectedNoModules bool
	}{
		{
			name:              "include-module drops no-modules",
			noModules:         true,
			modulesWhitelist:  []string{"prometheus"},
			expectedNoModules: false,
		},
		{
			name:              "no-modules alone is kept",
			noModules:         true,
			modulesWhitelist:  nil,
			expectedNoModules: true,
		},
		{
			name:              "include-module without no-modules is untouched",
			noModules:         false,
			modulesWhitelist:  []string{"prometheus"},
			expectedNoModules: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOptions()

			o.NoModules = tt.noModules
			o.ModulesWhitelist = tt.modulesWhitelist

			o.resolveModuleFlags()

			assert.Equal(t, tt.expectedNoModules, o.NoModules)
		})
	}
}

// TestValidationValidatePluginFlags: --only-extra-images skips the plugins
// phase, so an explicit --include-plugin is rejected up front instead of
// being dropped silently.
func TestValidationValidatePluginFlags(t *testing.T) {
	tests := []struct {
		name             string
		onlyExtraImages  bool
		pluginsWhitelist []string
		expectError      bool
	}{
		{name: "only-extra-images with include-plugin is rejected", onlyExtraImages: true, pluginsWhitelist: []string{"stronghold@=v1.2.3"}, expectError: true},
		{name: "only-extra-images alone is fine", onlyExtraImages: true, expectError: false},
		{name: "include-plugin alone is fine", pluginsWhitelist: []string{"stronghold"}, expectError: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOptions()

			o.OnlyExtraImages = tt.onlyExtraImages
			o.PluginsWhitelist = tt.pluginsWhitelist

			err := o.validatePluginFlags()

			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "--only-extra-images cannot be combined with --include-plugin")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationValidateChunkSizeFlag(t *testing.T) {
	o := newOptions()
	tests := []struct {
		name        string
		chunkSize   int64
		expectError bool
	}{
		{
			name:        "valid chunk size zero",
			chunkSize:   0,
			expectError: false,
		},
		{
			name:        "valid chunk size positive",
			chunkSize:   5,
			expectError: false,
		},
		{
			name:        "invalid negative chunk size",
			chunkSize:   -1,
			expectError: true,
		},
		{
			name:        "large positive chunk size",
			chunkSize:   1000,
			expectError: false,
		},
		{
			name:        "very large chunk size",
			chunkSize:   1000000,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.ImagesBundleChunkSizeGB = tt.chunkSize
			err := o.validateChunkSizeFlag()

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidationValidateTmpPath(t *testing.T) {
	o := newOptions()
	tempDir := t.TempDir()

	tests := []struct {
		name        string
		tempDir     string
		bundlePath  string
		expectError bool
	}{
		{
			name:        "empty temp dir uses default",
			tempDir:     "",
			bundlePath:  tempDir,
			expectError: false,
		},
		{
			name:        "valid temp dir",
			tempDir:     filepath.Join(tempDir, "custom"),
			bundlePath:  tempDir,
			expectError: false,
		},
		{
			name:        "temp dir with relative path",
			tempDir:     "relative/temp",
			bundlePath:  tempDir,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.TempDir = tt.tempDir
			o.ImagesBundlePath = tt.bundlePath

			err := o.validateTmpPath([]string{tt.tempDir})

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotEmpty(t, o.TempDir)
				// Check that directory was created
				_, err := os.Stat(o.TempDir)
				assert.NoError(t, err)
			}
		})
	}
}
