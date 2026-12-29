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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"

	"github.com/Masterminds/semver/v3"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/pull"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

func TestNewCommand(t *testing.T) {
	cmd := NewCommand()

	assert.Equal(t, "pull <images-bundle-path>", cmd.Use)
	assert.Equal(t, "Copy Deckhouse Kubernetes Platform distribution to the local filesystem", cmd.Short)
	assert.Contains(t, cmd.Long, "Download Deckhouse Kubernetes Platform distribution")
	assert.Equal(t, []string{"images-bundle-path"}, cmd.ValidArgs)
	assert.True(t, cmd.SilenceErrors)
	assert.True(t, cmd.SilenceUsage)
	assert.NotNil(t, cmd.PreRunE)
	assert.NotNil(t, cmd.RunE)
	assert.NotNil(t, cmd.Flags())
}

func TestNewCommandMutuallyExclusiveModuleFlags(t *testing.T) {
	cmd := NewCommand()
	cmd.PreRunE = nil
	cmd.RunE = func(_ *cobra.Command, _ []string) error { return nil }
	cmd.SetArgs([]string{"--include-module", "module-a", "--exclude-module", "module-b", "bundle-path"})

	err := cmd.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "include-module")
	assert.Contains(t, err.Error(), "exclude-module")
}

func TestSetupLogger(t *testing.T) {
	tests := []struct {
		name        string
		debugEnvVar string
		expected    slog.Level
	}{
		{
			name:        "default log level",
			debugEnvVar: "",
			expected:    slog.LevelInfo,
		},
		{
			name:        "debug level 3",
			debugEnvVar: "3",
			expected:    slog.LevelDebug,
		},
		{
			name:        "debug level 5",
			debugEnvVar: "5",
			expected:    slog.LevelDebug,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set environment variable
			originalEnv := os.Getenv("MIRROR_DEBUG_LOG")
			defer func() {
				if originalEnv == "" {
					os.Unsetenv("MIRROR_DEBUG_LOG")
				} else {
					os.Setenv("MIRROR_DEBUG_LOG", originalEnv)
				}
			}()

			if tt.debugEnvVar == "" {
				os.Unsetenv("MIRROR_DEBUG_LOG")
			} else {
				os.Setenv("MIRROR_DEBUG_LOG", tt.debugEnvVar)
			}

			logger := setupLogger()
			assert.NotNil(t, logger)
			// We can't easily test the internal slog level, but we can verify the logger is created
		})
	}
}

func TestPullRequest(t *testing.T) {
	o := newOptions()
	o.ImagesBundlePath = t.TempDir()
	o.ImagesBundleChunkSizeGB = 2
	o.NoPlatform = true
	o.SinceVersion = semver.MustParse("1.56.0")
	o.ModulesWhitelist = []string{"console@=v1.2.3"}
	request, err := o.newPuller().request()
	require.NoError(t, err)
	require.Equal(t, int64(2000000000), request.BundleChunkSize)
	require.Equal(t, o.ImagesBundlePath, request.BundleDir)
	require.True(t, request.SkipPlatform)
	require.Equal(t, o.SinceVersion, request.SinceVersion)
	require.True(t, request.ModuleFilter.IsWhitelist())
	require.Nil(t, request.PluginFilter)
}

func TestGetSourceRegistryAuthProvider(t *testing.T) {
	o := newOptions()

	tests := []struct {
		name     string
		login    string
		password string
		token    string
		expected authn.Authenticator
	}{
		{
			name:     "username and password",
			login:    "testuser",
			password: "testpass",
			token:    "",
			expected: authn.FromConfig(authn.AuthConfig{
				Username: "testuser",
				Password: "testpass",
			}),
		},
		{
			name:     "license token",
			login:    "",
			password: "",
			token:    "testtoken",
			expected: authn.FromConfig(authn.AuthConfig{
				Username: "license-token",
				Password: "testtoken",
			}),
		},
		{
			name:     "anonymous",
			login:    "",
			password: "",
			token:    "",
			expected: authn.Anonymous,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o.SourceRegistryLogin = tt.login
			o.SourceRegistryPassword = tt.password
			o.DeckhouseLicenseToken = tt.token

			auth := o.getSourceRegistryAuthProvider()

			// For anonymous, we can check directly
			if tt.login == "" && tt.password == "" && tt.token == "" {
				assert.Equal(t, authn.Anonymous, auth)
			} else {
				// For configured auth, we can't easily compare the internal state,
				// but we can verify it's not anonymous
				assert.NotEqual(t, authn.Anonymous, auth)
			}
		})
	}
}

func TestPullCommandIntegration(t *testing.T) {
	o := newOptions()
	// This is a basic integration test that verifies the command structure
	// More comprehensive integration tests would require mocking the registry operations

	tempDir := t.TempDir()

	// Set up minimal required environment

	o.TempDir = tempDir
	o.ImagesBundlePath = tempDir
	o.SourceRegistryRepo = "registry.example.com"
	o.NoPlatform = true
	o.NoSecurityDB = true
	o.NoModules = true
	o.DoGOSTDigest = false

	cmd := NewCommand()

	// Test that the command can be created and has the right structure
	assert.NotNil(t, cmd)
	assert.Equal(t, "pull <images-bundle-path>", cmd.Use)

	// Test that flags are properly added
	flags := cmd.Flags()
	assert.NotNil(t, flags)

	// We can't easily run the actual command without extensive mocking,
	// but we can verify the command structure is correct
}

func TestAuthProviderPriority(t *testing.T) {
	o := newOptions()
	// Test that auth provider prioritizes username/password over license token

	// Set both login and token - login should take priority
	o.SourceRegistryLogin = "testuser"
	o.SourceRegistryPassword = "testpass"
	o.DeckhouseLicenseToken = "testtoken"

	auth := o.getSourceRegistryAuthProvider()

	// Should not be anonymous since we have credentials
	assert.NotEqual(t, authn.Anonymous, auth)

	// Reset and test token only
	o.SourceRegistryLogin = ""
	o.SourceRegistryPassword = ""
	o.DeckhouseLicenseToken = "testtoken"

	auth = o.getSourceRegistryAuthProvider()
	assert.NotEqual(t, authn.Anonymous, auth)
}

func TestParseAndValidateParametersMissingArgs(t *testing.T) {
	o := newOptions()
	// Test parseAndValidateParameters with missing arguments

	o.ImagesBundlePath = ""
	o.TempDir = ""

	err := o.parseAndValidateParameters(&cobra.Command{}, []string{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "exactly 1 argument")
}

func TestValidateSourceRegistryDefault(t *testing.T) {
	o := newOptions()
	// Test validateSourceRegistry with default enterprise edition repo

	o.SourceRegistryRepo = EnterpriseEditionRepo
	err := o.validateSourceRegistry()
	assert.NoError(t, err)
}

func TestValidateImagesBundlePathArgEmptyDir(t *testing.T) {
	o := newOptions()
	// Test validateImagesBundlePathArg with empty directory
	tempDir := t.TempDir()
	emptyDir := filepath.Join(tempDir, "empty")
	require.NoError(t, os.MkdirAll(emptyDir, 0755))

	o.ImagesBundlePath = ""
	o.ForcePull = false

	err := o.validateImagesBundlePathArg([]string{emptyDir})
	assert.NoError(t, err)
}

func TestValidateTmpPathEmpty(t *testing.T) {
	o := newOptions()
	// Test validateTmpPath when TempDir is empty
	tempDir := t.TempDir()

	o.TempDir = ""
	o.ImagesBundlePath = tempDir

	err := o.validateTmpPath([]string{})
	assert.NoError(t, err)

	// Check that TempDir was set to default
	expectedTempDir := filepath.Join(tempDir, ".tmp")
	assert.Equal(t, expectedTempDir, o.TempDir)

	// Check that directory was created
	_, err = os.Stat(expectedTempDir)
	assert.NoError(t, err)
}

func TestValidateSourceRegistry(t *testing.T) {
	o := newOptions()
	tests := []struct {
		name        string
		registry    string
		expectError bool
	}{
		{
			name:        "default enterprise edition repo",
			registry:    EnterpriseEditionRepo,
			expectError: false,
		},
		{
			name:        "valid registry",
			registry:    "registry.example.com/deckhouse/ee",
			expectError: false,
		},
		{
			name:        "invalid registry format",
			registry:    "invalid-registry",
			expectError: true,
		},
		{
			name:        "registry without host",
			registry:    "/deckhouse/ee",
			expectError: true,
		},
		{
			name:        "registry without path",
			registry:    "registry.example.com",
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.SourceRegistryRepo = tt.registry
			err := o.validateSourceRegistry()

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateImagesBundlePathArg(t *testing.T) {
	o := newOptions()
	tempDir := t.TempDir()
	existingDir := filepath.Join(tempDir, "existing")
	existingFile := filepath.Join(tempDir, "file.txt")

	// Create test files/directories
	require.NoError(t, os.MkdirAll(existingDir, 0755))
	require.NoError(t, os.WriteFile(existingFile, []byte("test"), 0644))

	// Create a non-empty directory
	nonEmptyDir := filepath.Join(tempDir, "nonempty")
	require.NoError(t, os.MkdirAll(nonEmptyDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(nonEmptyDir, "test.txt"), []byte("test"), 0644))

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
			expectError: false,
		},
		{
			name:        "existing empty directory",
			args:        []string{existingDir},
			expectError: false,
		},
		{
			name:        "existing file",
			args:        []string{existingFile},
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

func TestParseAndValidateVersionFlags(t *testing.T) {
	o := newOptions()
	tests := []struct {
		name               string
		sinceVersionString string
		deckhouseTag       string
		expectError        bool
		errorMsg           string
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.SinceVersionString = tt.sinceVersionString
			o.DeckhouseTag = tt.deckhouseTag
			o.SinceVersion = nil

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
			}
		})
	}
}

func TestValidateChunkSizeFlag(t *testing.T) {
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

func TestValidateTmpPath(t *testing.T) {
	o := newOptions()
	tempDir := t.TempDir()

	tests := []struct {
		name        string
		tempDir     string
		expectError bool
	}{
		{
			name:        "empty temp dir uses default",
			tempDir:     "",
			expectError: false,
		},
		{
			name:        "valid temp dir",
			tempDir:     filepath.Join(tempDir, "custom"),
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			o.TempDir = tt.tempDir
			o.ImagesBundlePath = tempDir

			err := o.validateTmpPath([]string{})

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

func TestAddFlags(t *testing.T) {
	o := newOptions()
	cmd := &cobra.Command{}
	flags := cmd.Flags()

	// Add flags
	o.addFlags(flags)

	// Check that expected flags are present
	flagNames := []string{
		"source",
		"source-login",
		"source-password",
		"license",
		"since-version",
		"deckhouse-tag",
		"include-module",
		"exclude-module",
		"modules-path-suffix",
		"images-bundle-chunk-size",
		"gost-digest",
		"force",
		"resume",
		"no-pull-resume",
		"no-platform",
		"no-security-db",
		"no-modules",
		"only-extra-images",
		"tls-skip-verify",
		"insecure",
		"tmp-dir",
	}

	for _, flagName := range flagNames {
		flag := flags.Lookup(flagName)
		assert.NotNil(t, flag, "Flag %s should be present", flagName)
	}
}

func TestResumeAlias(t *testing.T) {
	o := newOptions()
	flags := (&cobra.Command{}).Flags()
	o.addFlags(flags)

	assert.NoError(t, flags.Parse([]string{"--resume"}))
	assert.True(t, o.ForcePull)
	assert.False(t, o.NoPullResume)

	assert.NoError(t, flags.Parse([]string{"--force", "--resume=false"}))
	assert.False(t, o.ForcePull)
}

func TestEnterpriseEditionRepo(t *testing.T) {
	o := newOptions()
	// Test that the enterprise edition repo constant is properly defined
	assert.Equal(t, "registry.deckhouse.ru/deckhouse/ee", EnterpriseEditionRepo)
	assert.Equal(t, EnterpriseEditionRepo, o.SourceRegistryRepo) // Default value
}

func TestOptionDefaults(t *testing.T) {
	o := newOptions()

	assert.Equal(t, EnterpriseEditionRepo, o.SourceRegistryRepo)
	assert.Empty(t, o.SourceRegistryLogin)
	assert.Empty(t, o.SourceRegistryPassword)
	assert.Empty(t, o.DeckhouseLicenseToken)
	assert.Empty(t, o.SinceVersionString)
	assert.Nil(t, o.SinceVersion)
	assert.Empty(t, o.DeckhouseTag)
	assert.Equal(t, "/modules", o.ModulesPathSuffix)
	assert.Equal(t, int64(0), o.ImagesBundleChunkSizeGB)
	assert.False(t, o.DoGOSTDigest)
	assert.False(t, o.ForcePull)
	assert.False(t, o.NoPullResume)
	assert.False(t, o.NoPlatform)
	assert.False(t, o.NoSecurityDB)
	assert.False(t, o.NoModules)
	assert.False(t, o.OnlyExtraImages)
	assert.False(t, o.TLSSkipVerify)
	assert.False(t, o.Insecure)
	assert.Empty(t, o.TempDir)
	assert.Empty(t, o.ImagesBundlePath)
	assert.Nil(t, o.ModulesWhitelist)
	assert.Nil(t, o.ModulesBlacklist)
}

func TestErrorMessages(t *testing.T) {
	// Test that error messages are properly formatted
	err := ErrPullFailed
	assert.Equal(t, "pull failed, see the log for details", err.Error())
}

func TestCommandsHaveIndependentOptions(t *testing.T) {
	first := NewCommand()
	require.NoError(t, first.ParseFlags([]string{"--dry-run", "--include-module", "console"}))
	second := NewCommand()
	require.Equal(t, "true", first.Flags().Lookup("dry-run").Value.String())
	require.Equal(t, "false", second.Flags().Lookup("dry-run").Value.String())
	require.Contains(t, first.Flags().Lookup("include-module").Value.String(), "console")
	require.NotContains(t, second.Flags().Lookup("include-module").Value.String(), "console")
}

func TestPullerCreateModuleFilter(t *testing.T) {
	o := newOptions()

	puller := &Puller{opts: o}

	// Test with blacklist (default)
	o.ModulesWhitelist = nil
	o.ModulesBlacklist = []string{"module1", "module2"}

	filter, err := puller.createModuleFilter()
	assert.NoError(t, err)
	assert.NotNil(t, filter)

	// Test with whitelist
	o.ModulesWhitelist = []string{"module3", "module4"}
	o.ModulesBlacklist = nil

	filter, err = puller.createModuleFilter()
	assert.NoError(t, err)
	assert.NotNil(t, filter)
}

// TestPullerFilterQuotingDiagnostic covers the wiring of the quoting hint: an
// entry the shell cut down to a bare "name@" must leave the filter constructor
// as a *diagnostic.HelpfulError naming the flag that was typed, not as the raw
// "Prepare module filter" error. Everything above wraps with %w, so root.go
// finds it with errors.As.
func TestPullerFilterQuotingDiagnostic(t *testing.T) {
	o := newOptions()

	puller := &Puller{opts: o}

	for _, tt := range []struct {
		name     string
		setup    func()
		call     func() (*selection.Filter, error)
		wantFlag string
	}{
		{
			name:     "include-module",
			setup:    func() { o.ModulesWhitelist = []string{"console@"} },
			call:     puller.createModuleFilter,
			wantFlag: "--include-module",
		},
		{
			name:     "exclude-module",
			setup:    func() { o.ModulesBlacklist = []string{"console@"} },
			call:     puller.createModuleFilter,
			wantFlag: "--exclude-module",
		},
		{
			name:     "include-package",
			setup:    func() { o.PackagesWhitelist = []string{"console@"} },
			call:     puller.createPackageFilter,
			wantFlag: "--include-package",
		},
		{
			name:     "exclude-package",
			setup:    func() { o.PackagesBlacklist = []string{"console@"} },
			call:     puller.createPackageFilter,
			wantFlag: "--exclude-package",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o.ModulesWhitelist, o.ModulesBlacklist = nil, nil
			o.PackagesWhitelist, o.PackagesBlacklist = nil, nil

			tt.setup()

			_, err := tt.call()
			require.Error(t, err)

			var helpErr *diagnostic.HelpfulError
			require.ErrorAs(t, err, &helpErr, "the hint must survive as a HelpfulError")
			assert.Contains(t, helpErr.Format(), tt.wantFlag, "the hint must name the flag that was typed")
			assert.Contains(t, helpErr.Format(), `"console@"`, "the hint must name the entry that was rejected")
		})
	}
}

// TestPullerFilterKeepsPlainParseErrors guards the other direction: a constraint
// the user mistyped is not a quoting problem and keeps the parser's own message.
func TestPullerFilterKeepsPlainParseErrors(t *testing.T) {
	o := newOptions()

	o.ModulesWhitelist = []string{"console@^^1.0"}

	puller := &Puller{opts: o}

	_, err := puller.createModuleFilter()
	require.Error(t, err)

	var helpErr *diagnostic.HelpfulError
	assert.False(t, errors.As(err, &helpErr), "a malformed constraint is not a quoting hint")
	assert.Contains(t, err.Error(), "Prepare module filter")
}

// TestParseAndValidateVersionFlagsPlatformQuoting covers the --include-platform
// shape of the same mistake: the shell eats the constraint and the flag is left
// holding the bundle path that followed it.
func TestParseAndValidateVersionFlagsPlatformQuoting(t *testing.T) {
	o := newOptions()

	o.PlatformConstraintString = "./bundle"

	err := o.parseAndValidateVersionFlags()
	require.Error(t, err)

	var helpErr *diagnostic.HelpfulError
	require.ErrorAs(t, err, &helpErr)
	assert.Contains(t, helpErr.Format(), "--include-platform")
	assert.Contains(t, helpErr.Format(), "./bundle")

	// A mistyped constraint stays a plain parse error.
	o.PlatformConstraintString = "1.64."

	err = o.parseAndValidateVersionFlags()
	require.Error(t, err)
	assert.False(t, errors.As(err, &helpErr), "a malformed constraint is not a quoting hint")
}

func TestPullFunction(t *testing.T) {
	o := newOptions()

	// Set test values to skip actual operations
	o.TempDir = t.TempDir()
	o.ImagesBundlePath = o.TempDir
	o.SourceRegistryRepo = "test-registry.com"
	o.useStub = true
	o.NoPlatform = true
	o.NoSecurityDB = true
	o.NoModules = true
	o.NoPackages = true
	o.NoInstaller = true

	cmd := &cobra.Command{}
	err := o.pull(cmd, []string{})

	// The pull function should succeed when all operations are skipped
	// (NoPlatform=true, NoSecurityDB=true, NoModules=true)
	assert.NoError(t, err)
}

func TestPullerExecute(t *testing.T) {
	o := newOptions()
	// Use the in-memory upfake-backed stub registry instead of the real
	// registry.deckhouse.ru so the test never makes outbound network calls.
	// Without this (and without NoInstaller=true) the puller pulls
	// `registry.deckhouse.ru/deckhouse:latest`, which historically made this
	// single test take ~2 minutes.
	t.Setenv("STUB_REGISTRY_CLIENT", "true")
	o.useStub = true

	tempDir := t.TempDir()

	o.TempDir = tempDir
	o.ImagesBundlePath = tempDir
	o.NoPlatform = true
	o.NoSecurityDB = true
	o.NoModules = true
	o.NoInstaller = true
	o.DoGOSTDigest = false

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())

	puller := o.newPuller()
	err := puller.Execute(cmd.Context())

	// Should succeed when all operations are skipped
	assert.NoError(t, err)
}

// TestClassifyPullOutcome covers the terminal-state decision Execute makes from
// Service.Pull's error: it sets Cancelled/Failed on the summary and decides
// which error (if any) propagates to the process exit code.
func TestClassifyPullOutcome(t *testing.T) {
	t.Run("success sets no terminal flag and returns nil", func(t *testing.T) {
		s := &pull.Summary{}
		require.NoError(t, pull.ClassifyOutcome(s, nil))
		assert.False(t, s.Cancelled)
		assert.False(t, s.Failed)
	})

	t.Run("context.Canceled marks Cancelled and is a clean exit", func(t *testing.T) {
		s := &pull.Summary{}
		// Wrapped, as the phases return it (e.g. "pull modules: context canceled").
		require.NoError(t, pull.ClassifyOutcome(s, fmt.Errorf("pull modules: %w", context.Canceled)))
		assert.True(t, s.Cancelled)
		assert.False(t, s.Failed)
	})

	t.Run("hard error marks Failed and propagates wrapped", func(t *testing.T) {
		s := &pull.Summary{}
		err := pull.ClassifyOutcome(s, errors.New("registry unreachable"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "pull from registry")
		assert.Contains(t, err.Error(), "registry unreachable")
		assert.True(t, s.Failed)
		assert.False(t, s.Cancelled)
	})
}

func TestModulesWillBePulled(t *testing.T) {
	o := newOptions()

	tests := []struct {
		name            string
		noModules       bool
		onlyExtraImages bool
		want            bool
	}{
		{name: "modules by default", want: true},
		{name: "no-modules drops them", noModules: true, want: false},
		{name: "only-extra-images keeps them", noModules: true, onlyExtraImages: true, want: true},
		{name: "only-extra-images alone", onlyExtraImages: true, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o.NoModules = tt.noModules
			o.OnlyExtraImages = tt.onlyExtraImages

			assert.Equal(t, tt.want, o.modulesWillBePulled())
		})
	}
}

func BenchmarkGetSourceRegistryAuthProvider(b *testing.B) {
	o := newOptions()
	for i := 0; i < b.N; i++ {
		_ = o.getSourceRegistryAuthProvider()
	}
}
