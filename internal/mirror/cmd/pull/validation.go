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
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/google/go-containerregistry/pkg/name"
	pkgerrors "github.com/pkg/errors"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/cmd/pull/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/selection"
)

func (o *options) parseAndValidateParameters(cmd *cobra.Command, args []string) error {
	if cmd != nil && cmd.Flags().Changed("pack-only") {
		return o.validatePackOnly(cmd, args)
	}

	if cmd != nil && cmd.Flags().Changed("reuse-from") && o.ReuseFrom == "" {
		return errors.New("--reuse-from requires a directory")
	}

	if o.ReuseFrom != "" && (o.DryRun || o.ForcePull) {
		return errors.New("--reuse-from requires a new or empty destination and cannot be combined with --force or --dry-run")
	}

	var err error
	if err = o.validateSourceRegistry(); err != nil {
		return err
	}

	if err = o.parseAndValidateVersionFlags(); err != nil {
		return err
	}

	o.resolveModuleFlags()

	if err = o.validatePluginFlags(); err != nil {
		return err
	}

	if err = o.validateProxyRegistryFlag(); err != nil {
		return err
	}

	if o.NoTar && (o.ImagesBundleChunkSizeGB != 0 || o.DoGOSTDigest) {
		return errors.New("--no-tar cannot be combined with --images-bundle-chunk-size or --gost-digest")
	}

	if err = o.validateImagesBundlePathArg(args); err != nil {
		return err
	}

	if err = o.validateTmpPath(args); err != nil {
		return err
	}

	if err = o.validateChunkSizeFlag(); err != nil {
		return err
	}

	return nil
}

func (o *options) validatePackOnly(cmd *cobra.Command, args []string) error {
	if o.PackOnlySource == "" || len(args) != 1 {
		return errors.New("expected pull --pack-only <source> <output-directory>")
	}

	// Registry and selection flags would otherwise be silently ignored.
	var conflict string

	cmd.LocalNonPersistentFlags().VisitAll(func(flag *pflag.Flag) {
		switch flag.Name {
		case "pack-only", "images-bundle-chunk-size", "gost-digest":
			return
		}

		if flag.Changed && conflict == "" {
			conflict = flag.Name
		}
	})

	if conflict != "" {
		return fmt.Errorf("--pack-only cannot be combined with --%s", conflict)
	}

	o.ImagesBundlePath = filepath.Clean(args[0])

	return o.validateChunkSizeFlag()
}

func (o *options) validateSourceRegistry() error {
	if o.SourceRegistryRepo == EnterpriseEditionRepo {
		return nil // Default is fine
	}

	source := o.SourceRegistryRepo

	// Check the "host:port" format of the user-provided repository URL.
	// It must have a path after the host and port.
	if _, repoPath, _ := strings.Cut(source, "/"); repoPath == "" {
		return fmt.Errorf(
			"--source %q is missing the repository path: expected format registry-host[:port]/path, e.g. %q",
			source, strings.TrimRight(source, "/")+"/deckhouse/ee",
		)
	}

	// We first validate that passed repository reference is correct and can be parsed
	if _, err := name.NewRepository(source); err != nil {
		return fmt.Errorf("--source %q is not a valid registry address: %w", source, err)
	}

	// Then we parse it as URL to validate that it contains everything we need
	registryURL, err := url.ParseRequestURI("docker://" + source)
	if err != nil {
		return fmt.Errorf("Parse --source registry address %q: %w", source, err)
	}

	if registryURL.Host == "" {
		return errors.New("--source you provided contains no registry host. Please specify source registry host address correctly")
	}

	if registryURL.Path == "" {
		return errors.New("--source you provided contains no registry path. Please specify source registry repo path correctly")
	}

	return nil
}

func (o *options) validateImagesBundlePathArg(args []string) error {
	if len(args) != 1 {
		return errors.New("This command requires exactly 1 argument")
	}

	o.ImagesBundlePath = filepath.Clean(args[0])

	pathInfo, err := os.Stat(o.ImagesBundlePath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err = os.MkdirAll(o.ImagesBundlePath, 0755); err != nil {
			return fmt.Errorf("Create bundle directory at %s: %w", o.ImagesBundlePath, err)
		}

		return o.validateImagesBundlePathArg(args)
	case err != nil:
		return pkgerrors.WithMessage(err, "create bundle directory")
	}

	if !pathInfo.IsDir() {
		return fmt.Errorf("%s is not a directory", o.ImagesBundlePath)
	}

	if o.ForcePull {
		return nil
	}

	dirEntries, err := os.ReadDir(o.ImagesBundlePath)
	if err != nil {
		return fmt.Errorf("Read bundle directory: %w", err)
	}

	if len(dirEntries) == 0 || (len(dirEntries) == 1 && dirEntries[0].Name() == ".tmp" && dirEntries[0].IsDir()) {
		return nil
	}

	if o.ReuseFrom != "" {
		return fmt.Errorf("output directory %q is not empty, use a separate directory for --reuse-from", o.ImagesBundlePath)
	}

	return fmt.Errorf("%s is not empty, use --force to continue without clearing the directory", o.ImagesBundlePath)
}

func (o *options) parseAndValidateVersionFlags() error {
	if o.SinceVersionString != "" && o.DeckhouseTag != "" {
		return errors.New("Using both --deckhouse-tag and --since-version at the same time is ambiguous")
	}

	if o.PlatformConstraintString != "" && o.DeckhouseTag != "" {
		return errors.New("Using both --deckhouse-tag and --include-platform at the same time is ambiguous")
	}

	if o.PlatformConstraintString != "" && o.SinceVersionString != "" {
		return errors.New("Using both --since-version and --include-platform at the same time is ambiguous: --include-platform already expresses a lower bound (e.g. \">=1.64\")")
	}

	var err error
	if o.SinceVersionString != "" {
		o.SinceVersion, err = semver.NewVersion(o.SinceVersionString)
		if err != nil {
			return fmt.Errorf("Parse minimal deckhouse version: %w", err)
		}
	}

	if o.PlatformConstraintString != "" {
		o.PlatformConstraint, err = selection.ParseVersionConstraint(o.PlatformConstraintString)
		if err != nil {
			if diag := errdetect.DiagnosePlatformConstraintParseError(err, o.PlatformConstraintString); diag != nil {
				return diag
			}

			return fmt.Errorf("Parse --include-platform constraint: %w", err)
		}
	}

	return nil
}

// resolveModuleFlags settles the contradiction between --no-modules and
// --include-module. A whitelist means the user wants those modules, so it
// wins: --no-modules is dropped and only the listed modules are mirrored.
func (o *options) resolveModuleFlags() {
	if o.NoModules && len(o.ModulesWhitelist) > 0 {
		o.NoModules = false

		fmt.Fprintln(os.Stderr, "Warning: --no-modules is ignored because --include-module is set; mirroring only the whitelisted modules.")
	}
}

// validatePluginFlags rejects an explicit --include-plugin that could not be
// honored: --only-extra-images pulls module extra images only and skips the
// plugins phase, so the request would be dropped silently.
func (o *options) validatePluginFlags() error {
	if o.OnlyExtraImages && len(o.PluginsWhitelist) > 0 {
		return errors.New("--only-extra-images cannot be combined with --include-plugin: this mode pulls module extra images only and mirrors no plugins; run a separate pull for the plugins")
	}

	return nil
}

// validateProxyRegistryFlag enforces the combinations the proxy-registry
// probe needs to work: each component that is actually being pulled (i.e.
// not switched off via --no-platform / --no-modules / --only-extra-images)
// must come with an explicit lower bound, because the probe cannot rely
// on the registry's tag catalog and has to be told where to start
// incrementing from. Plugins are a component too: exact --include-plugin
// pins address manifests by tag, so a plugins-only proxy pull is valid.
//
// Notes:
//   - --deckhouse-tag / --since-version conflicts: --deckhouse-tag asks
//     for one tag (a tag-existence check is enough, no probe needed) and
//     --since-version extends channel-based discovery using registry tag
//     listings. Both use the non-proxy path.
//   - --exclude-module is allowed but only meaningful when at least one
//     --include-module remains, because the probe still needs concrete
//     module names to walk.
func (o *options) validateProxyRegistryFlag() error {
	if !o.ProxyRegistry {
		return nil
	}

	if o.DeckhouseTag != "" {
		return errors.New("--proxy-registry cannot be combined with --deckhouse-tag: pulling a single tag does not need a list-based discovery and uses the direct check-tag-exists path already")
	}

	if o.SinceVersionString != "" {
		return errors.New("--proxy-registry cannot be combined with --since-version: use --include-platform with an explicit lower bound instead")
	}

	needPlatform := !o.NoPlatform
	needModules := !o.NoModules || o.OnlyExtraImages
	needPlugins := len(o.PluginsWhitelist) > 0

	// At least one component must actually be pulled — otherwise the
	// flag is a no-op against a registry that probably already failed
	// to satisfy the user.
	if !needPlatform && !needModules && !needPlugins {
		return errors.New("--proxy-registry has nothing to do: --no-platform and --no-modules are set and no --include-plugin is given")
	}

	if needPlatform && o.PlatformConstraintString == "" {
		return errors.New("--proxy-registry requires --include-platform (or --no-platform to skip platform mirroring): the probe needs an explicit lower bound to start incrementing from")
	}

	if needModules {
		if len(o.ModulesWhitelist) == 0 {
			return errors.New("--proxy-registry requires --include-module (or --no-modules to skip module mirroring): the probe needs explicit module names and version anchors to start incrementing from")
		}
		// Every --include-module entry must come with an explicit
		// version part. A bare include pins no version and pulls only
		// what the release channels point at - the probe has no lower
		// bound to increment from and would miss every version tag.
		// Bail out loudly so the user picks a real anchor.
		for _, entry := range o.ModulesWhitelist {
			if !strings.Contains(entry, "@") {
				return fmt.Errorf("--proxy-registry requires every --include-module entry to specify an explicit version constraint (e.g. %q); without it the probe would start at v0.0.0 and miss everything", strings.TrimSpace(entry)+"@^1.0.0")
			}
		}
	}

	// A proxy registry serves no plugins catalog, so version ranges cannot be
	// resolved; only exact pins address manifests directly by tag.
	for _, entry := range o.PluginsWhitelist {
		name, constraint, hasConstraint := strings.Cut(strings.TrimSpace(entry), "@")
		if !hasConstraint || !strings.HasPrefix(strings.TrimSpace(constraint), "=") {
			return fmt.Errorf("--proxy-registry requires every --include-plugin entry to pin an exact version (e.g. %q): the registry serves no catalog to resolve version ranges against", strings.TrimSpace(name)+"@=v1.0.0")
		}
	}

	return nil
}

func (o *options) validateChunkSizeFlag() error {
	if o.ImagesBundleChunkSizeGB < 0 {
		return errors.New("Chunk size cannot be less than zero GB")
	}

	if o.ImagesBundleChunkSizeGB > math.MaxInt64/1_000_000_000 {
		return errors.New("chunk size exceeds the maximum number of bytes")
	}

	return nil
}

func (o *options) validateTmpPath(_ []string) error {
	if o.TempDir == "" {
		o.TempDir = filepath.Join(o.ImagesBundlePath, ".tmp")
	}

	if err := os.MkdirAll(o.TempDir, 0755); err != nil {
		return fmt.Errorf("Error creating temp directory at %s: %w", o.TempDir, err)
	}

	return nil
}
