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
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/bundle"
)

func (o *options) parseAndValidateParameters(_ *cobra.Command, args []string) error {
	// The registry is always the last argument. The bundle path is an optional
	// first argument; when it is omitted, packages must be provided via --file.
	var (
		registryArg string
		bundleArg   []string
	)

	switch len(args) {
	case 1:
		registryArg = args[0]
	case 2:
		bundleArg = args[:1]
		registryArg = args[1]
	default:
		return errors.New("invalid number of arguments, expected <registry> with an optional bundle path before it")
	}

	var err error
	if err = o.parseAndValidateRegistryURLArg(registryArg); err != nil {
		return err
	}

	if err = o.validateRegistryCredentials(); err != nil {
		return err
	}

	if err = o.resolvePackages(bundleArg); err != nil {
		return err
	}

	return nil
}

// resolvePackages builds the list of package archives to push from the optional
// bundle path argument and the --file flag, then sets the default temp dir.
func (o *options) resolvePackages(bundleArg []string) error {
	// Reset resolved paths before processing a new argument list.
	if o.removeEmptyTempDir {
		o.TempDir = ""
	}

	o.ImagesBundlePath = ""
	o.Packages = nil
	o.removeEmptyTempDir = false

	if len(bundleArg) == 1 {
		if err := o.collectBundlePathPackages(bundleArg[0]); err != nil {
			return err
		}
	}

	if err := o.collectFilesPackages(); err != nil {
		return err
	}

	if len(o.Packages) == 0 {
		return errors.New("no packages to push: specify a bundle directory before registry URL, or use --file to specify tar/chunked package")
	}

	o.Packages = uniquePaths(o.Packages)

	if o.TempDir == "" {
		o.setDefaultTempDir(filepath.Dir(o.Packages[0]))
	}

	return nil
}

// setDefaultTempDir points TempDir at <base>/.tmp. The user did not choose that
// directory, so push may remove it once nothing is left in it.
func (o *options) setDefaultTempDir(base string) {
	o.TempDir = filepath.Join(base, ".tmp")
	o.removeEmptyTempDir = true
}

// uniquePaths drops repeated paths and keeps the first occurrence of each, so Packages[0] stays put.
func uniquePaths(paths []string) []string {
	seen := make(map[string]struct{}, len(paths))
	unique := make([]string, 0, len(paths))

	for _, path := range paths {
		if _, ok := seen[path]; ok {
			continue
		}

		seen[path] = struct{}{}
		unique = append(unique, path)
	}

	return unique
}

// collectBundlePathPackages resolves the bundle path argument, which may be a
// directory of packages or a single tar/chunked package, into Packages.
func (o *options) collectBundlePathPackages(arg string) error {
	o.ImagesBundlePath = filepath.Clean(arg)

	s, err := os.Stat(o.ImagesBundlePath)
	if err != nil {
		return fmt.Errorf("could not read images bundle: %w", err)
	}

	if s.IsDir() && bundle.IsDirectoryPackage(o.ImagesBundlePath) {
		o.Packages = append(o.Packages, o.ImagesBundlePath)
		return nil
	}

	if s.IsDir() {
		dirEntries, err := os.ReadDir(o.ImagesBundlePath)
		if err != nil {
			return fmt.Errorf("could not list files in bundle directory: %w", err)
		}

		dirEntries = slices.DeleteFunc(dirEntries, func(item os.DirEntry) bool {
			if item.IsDir() {
				return !bundle.IsDirectoryPackage(filepath.Join(o.ImagesBundlePath, item.Name()))
			}

			return !item.Type().IsRegular() || !isPackageFile(item.Name())
		})
		if len(dirEntries) == 0 {
			return errors.New("no packages found in bundle directory")
		}

		for _, entry := range dirEntries {
			// Chunk files (<name>.tar.NNNN.chunk) collapse to a single <name>.tar
			// package; the pusher reassembles the chunks at push time.
			o.Packages = append(o.Packages, canonicalPackagePath(filepath.Join(o.ImagesBundlePath, entry.Name())))
		}

		// Default temp dir lives inside the bundle directory, as before.
		if o.TempDir == "" {
			o.setDefaultTempDir(o.ImagesBundlePath)
		}

		return nil
	}

	if isPackageFile(o.ImagesBundlePath) {
		o.Packages = append(o.Packages, canonicalPackagePath(o.ImagesBundlePath))
		return nil
	}

	return errors.New("invalid images bundle: must be a directory, tar or a chunked package")
}

// collectFilesPackages validates and appends the packages passed via --file.
func (o *options) collectFilesPackages() error {
	for _, f := range o.Files {
		path := filepath.Clean(f)

		s, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("could not read package %q: %w", path, err)
		}

		if s.IsDir() {
			if bundle.IsDirectoryPackage(path) {
				o.Packages = append(o.Packages, path)
				continue
			}

			return fmt.Errorf("--file entry %q is a directory, expected a tar or chunked package", path)
		}

		if !isPackageFile(path) {
			return fmt.Errorf("--file entry %q is not a tar or chunked package", path)
		}

		o.Packages = append(o.Packages, canonicalPackagePath(path))
	}

	return nil
}

// chunkFileNameRegexp matches a single chunk part of a chunked package by its
// file name. Chunks are written as "<name>.tar.NNNN.chunk" (see
// chunked.FileWriter, which uses the "%s.%04d.chunk" format), so a bare
// "*.chunk" with no ".tar.<digits>." prefix is not a valid chunk part and must
// be rejected rather than silently handed to the pusher, which would then try to
// read a single chunk as a whole tar archive.
var chunkFileNameRegexp = regexp.MustCompile(`^(.+)\.tar\.\d{4,}\.chunk$`)

func isPackageFile(name string) bool {
	base := filepath.Base(name)
	return filepath.Ext(base) == ".tar" || chunkFileNameRegexp.MatchString(base)
}

// canonicalPackagePath maps a chunk file (<name>.tar.NNNN.chunk) to its canonical
// <name>.tar path so the pusher reassembles all chunks instead of reading a single
// chunk as a whole archive. Plain .tar paths are returned unchanged.
//
// Only the file name is inspected. A parent directory whose name contains ".tar."
// (e.g. an extraction dir "bundle.tar.gz.d") must not be collapsed into the
// package name.
func canonicalPackagePath(path string) string {
	dir, base := filepath.Split(path)
	if m := chunkFileNameRegexp.FindStringSubmatch(base); m != nil {
		return dir + m[1] + ".tar"
	}

	return path
}

func (o *options) validateRegistryCredentials() error {
	if o.RegistryPassword != "" && o.RegistryUsername == "" {
		return errors.New("registry username not specified")
	}

	return nil
}

func (o *options) parseAndValidateRegistryURLArg(registryArg string) error {
	registry := strings.NewReplacer("http://", "", "https://", "").Replace(registryArg)
	if registry == "" {
		return errors.New("<registry> argument is empty")
	}

	// Check the "host:port" format of the user-provided repository URL.
	// It must have a path after the host and port.
	if _, repoPath, _ := strings.Cut(registry, "/"); repoPath == "" {
		return fmt.Errorf(
			"<registry> %q is missing the repository path (pushing to a registry root is not supported): expected format registry-host[:port]/path, e.g. %q",
			registry, strings.TrimRight(registry, "/")+"/deckhouse",
		)
	}

	// We first validate that passed repository reference is correct and can be parsed
	if _, err := name.NewRepository(registry); err != nil {
		return fmt.Errorf("<registry> %q is not a valid registry address: %w", registry, err)
	}

	// Then we parse it as URL to validate that it contains everything we need
	registryURL, err := url.ParseRequestURI("docker://" + registry)
	if err != nil {
		return fmt.Errorf("Parse <registry> address %q: %w", registry, err)
	}

	o.RegistryHost = registryURL.Host
	o.RegistryPath = registryURL.Path

	if o.RegistryHost == "" {
		return errors.New("<registry> you provided contains no registry host. Please specify registry address correctly")
	}

	if len(o.RegistryPath) < 2 || len(o.RegistryPath) > 255 {
		return errors.New("repository part must be between 2 and 255 characters in length. Please specify registry repo path correctly")
	}

	return nil
}
