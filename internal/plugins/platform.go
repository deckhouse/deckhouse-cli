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

package plugins

import (
	"strings"

	"github.com/Masterminds/semver/v3"
)

// knownGOOS and knownGOARCH bound what may be read as a platform suffix. Without
// them a genuine prerelease such as v2.0.0-rc.1 would be mistaken for one and its
// release collapsed into the stable version of the same number.
var (
	knownGOOS = map[string]struct{}{
		"aix": {}, "android": {}, "darwin": {}, "dragonfly": {}, "freebsd": {},
		"hurd": {}, "illumos": {}, "ios": {}, "js": {}, "linux": {}, "nacl": {},
		"netbsd": {}, "openbsd": {}, "plan9": {}, "solaris": {}, "wasip1": {},
		"windows": {}, "zos": {},
	}

	knownGOARCH = map[string]struct{}{
		"386": {}, "amd64": {}, "amd64p32": {}, "arm": {}, "arm64": {},
		"arm64be": {}, "armbe": {}, "loong64": {}, "mips": {}, "mips64": {},
		"mips64le": {}, "mips64p32": {}, "mips64p32le": {}, "mipsle": {},
		"ppc": {}, "ppc64": {}, "ppc64le": {}, "riscv": {}, "riscv64": {},
		"s390": {}, "s390x": {}, "sparc": {}, "sparc64": {}, "wasm": {},
	}
)

// splitPlatformSuffix reads the platform off the END of a prerelease and returns
// what precedes it plus the platform as "os/arch".
//
// The platform is the last two hyphen-separated tokens, not the whole prerelease: a
// legacy plugin was published one image per platform, and that suffix is appended to
// whatever prerelease the release already carried. So a stable release yields
// "linux-amd64" with nothing before it, while a release named "test" yields
// "test-windows-amd64" - and only the "windows-amd64" tail is the platform.
func splitPlatformSuffix(prerelease string) (string, string, bool) {
	archAt := strings.LastIndex(prerelease, "-")
	if archAt <= 0 {
		return "", "", false
	}

	arch := prerelease[archAt+1:]
	head := prerelease[:archAt]

	// With no further dash the whole head is the OS and nothing precedes the
	// platform; otherwise the OS is the last token and the rest is the prerelease.
	osName, remainder := head, ""
	if osAt := strings.LastIndex(head, "-"); osAt >= 0 {
		osName, remainder = head[osAt+1:], head[:osAt]
	}

	if _, ok := knownGOOS[osName]; !ok {
		return "", "", false
	}

	if _, ok := knownGOARCH[arch]; !ok {
		return "", "", false
	}

	return remainder, osName + "/" + arch, true
}

// SplitPlatform separates a version's platform suffix from the version itself.
// Legacy plugin images used one tag per platform, so a single release reaches the
// registry as v0.0.34-linux-amd64, v0.0.34-darwin-arm64 and so on - the os-arch pair
// riding at the end of the semver prerelease slot.
//
// A release that is itself a pre-release keeps that identity: v0.0.1-test-linux-amd64
// splits into v0.0.1-test and linux/amd64, so its per-platform tags collapse onto the
// pre-release rather than onto the stable version of the same number. A version whose
// prerelease carries no platform tail comes back untouched with an empty platform.
func SplitPlatform(version *semver.Version) (*semver.Version, string) {
	prerelease := version.Prerelease()
	if prerelease == "" {
		return version, ""
	}

	_, platform, ok := splitPlatformSuffix(prerelease)
	if !ok {
		return version, ""
	}

	// Trim the suffix off the original text rather than rebuilding the version, so
	// the "v" prefix and any surviving prerelease keep their original formatting.
	clean, err := semver.NewVersion(
		strings.TrimSuffix(version.Original(), "-"+strings.ReplaceAll(platform, "/", "-")))
	if err != nil {
		return version, ""
	}

	return clean, platform
}

// collapsePlatformTags groups legacy platform-specific tags under one release.
func collapsePlatformTags(versions []*semver.Version) []*semver.Version {
	seen := make(map[string]bool)

	var releases []*semver.Version

	for _, v := range versions {
		clean, _ := SplitPlatform(v)
		if !seen[clean.String()] {
			releases = append(releases, clean)
			seen[clean.String()] = true
		}
	}

	return releases
}
