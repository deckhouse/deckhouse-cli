/*
Copyright 2024 Flant JSC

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
	"fmt"
	"os"
	"time"

	"github.com/spf13/pflag"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/workspace"
)

func (o *options) addFlags(flagSet *pflag.FlagSet) {
	flagSet.StringVarP(
		&o.RegistryUsername,
		"registry-login",
		"u",
		os.Getenv("D8_MIRROR_REGISTRY_LOGIN"),
		"Username to log into the target registry.",
	)
	flagSet.StringVarP(
		&o.RegistryPassword,
		"registry-password",
		"p",
		os.Getenv("D8_MIRROR_REGISTRY_PASSWORD"),
		"Password to log into the target registry.",
	)
	flagSet.BoolVar(
		&o.TLSSkipVerify,
		"tls-skip-verify",
		false,
		"Disable TLS certificate validation.",
	)
	flagSet.BoolVar(
		&o.Insecure,
		"insecure",
		false,
		"Interact with registries over HTTP.",
	)
	flagSet.StringVar(
		&o.TempDir,
		"tmp-dir",
		"",
		"Directory for temporary files. Push works only in its "+workspace.PushDirName+" subdirectory and removes it on exit, on failure too; nothing else in the directory is touched. Push refuses to start if "+workspace.PushDirName+" already exists. Ensure sufficient disk space for the entire unpacked bundle.",
	)
	flagSet.StringVar(
		&o.ModulesPathSuffix,
		"modules-path-suffix",
		"/modules",
		"Registry path suffix to push modules to, relative to the target repo. Use \"/\" to push modules to the repo root.",
	)
	flagSet.StringArrayVar(
		&o.Files,
		"file",
		nil,
		"`Path` to a .oci directory, tar or chunked package to push. May be repeated to push multiple packages. Can be used instead of the bundle directory argument or combined with it.",
	)
}

func (o *options) parseEnvironmentVariables() {
	if timeoutStr := os.Getenv("D8_MIRROR_TIMEOUT"); timeoutStr != "" {
		timeout, err := time.ParseDuration(timeoutStr)
		if err != nil {
			// TODO: Add logger
			fmt.Println("Failed to parse timeout duration from environment variable D8_MIRROR_TIMEOUT: ", err)
		}

		if err == nil && timeout >= 0 {
			o.MirrorTimeout = timeout
		}
	}
}
