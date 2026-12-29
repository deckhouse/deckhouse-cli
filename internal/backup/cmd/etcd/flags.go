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

package etcd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func addFlags(flagSet *pflag.FlagSet) {
	flagSet.String("file", "", "Save the snapshot to this file, creating missing parent directories.")
	flagSet.String("directory", "", "Save the snapshot with a timestamped etcd-backup name in this directory, creating it if needed.")
	flagSet.StringVarP(
		&requestedEtcdPodName,
		"etcd-pod", "p",
		"",
		"Name of the etcd pod to snapshot from. (optional)",
	)
	flagSet.BoolVar(
		&verboseLog,
		"verbose",
		false,
		"Verbose log output.",
	)
}

func validateFlags(cmd *cobra.Command) error {
	kubeconfigPath, err := cmd.Flags().GetString("kubeconfig")
	if err != nil {
		return fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	stats, err := os.Stat(kubeconfigPath)
	if err != nil {
		return fmt.Errorf("Invalid --kubeconfig: %w", err)
	}

	if !stats.Mode().IsRegular() {
		return fmt.Errorf("Invalid --kubeconfig: %s is not a regular file", kubeconfigPath)
	}

	return nil
}

func snapshotFilePath(cmd *cobra.Command, args []string, now time.Time) (string, error) {
	flags := cmd.Flags()

	var path string

	switch {
	case len(args) == 1:
		if flags.Changed("file") || flags.Changed("directory") {
			return "", errors.New("cannot combine a positional snapshot file path with --file or --directory")
		}

		path = args[0]
	case flags.Changed("directory"):
		dir, err := flags.GetString("directory")
		if err != nil {
			return "", fmt.Errorf("read --directory: %w", err)
		}

		if dir == "" {
			return "", errors.New("--directory requires a directory path")
		}

		return filepath.Join(dir, "etcd-backup-"+now.UTC().Format("2006-01-02T15-04-05.000000000Z")+".db"), nil
	case flags.Changed("file"):
		var err error

		path, err = flags.GetString("file")
		if err != nil {
			return "", fmt.Errorf("read --file: %w", err)
		}
	default:
		return "", errors.New("specify a snapshot file path, --file or --directory")
	}

	_, name := filepath.Split(path)
	if name == "" || name == "." || name == ".." {
		return "", fmt.Errorf("expected a snapshot file path, got %q; use --directory to save in a directory", path)
	}

	info, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return "", fmt.Errorf("check snapshot file path: %w", err)
	}

	if err == nil && info.IsDir() {
		return "", fmt.Errorf("expected a snapshot file path, got directory %q; use --directory instead", path)
	}

	return path, nil
}
