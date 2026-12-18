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

package collectdebuginfo

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/collect-debug-info/archiveoutput"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/collect-debug-info/debugtar"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/collect-debug-info/virtualizationtar"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

var (
	collectDebugInfoCmdLong = templates.LongDesc(`
		Collect debug info from Deckhouse Kubernetes Platform.

		© Flant JSC 2025`)

	collectDebugInfoCmdExample = templates.Examples(`
		# Save a timestamped archive in the working directory:
		d8 system collect-debug-info

		# Stream the archive to a file:
		d8 system collect-debug-info > deckhouse-debug-$(date +"%Y_%m_%d").tar.gz
		d8 system collect-debug-info > /home/admin/deckhouse-debug-$(date +"%Y_%m_%d").tar.gz

		# The --exclude flag can be used to exclude specific elements from the archive build:
		d8 system collect-debug-info --exclude ccm-logs,csi-controller-logs

		# The --list-exclude flag can be used to list all elements that can be excluded from the archive build
		d8 system collect-debug-info --list-exclude
	`)
)

func NewCommand() *cobra.Command {
	var (
		excludeList []string
		listExclude bool
		output      archiveoutput.Flags
	)

	collectDebugInfoCmd := &cobra.Command{
		Use:           "collect-debug-info",
		Short:         "Collect debug info.",
		Long:          collectDebugInfoCmdLong,
		Example:       collectDebugInfoCmdExample,
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if listExclude {
				fmt.Fprintln(cmd.OutOrStdout(), "List of possible data to exclude:")

				for _, file := range debugtar.GetExcludableFiles() {
					fmt.Fprintln(cmd.OutOrStdout(), file)
				}

				return nil
			}

			if err := debugtar.ValidateExcludes(excludeList); err != nil {
				return fmt.Errorf("validate archive exclusions: %w", err)
			}

			return output.Run(cmd, "deckhouse-debug-", func(writer, diagnostics io.Writer, tempDir string) error {
				config, kubeCl, err := utilk8s.NewClientSet(cmd)
				if err != nil {
					return fmt.Errorf("initialize debug collection client: %w", err)
				}

				return debugtar.Tarball(cmd.Context(), config, kubeCl, excludeList, debugtar.Options{
					Output: writer, Diagnostics: diagnostics, TempDir: tempDir,
					CommandTimeout: output.CommandTimeout, RequestInterval: output.RequestInterval,
				})
			})
		},
	}
	collectDebugInfoCmd.Flags().StringSliceVar(&excludeList, "exclude", []string{}, "Exclude specific files from the debug archive. Use comma-separated names as printed by --list-exclude; the file extension is optional. An unknown name is an error")
	collectDebugInfoCmd.Flags().BoolVarP(&listExclude, "list-exclude", "l", false, "List all files that can be excluded from the debug archive, then exit")
	output.Bind(collectDebugInfoCmd)

	collectDebugInfoCmd.AddCommand(virtualizationtar.NewCommand())

	return collectDebugInfoCmd
}
