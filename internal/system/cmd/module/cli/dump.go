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

package cli

import (
	"fmt"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/deckhouse"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

// NewDumpCommand defines the common arguments and formats for values and snapshots.
func NewDumpCommand(verb string) *cobra.Command {
	cmd := &cobra.Command{
		Use:           verb + " <module>",
		Args:          cobra.ExactArgs(1),
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if len(validation.IsDNS1123Subdomain(name)) > 0 {
				return fmt.Errorf("invalid module name %q", name)
			}

			format, err := utilk8s.GetOutputFormat(cmd, apiclient.OutputYAML, apiclient.OutputJSON)
			if err != nil {
				return fmt.Errorf("resolve output format: %w", err)
			}

			config, kubeCl, err := utilk8s.NewClientSet(cmd)
			if err != nil {
				return fmt.Errorf("read module %s: %w", verb, err)
			}

			return deckhouse.QueryAPI(cmd.Context(), cmd.OutOrStdout(), config, kubeCl, name, verb, format)
		},
	}
	utilk8s.AddOutputFlag(cmd, apiclient.OutputYAML, apiclient.OutputYAML, apiclient.OutputJSON)

	return cmd
}
