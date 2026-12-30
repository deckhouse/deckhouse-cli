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

package list

import (
	"fmt"

	"github.com/spf13/cobra"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/deckhouse"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

var listLong = templates.LongDesc(`
List enabled Deckhouse Kubernetes Platform modules in alphabetical order.

On Module v2, the list includes modules whose status.enabled is true.
The reserved global package is excluded. Both engines return an enabledModules array.

© Flant JSC 2025`)

var outputFormats = []string{"yaml", "json"}

func NewCommand() *cobra.Command {
	listCmd := &cobra.Command{
		Use:           "list",
		Short:         "List enabled modules.",
		Long:          listLong,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE:          listModule,
	}
	utilk8s.AddOutputFlag(listCmd, "yaml", outputFormats...)

	return listCmd
}

func listModule(cmd *cobra.Command, _ []string) error {
	format, err := utilk8s.GetOutputFormat(cmd, outputFormats...)
	if err != nil {
		return fmt.Errorf("resolve output format: %w", err)
	}

	config, kubeCl, err := utilk8s.NewClientSet(cmd)
	if err != nil {
		return fmt.Errorf("list enabled modules: %w", err)
	}

	if err := deckhouse.QueryAPI(cmd.Context(), cmd.OutOrStdout(), config, kubeCl, "", "list", format); err != nil {
		return fmt.Errorf("list enabled modules: %w", err)
	}

	return nil
}
