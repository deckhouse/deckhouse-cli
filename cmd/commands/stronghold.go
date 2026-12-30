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

package commands

import (
	vaultcommand "github.com/hashicorp/vault/command"
	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/strongholddiscovery"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

func NewStrongholdCommand() *cobra.Command {
	strongholdCmd := &cobra.Command{
		Use:                "stronghold [command] [args...]",
		Short:              "Deckhouse Stronghold commands",
		SilenceErrors:      true,
		SilenceUsage:       true,
		DisableFlagParsing: true,
		RunE: func(_ *cobra.Command, args []string) error {
			return runStronghold(args)
		},
	}

	for _, sub := range StrongholdSubcommands() {
		strongholdCmd.AddCommand(sub)
	}

	return strongholdCmd
}

func runStronghold(args []string) error {
	strongholddiscovery.ApplyFromCluster()

	if code := vaultcommand.Run(args); code != 0 {
		return diagnostic.SilentExit(code)
	}

	return nil
}
