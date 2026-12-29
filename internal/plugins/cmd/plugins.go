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

package pluginscmd

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	dkplog "github.com/deckhouse/deckhouse/pkg/log"

	"github.com/deckhouse/deckhouse-cli/internal/plugins"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/cmd/errdetect"
	"github.com/deckhouse/deckhouse-cli/internal/plugins/flags"
	rppflags "github.com/deckhouse/deckhouse-cli/internal/rpp/flags"
)

// NewCommand returns the `d8 dist plugins` command tree for managing plugins.
// builtinCommands are built-in command names that satisfy a plugin dependency of
// the same name (e.g. delivery-kit) until such capabilities ship as standalone
// plugins.
func NewCommand(logger *dkplog.Logger, builtinCommands []string) *cobra.Command {
	manager := plugins.NewManager(logger)
	manager.SetBuiltinCommands(builtinCommands)

	cmd := &cobra.Command{
		Use:   "plugins",
		Short: "Manage Deckhouse CLI plugins",
		Long: "Manage Deckhouse CLI plugins.\n\n" +
			"Plugins are pulled from the in-cluster registry-packages-proxy, authenticated by the\n" +
			"current kubeconfig identity.\n\n" +
			"Installing a plugin that is already present updates it: 'd8 dist plugins install <name>',\n" +
			"or 'd8 dist plugins install --all' for every installed plugin at once.\n\n" +
			"Environment variables:\n" +
			"  " + flags.EnvSkipClusterChecks + "=1  skip cluster-side plugin requirement checks\n" +
			"  " + flags.EnvPluginsDir + "                plugins directory (same as --plugins-dir)\n" +
			"  " + rppflags.EnvEndpoint + "                   registry-packages-proxy base URL\n" +
			"  " + rppflags.EnvCAFile + "                    PEM CA bundle for proxy TLS verification\n" +
			"  KUBECONFIG                        path to the kubeconfig file",
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			configureDirectory(cmd, manager)

			// init plugin services for subcommands after flags are parsed.
			// PersistentPreRunE is outside wrapProxyDiagnostics, so classify
			// proxy/discovery failures here too.
			if err := manager.InitPluginServices(cmd.Context()); err != nil {
				if diag := errdetect.Diagnose(err); diag != nil {
					return diag
				}

				return fmt.Errorf("initialize plugin services: %w", err)
			}

			if err := manager.EnsureInstallRoot(); err != nil {
				logger.Warn("failed to ensure plugin root directory", slog.String("error", err.Error()))
			}

			return nil
		},
	}

	cmd.AddCommand(newListCommand(manager, logger))
	cmd.AddCommand(newVersionsCommand(manager))
	cmd.AddCommand(newContractCommand(manager, logger))
	cmd.AddCommand(newInstallCommand(manager))

	// Both remove and remove all are local, including when invoked by alias.
	remove := newRemoveCommand(manager)
	remove.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		configureDirectory(cmd, manager)
		return manager.EnsureInstallRoot()
	}
	cmd.AddCommand(remove)

	// Only the plugin-specific flags: the cluster access flags (kubeconfig/
	// context, rpp-*) are owned by the parent `d8 dist` command.
	flags.AddFlags(cmd.PersistentFlags())

	// legacy --source bypass (temporary, hidden): direct registry access, see
	// internal/plugins/flags/source_legacy.go.
	flags.AddLegacySourceFlags(cmd.PersistentFlags())

	wrapProxyDiagnostics(cmd)

	return cmd
}

// Pin even an explicit default path. Only an implicit default may fall back to HOME.
func configureDirectory(cmd *cobra.Command, manager *plugins.Manager) {
	if cmd.Flags().Changed("plugins-dir") {
		manager.SetDirectory(flags.DeckhousePluginsDir)
	} else if dir := os.Getenv(flags.EnvPluginsDir); dir != "" {
		manager.SetDirectory(dir)
	}
}

// wrapProxyDiagnostics turns recognized registry-packages-proxy failures into
// colored diagnostics at the command level (per pkg/diagnostic: classify in the
// command, never in root.go). It wraps every RunE in the tree. errdetect.Diagnose
// returns nil for non-proxy and already-diagnosed errors, so those pass through.
func wrapProxyDiagnostics(cmd *cobra.Command) {
	if cmd.RunE != nil {
		inner := cmd.RunE
		cmd.RunE = func(c *cobra.Command, args []string) error {
			err := inner(c, args)
			if diag := errdetect.Diagnose(err); diag != nil {
				return diag
			}

			return err
		}
	}

	for _, sub := range cmd.Commands() {
		wrapProxyDiagnostics(sub)
	}
}
