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

// Package convergecmd implements d8 system converge.
package convergecmd

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/converge"
	"github.com/deckhouse/deckhouse-cli/internal/converge/view"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/monitor"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

func NewCommand() *cobra.Command {
	var watch bool

	cmd := &cobra.Command{
		Use:   "converge",
		Short: "Show what Deckhouse is waiting for in Module v2.",
		Long: `Show the convergence of modules and global hooks on the Deckhouse leader.
The tree shows only the deepest blocker of each module. Ties go by name.
Use JSON or YAML to see the full waitsFor list.

A successful read exits with code 0 even while work is pending.
In scripts, check the boolean "converged" field in JSON or YAML output.`,
		Example: `  d8 system converge
  d8 system converge --watch
  d8 system converge -o json | jq -e '.converged'`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			format, err := utilk8s.GetOutputFormat(cmd, "text", apiclient.OutputJSON, apiclient.OutputYAML)
			if err != nil {
				return fmt.Errorf("converge: %w", err)
			}

			if watch && format != "text" {
				return errors.New("--watch requires text output")
			}

			config, kubeCl, err := utilk8s.NewClientSet(cmd)
			if err != nil {
				return fmt.Errorf("converge: %w", err)
			}

			source := apiclient.NewLeaderClient(config, kubeCl)

			err = run(cmd.Context(), cmd.OutOrStdout(), source, format, watch)
			if errors.Is(err, apiclient.ErrClassic) {
				return errors.New("converge requires Module v2. Use 'd8 system queue main' on this cluster")
			}

			return err
		},
	}

	utilk8s.AddOutputFlag(cmd, "text", "text", apiclient.OutputJSON, apiclient.OutputYAML)
	cmd.Flags().BoolVarP(&watch, "watch", "w", false, "Refresh the tree every second until Ctrl+C (text only).")

	return cmd
}

func run(ctx context.Context, out io.Writer, source *apiclient.LeaderClient, format string, watch bool) error {
	if format != "text" {
		ctx, cancel := context.WithTimeout(ctx, monitor.RequestTimeout)
		defer cancel()

		client, err := source.Client(ctx)
		if err != nil {
			return fmt.Errorf("converge: %w", err)
		}

		return writeDump(ctx, out, client, format)
	}

	fetch := func(ctx context.Context) (*converge.Snapshot, error) {
		client, err := source.Client(ctx)
		if err != nil {
			return nil, fmt.Errorf("converge: %w", err)
		}

		snapshot, err := client.Converge(ctx)
		if err != nil {
			source.Reset()

			return nil, fmt.Errorf("read convergence: %w", err)
		}

		return snapshot, nil
	}

	if err := monitor.Run(ctx, out, watch, fetch, view.Render); err != nil {
		return fmt.Errorf("show convergence: %w", err)
	}

	return nil
}

func writeDump(ctx context.Context, out io.Writer, client *apiclient.Client, format string) error {
	body, err := client.ConvergeRaw(ctx, format)
	if err != nil {
		return fmt.Errorf("read convergence: %w", err)
	}

	if err := monitor.WriteDump(out, body); err != nil {
		return fmt.Errorf("show convergence: %w", err)
	}

	return nil
}
