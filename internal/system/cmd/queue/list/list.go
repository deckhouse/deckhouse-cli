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
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/deckhousequeue"
	"github.com/deckhouse/deckhouse-cli/internal/hookqueue"
	"github.com/deckhouse/deckhouse-cli/internal/hookqueue/view"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/queue/flags"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/queue/operatequeue"
	"github.com/deckhouse/deckhouse-cli/internal/system/monitor"
	"github.com/deckhouse/deckhouse-cli/internal/termview"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

var listLong = templates.LongDesc(`
Show the queues of the Deckhouse leader.

On Module v2, each package owns its hook queues. Positions indicate execution
order within one queue. The controller lists up to ten waiting tasks per queue.
The text count excludes a task already shown as retrying or throttled.
JSON and YAML preserve the controller's original counters and empty queues.

Use "d8 system converge" to check module convergence. On classic clusters,
this command prints the controller's task queues, including the main queue.

© Flant JSC 2025`)

func NewCommand() *cobra.Command {
	listCmd := &cobra.Command{
		Use:           "list",
		Short:         "Show hook queues by package or classic task queues.",
		Long:          listLong,
		SilenceErrors: true,
		SilenceUsage:  true,
		Args:          cobra.NoArgs,
		PreRunE:       flags.ValidateParameters,
		RunE:          listQueues,
	}
	flags.AddFlags(listCmd.Flags())
	AddFlags(listCmd.Flags())
	listCmd.Flags().Lookup("http").Usage = "Use pods/portforward instead of pods/exec on classic clusters with an unprotected controller API."

	return listCmd
}

func listQueues(cmd *cobra.Command, _ []string) error {
	config, kubeCl, err := utilk8s.NewClientSet(cmd)
	if err != nil {
		return fmt.Errorf("set up Kubernetes client: %w", err)
	}

	empty, _ := cmd.Flags().GetBool("show-empty")
	watch, _ := cmd.Flags().GetBool("watch")
	format, _ := cmd.Flags().GetString("output")
	overHTTP, _ := cmd.Flags().GetBool("http")

	source := apiclient.NewLeaderClient(config, kubeCl)

	err = listHookQueues(cmd.Context(), cmd.OutOrStdout(), source, format, empty, watch, overHTTP)
	if !errors.Is(err, apiclient.ErrClassic) {
		return err
	}

	path := deckhousequeue.ListPath(format, empty)
	if err := operatequeue.OperateQueue(cmd.Context(), config, kubeCl, path, watch, overHTTP); err != nil {
		return fmt.Errorf("list classic queues: %w", err)
	}

	return nil
}

func listHookQueues(ctx context.Context, out io.Writer, source *apiclient.LeaderClient, format string, showEmpty, watch, overHTTP bool) error {
	client := func(ctx context.Context) (*apiclient.Client, error) {
		c, err := source.Client(ctx)
		if err != nil {
			return nil, fmt.Errorf("select queue API: %w", err)
		}

		if overHTTP {
			return nil, errors.New("--http selects a classic port-forward. Omit --http to use the Module v2 API")
		}

		return c, nil
	}

	if format != "text" {
		ctx, cancel := context.WithTimeout(ctx, monitor.RequestTimeout)
		defer cancel()

		c, err := client(ctx)
		if err != nil {
			return err
		}

		body, err := c.QueuesRaw(ctx, format)
		if err != nil {
			return fmt.Errorf("read queue dump: %w", err)
		}

		if err := monitor.WriteDump(out, body); err != nil {
			return fmt.Errorf("output queue dump: %w", err)
		}

		return nil
	}

	fetch := func(ctx context.Context) (*hookqueue.Snapshot, error) {
		c, err := client(ctx)
		if err != nil {
			return nil, err
		}

		snapshot, err := c.Queues(ctx, "")
		if err != nil {
			source.Reset()

			return nil, fmt.Errorf("read hook queues: %w", err)
		}

		return snapshot, nil
	}

	render := func(snapshot hookqueue.Snapshot, opts termview.Options) (string, error) {
		return view.Render(snapshot, opts, showEmpty), nil
	}
	if err := monitor.Run(ctx, out, watch, fetch, render); err != nil {
		return fmt.Errorf("queue list: %w", err)
	}

	return nil
}
