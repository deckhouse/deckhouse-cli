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

package mainqueue

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/deckhousequeue"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/queue/flags"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/queue/operatequeue"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
	"github.com/deckhouse/deckhouse-cli/pkg/diagnostic"
)

const moduleV2Hint diagnostic.Message = `The main queue is not available in Module v2.

Use 'd8 system converge' to check module convergence.
Use 'd8 system queue list' to inspect hook queues.`

const mainQueueLong = `Dump the main task queue on classic Deckhouse clusters.

` + string(moduleV2Hint) + `

© Flant JSC 2025`

func NewCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:           "main",
		Short:         "Dump the main task queue on classic clusters.",
		Long:          mainQueueLong,
		SilenceErrors: true,
		SilenceUsage:  true,
		PreRunE:       flags.ValidateParameters,
		RunE:          mainQueue,
	}
	flags.AddFlags(cmd.Flags())

	return cmd
}

func mainQueue(cmd *cobra.Command, _ []string) error {
	kubeconfigPath, _ := cmd.Flags().GetString("kubeconfig")
	contextName, _ := cmd.Flags().GetString("context")

	config, kubeCl, err := utilk8s.SetupK8sClientSet(kubeconfigPath, contextName)
	if err != nil {
		return fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	ctx := cmd.Context()

	pod, err := apiclient.LeaderPod(ctx, kubeCl)
	if err != nil {
		return fmt.Errorf("find Deckhouse leader: %w", err)
	}

	enabled, err := apiclient.ModuleV2Enabled(pod)
	if err != nil {
		return fmt.Errorf("detect module engine: %w", err)
	}

	if enabled {
		return moduleV2Hint
	}

	format, _ := cmd.Flags().GetString("output")
	overHTTP, _ := cmd.Flags().GetBool("http")

	fetch := deckhousequeue.FetchPodViaExec
	if overHTTP {
		fetch = operatequeue.FetchPodViaHTTP
	}

	out, err := fetch(ctx, config, kubeCl, pod, deckhousequeue.MainPath(format))
	if err != nil {
		return fmt.Errorf("Error list main queue: %w", err)
	}

	if _, err := fmt.Fprintln(cmd.OutOrStdout(), out); err != nil {
		return fmt.Errorf("write main queue: %w", err)
	}

	return nil
}
