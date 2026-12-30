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

package approve

import (
	"fmt"
	"os"

	pkgerrors "github.com/pkg/errors"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/dynamic"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/api/v1alpha1"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/cli"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/modulereleases"
)

var approveLong = templates.LongDesc(`
Approve a pending module release for installation.

On Module v2, this selects the next step from status.update.plan by writing
spec.packageVersion. On legacy clusters, it annotates the pending ModuleRelease.

© Flant JSC 2025`)

var approveExample = templates.Examples(`
  # Approve a specific module release
  d8 system module approve csi-hpe v0.3.10

  # Approve without 'v' prefix (will be added automatically)
  d8 system module approve csi-hpe 0.3.10
`)

func NewCommand() *cobra.Command {
	approveCmd := &cobra.Command{
		Use:               "approve <module-name> <version>",
		Short:             "Approve a pending module release for Manual update policy.",
		Long:              approveLong,
		Example:           approveExample,
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: cli.CompleteForApprove,
		SilenceErrors:     true,
		SilenceUsage:      true,
		RunE:              approveRelease,
	}

	return approveCmd
}

func approveRelease(cmd *cobra.Command, args []string) error {
	moduleName := args[0]
	version := modulereleases.NormalizeVersion(args[1])

	dynamicClient, err := cli.GetDynamicClient(cmd)
	if err != nil {
		return fmt.Errorf("initialize dynamic Kubernetes client: %w", err)
	}

	err = dynamicClient.Do(func(client *moduleapi.Client) error {
		if client.V2 {
			changed, err := modulereleases.UpdateModule(cmd.Context(), client.Modules(), moduleName, version, modulereleases.Approve)
			if err != nil {
				return fmt.Errorf("select package version: %w", err)
			}

			if !changed {
				fmt.Fprintf(cmd.ErrOrStderr(), "Module %s already has the requested update setting for %s.\n", moduleName, version)
				return nil
			}

			fmt.Fprintf(cmd.OutOrStdout(), "Selected %s for Module %s.\n", version, moduleName)

			return nil
		}

		return approveLegacyRelease(client, moduleName, version)
	})

	return pkgerrors.WithMessagef(err, "approve %s for module %q", version, moduleName)
}

func approveLegacyRelease(dynamicClient dynamic.Interface, moduleName, version string) error {
	release, err := modulereleases.GetModuleRelease(dynamicClient, moduleName, version)
	if err != nil {
		if errors.IsNotFound(err) {
			return pkgerrors.WithMessage(cli.SuggestSuitableReleasesOnNotFound(dynamicClient, moduleName, version, modulereleases.CanBeApproved), "look up suitable module releases")
		}

		return fmt.Errorf("failed to get module release: %w", err)
	}

	// Check if already approved
	if release.IsApproved {
		fmt.Fprintf(os.Stderr, "%s Module release '%s' is already approved.\n", cli.MsgInfo, release.Name)
		fmt.Fprintf(os.Stderr, "   Phase: %s\n", release.Phase)

		if release.Message != "" {
			fmt.Fprintf(os.Stderr, "   Message: %s\n", release.Message)
		}

		return nil
	}

	// Check if the release is in Pending phase
	if release.Phase != v1alpha1.ModuleReleasePhasePending {
		fmt.Fprintf(os.Stderr, "%s Module release '%s' is not in Pending phase.\n", cli.MsgWarn, release.Name)
		fmt.Fprintf(os.Stderr, "   Current phase: %s\n", release.Phase)

		if release.Message != "" {
			fmt.Fprintf(os.Stderr, "   Message: %s\n", release.Message)
		}

		fmt.Fprintln(os.Stderr, "\nOnly releases in 'Pending' phase can be approved.")

		return nil
	}

	// Apply the approved annotation
	err = modulereleases.ApproveModuleRelease(dynamicClient, release.Name)
	if err != nil {
		return fmt.Errorf("failed to approve module release: %w", err)
	}

	fmt.Printf("%s Module release '%s' approved.\n", cli.MsgInfo, release.Name)
	fmt.Println("   The release will be deployed according to the update policy.")

	return nil
}
