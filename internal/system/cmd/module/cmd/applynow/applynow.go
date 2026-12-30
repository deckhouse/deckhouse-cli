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

package applynow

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

var applyNowLong = templates.LongDesc(`
Apply a module release immediately, bypassing update windows.

On Module v2, this sets packages.deckhouse.io/apply-now on the Module to the
requested version, skipping windows through that version inclusive. Manual
updates still require approval. On legacy clusters, it annotates the ModuleRelease.

© Flant JSC 2025`)

var applyNowExample = templates.Examples(`
  # Apply a module release immediately
  d8 system module apply-now csi-hpe v0.3.10

  # Apply without 'v' prefix (will be added automatically)
  d8 system module apply-now csi-hpe 0.3.10
`)

func NewCommand() *cobra.Command {
	applyNowCmd := &cobra.Command{
		Use:               "apply-now <module-name> <version>",
		Short:             "Apply a module release immediately, bypassing update windows.",
		Long:              applyNowLong,
		Example:           applyNowExample,
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: cli.CompleteForApplyNow,
		SilenceErrors:     true,
		SilenceUsage:      true,
		RunE:              applyNowRelease,
	}

	return applyNowCmd
}

func applyNowRelease(cmd *cobra.Command, args []string) error {
	moduleName := args[0]
	version := modulereleases.NormalizeVersion(args[1])

	dynamicClient, err := cli.GetDynamicClient(cmd)
	if err != nil {
		return fmt.Errorf("initialize dynamic Kubernetes client: %w", err)
	}

	err = dynamicClient.Do(func(client *moduleapi.Client) error {
		if client.V2 {
			changed, err := modulereleases.UpdateModule(cmd.Context(), client.Modules(), moduleName, version, modulereleases.ApplyNow)
			if err != nil {
				return fmt.Errorf("set update window override: %w", err)
			}

			if !changed {
				fmt.Fprintf(cmd.ErrOrStderr(), "Module %s already has the requested update setting for %s.\n", moduleName, version)
				return nil
			}

			fmt.Fprintf(cmd.OutOrStdout(), "Requested skipping update windows through %s for Module %s.\n", version, moduleName)

			return nil
		}

		return applyNowLegacyRelease(client, moduleName, version)
	})

	return pkgerrors.WithMessagef(err, "apply %s for module %q", version, moduleName)
}

func applyNowLegacyRelease(dynamicClient dynamic.Interface, moduleName, version string) error {
	release, err := modulereleases.GetModuleRelease(dynamicClient, moduleName, version)
	if err != nil {
		if errors.IsNotFound(err) {
			return pkgerrors.WithMessage(cli.SuggestSuitableReleasesOnNotFound(dynamicClient, moduleName, version, modulereleases.CanBeAppliedNow), "look up suitable module releases")
		}

		return fmt.Errorf("failed to get module release: %w", err)
	}

	// Check if already has apply-now annotation
	if release.IsApplyNow {
		fmt.Fprintf(os.Stderr, "%s Module release '%s' already has apply-now annotation.\n", cli.MsgInfo, release.Name)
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

		fmt.Fprintln(os.Stderr, "\nOnly releases in 'Pending' phase can be applied.")

		return nil
	}

	// Apply the apply-now annotation
	err = modulereleases.ApplyNowModuleRelease(dynamicClient, release.Name)
	if err != nil {
		return fmt.Errorf("failed to set apply-now annotation: %w", err)
	}

	fmt.Printf("%s Module release '%s' marked for immediate deployment.\n", cli.MsgInfo, release.Name)
	fmt.Println("   The release will be applied immediately, bypassing update windows.")

	return nil
}
