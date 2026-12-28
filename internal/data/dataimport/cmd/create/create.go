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

package create

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	pkgerrors "github.com/pkg/errors"
	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"

	dataio "github.com/deckhouse/deckhouse-cli/internal/data"
	v1alpha1 "github.com/deckhouse/deckhouse-cli/internal/data/dataimport/api/v1alpha1"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataimport/util"
	safeClient "github.com/deckhouse/deckhouse-cli/internal/saferequest/client"
)

const (
	cmdName = "create"
)

func cmdExamples() string {
	resp := []string{
		"  # Create DataImport",
		fmt.Sprintf("    ... %s my-import -n project -f - --ttl 2m --publish --wffc", cmdName),
	}

	return strings.Join(resp, "\n")
}

func NewCommand(ctx context.Context, log *slog.Logger) *cobra.Command {
	cmd := &cobra.Command{
		Use:     cmdName + " [flags] data_import_name",
		Short:   "Create DataImport",
		Example: cmdExamples(),
		RunE: func(cmd *cobra.Command, args []string) error {
			return Run(ctx, log, cmd, args)
		},
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return errors.New("invalid arguments")
			}

			return nil
		},
	}

	dataio.AddNamespaceFlag(cmd)
	cmd.Flags().String("ttl", "2m", "Time to live")
	cmd.Flags().Bool("publish", false, "Provide access outside of cluster")
	cmd.Flags().StringP("file", "f", "", "PVC manifest file path, or - to read it from stdin")
	cmd.Flags().Bool("wffc", false, "Wait for first consumer")

	return cmd
}

func Run(ctx context.Context, log *slog.Logger, cmd *cobra.Command, args []string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	name := args[0]
	namespace, _ := cmd.Flags().GetString(dataio.NamespaceFlag)
	ttl, _ := cmd.Flags().GetString("ttl")
	pvcFilePath, _ := cmd.Flags().GetString("file")
	wffc, _ := cmd.Flags().GetBool("wffc")

	flags := cmd.Flags()

	sc, err := safeClient.NewSafeClient(flags)
	if err != nil {
		return fmt.Errorf("initialize Kubernetes client: %w", err)
	}

	data, err := readManifest(cmd.InOrStdin(), pvcFilePath)
	if err != nil {
		return err
	}

	pvcSpec := &v1alpha1.PersistentVolumeClaimTemplateSpec{}
	if err := yaml.Unmarshal(data, pvcSpec); err != nil {
		return fmt.Errorf("parse PVC: %w", err)
	}

	switch {
	case namespace == "":
		namespace = pvcSpec.Namespace
	case pvcSpec.Namespace != "" && pvcSpec.Namespace != namespace:
		return fmt.Errorf("the namespace from the PVC manifest %q does not match the namespace %q given by --namespace",
			pvcSpec.Namespace, namespace)
	}

	if namespace == "" {
		namespace, err = sc.Namespace()
		if err != nil {
			return fmt.Errorf("resolve namespace: %w", err)
		}
	}

	// Resolved only once the namespace is final: the producer is picked partly from what the user
	// may do in that namespace, and asking about the empty namespace would ask about cluster-wide
	// permission instead — which a user holding rights in one namespace does not have.
	backend, rtClient, err := util.ResolveClientFunc(ctx, sc, namespace, log)
	if err != nil {
		return fmt.Errorf("resolve DataImport client: %w", err)
	}

	publishFlag, err := dataio.ParsePublishFlag(cmd.Flags())
	if err != nil {
		return fmt.Errorf("parse publish option: %w", err)
	}

	publish, err := dataio.ResolvePublish(ctx, publishFlag, rtClient, sc, log)
	if err != nil {
		return fmt.Errorf("resolve publish mode: %w", err)
	}

	if err := util.CreateDataImport(ctx, backend, name, namespace, ttl, publish, wffc, pvcSpec, rtClient); err != nil {
		return fmt.Errorf("create DataImport: %w", err)
	}

	log.Info("DataImport created", slog.String("name", name), slog.String("namespace", namespace))

	return nil
}

func readManifest(stdin io.Reader, path string) ([]byte, error) {
	if path == "-" {
		data, err := io.ReadAll(stdin)
		if err != nil {
			return nil, fmt.Errorf("read the PVC manifest from stdin: %w", err)
		}

		return data, nil
	}

	data, err := os.ReadFile(path)

	return data, pkgerrors.WithMessage(err, "read import manifest")
}
