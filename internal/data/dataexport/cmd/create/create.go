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

package create

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/spf13/cobra"

	dataio "github.com/deckhouse/deckhouse-cli/internal/data"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataexport/util"
	safeClient "github.com/deckhouse/deckhouse-cli/internal/saferequest/client"
)

const (
	cmdName = "create"
)

func cmdExamples() string {
	resp := []string{
		"  # Start data exporting for PVC 'test-pvc-name'",
		fmt.Sprintf("    ... %s export-name pvc/test-pvc-name", cmdName),
		"  # Start data exporting with extra flags",
		fmt.Sprintf("    ... %s --kubeconfig='kube_tmp.conf' -n target-namespace --ttl 17m export-name pvc/test-pvc-name", cmdName),
	}

	return strings.Join(resp, "\n")
}

func NewCommand(ctx context.Context, log *slog.Logger) *cobra.Command {
	cmd := &cobra.Command{
		Use:     cmdName + " [flags] data_export_name volume_type/volume_name",
		Short:   "Create dataexport kubernetes resource",
		Example: cmdExamples(),
		RunE: func(cmd *cobra.Command, args []string) error {
			return Run(ctx, log, cmd, args)
		},
		Args: func(_ *cobra.Command, args []string) error {
			_, _, _, err := parseArgs(args)
			return err
		},
	}

	dataio.AddNamespaceFlag(cmd)
	cmd.Flags().String("ttl", "2m", "Time to live")
	cmd.Flags().Bool("publish", false, "Provide access outside of cluster")

	return cmd
}

func parseArgs(args []string) ( /*deName*/ string /*volumeKind*/, string /*volumeNamestring*/, string, error) {
	var deName, volumeKind, volumeName string

	if len(args) != 2 {
		return "", "", "", errors.New("invalid arguments")
	}

	deName = args[0]

	resourceTypeAndName := strings.Split(args[1], "/")
	if len(resourceTypeAndName) != 2 {
		return "", "", "", errors.New("invalid volume format, expect: <type>/<name>")
	}

	volumeKind, volumeName = strings.ToLower(resourceTypeAndName[0]), resourceTypeAndName[1]
	switch volumeKind {
	case "pvc", "persistentvolumeclaim":
		volumeKind = dataio.PersistentVolumeClaimKind
	case "vs", "volumesnapshot":
		volumeKind = dataio.VolumeSnapshotKind
	case "vd", "virtualdisk":
		volumeKind = dataio.VirtualDiskKind
	case "vds", "virtualdisksnapshot":
		volumeKind = dataio.VirtualDiskSnapshotKind
	default:
		return "", "", "", errors.New("invalid volume type; valid values: pvc | persistentvolumeclaim | vs | volumesnapshot | vd | virtualdisk | vds | virtualdisksnapshot")
	}

	return deName, volumeKind, volumeName, nil
}

func Run(ctx context.Context, log *slog.Logger, cmd *cobra.Command, args []string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()

	ttl, _ := cmd.Flags().GetString("ttl")

	deName, volumeKind, volumeName, err := parseArgs(args)
	if err != nil {
		return err
	}

	flags := cmd.Flags()

	sc, err := safeClient.NewSafeClient(flags)
	if err != nil {
		return fmt.Errorf("initialize Kubernetes client: %w", err)
	}

	namespace, err := dataio.ResolveNamespace(cmd, sc)
	if err != nil {
		return fmt.Errorf("resolve namespace: %w", err)
	}

	_, rtClient, err := util.ResolveClientFunc(ctx, sc, namespace, log)
	if err != nil {
		return fmt.Errorf("resolve DataExport client: %w", err)
	}

	publishFlag, err := dataio.ParsePublishFlag(cmd.Flags())
	if err != nil {
		return fmt.Errorf("parse publish option: %w", err)
	}

	publish, err := dataio.ResolvePublish(ctx, publishFlag, rtClient, sc, log)
	if err != nil {
		return fmt.Errorf("resolve publish mode: %w", err)
	}

	group, err := dataio.KindToGroup(volumeKind)
	if err != nil {
		return fmt.Errorf("resolve source API group: %w", err)
	}

	err = util.CreateDataExport(ctx, deName, namespace, ttl, group, volumeKind, volumeName, publish, rtClient)
	if err != nil {
		return fmt.Errorf("create DataExport: %w", err)
	}

	log.Info("DataExport created", slog.String("name", deName), slog.String("namespace", namespace))

	return nil
}
