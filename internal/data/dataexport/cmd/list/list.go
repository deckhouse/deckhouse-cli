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
	"log/slog"
	"net/http"
	neturl "net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/resource"

	dataio "github.com/deckhouse/deckhouse-cli/internal/data"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataapi"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataexport/util"
	safeClient "github.com/deckhouse/deckhouse-cli/internal/saferequest/client"
)

const (
	cmdName = "list"
)

func cmdExamples() string {
	resp := []string{
		fmt.Sprintf(`  ... -n target-namespace %s my-file-volume /mydir/testdir/`, cmdName),
		fmt.Sprintf(`  ... -n target-namespace %s my-block-volume`, cmdName),
	}

	return strings.Join(resp, "\n")
}

func NewCommand(ctx context.Context, log *slog.Logger) *cobra.Command {
	cmd := &cobra.Command{
		Use:     cmdName + " [flags] data_export_name [/path/]",
		Aliases: []string{"ls"},
		Short:   "List DataExported content information",
		Example: cmdExamples(),
		RunE: func(cmd *cobra.Command, args []string) error {
			return Run(ctx, log, cmd, args)
		},
		Args: func(_ *cobra.Command, args []string) error {
			_, _, err := parseArgs(args)
			return err
		},
	}

	dataio.AddNamespaceFlag(cmd)
	cmd.Flags().Bool("publish", false, "Provide access outside of cluster")
	cmd.Flags().String("ttl", "2m", "Time to live for auto-created DataExport")
	cmd.Flags().Bool("cleanup", false, "Delete auto-created DataExport without prompting (--cleanup=true to delete, --cleanup=false to keep)")
	dataio.AddSkipTLSVerifyFlag(cmd)
	dataio.AddPublishPortFlag(cmd.Flags())

	return cmd
}

func parseArgs(args []string) ( /*deName*/ string /*srcPath*/, string, error) {
	var deName, srcPath string

	if len(args) < 1 || len(args) > 2 {
		return "", "", errors.New("invalid arguments")
	}

	deName, srcPath = args[0], ""
	if len(args) >= 2 {
		srcPath = args[1]
	}

	return deName, srcPath, nil
}

func downloadFunc(
	ctx context.Context,
	log *slog.Logger,
	backend dataapi.Backend,
	namespace, deName, srcPath string,
	publish bool,
	sClient *safeClient.SafeClient,
	foo func(body io.Reader) error,
) error {
	url, volumeMode, subClient, err := util.PrepareDownloadFunc(ctx, log, backend, deName, namespace, publish, sClient)
	if err != nil {
		return fmt.Errorf("prepare download: %w", err)
	}

	var req *http.Request

	switch volumeMode {
	case "Filesystem":
		if srcPath == "" || srcPath[len(srcPath)-1:] != "/" {
			return fmt.Errorf("invalid source path: '%s'", srcPath)
		}

		dataURL, err := neturl.JoinPath(url, srcPath)
		if err != nil {
			return fmt.Errorf("build export path URL: %w", err)
		}

		log.Info("Start listing", slog.String("url", dataURL), slog.String("src_path", srcPath))
		req, _ = http.NewRequest(http.MethodGet, dataURL, nil)
	case "Block":
		log.Info("Start listing", slog.String("url", url))
		req, _ = http.NewRequest(http.MethodHead, url, nil)
	default:
		return fmt.Errorf("%w: %s", dataio.ErrUnsupportedVolumeMode, volumeMode)
	}

	resp, err := subClient.HTTPDo(req.WithContext(ctx))
	if err != nil {
		return fmt.Errorf("HTTPDo: %s", err.Error())
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		const maxLen = 4096

		msg, err := io.ReadAll(io.LimitReader(resp.Body, maxLen))
		if err != nil {
			return fmt.Errorf("Backend response \"%s\"", resp.Status)
		}

		return fmt.Errorf("Backend response \"%s\" Msg: %s", resp.Status, string(msg))
	}

	switch volumeMode {
	case "Block":
		body := ""

		if contLen := resp.Header.Get("Content-Length"); contLen != "" {
			// Convert raw bytes value to human-readable size using k8s quantity library.
			// We deliberately ignore conversion errors and fallback to raw bytes if any.
			if size, err := strconv.ParseInt(contLen, 10, 64); err == nil {
				q := resource.NewQuantity(size, resource.BinarySI)
				body = "Disk size: " + q.String()
			} else {
				body = fmt.Sprintf("Disk size: %s bytes", contLen)
			}
			// Ensure the size information is printed on a dedicated line for better readability.
			body += "\n"
		}

		return foo(strings.NewReader(body))
	case "Filesystem":
		return foo(resp.Body)
	default:
		return fmt.Errorf("%w: %s", dataio.ErrUnsupportedVolumeMode, volumeMode)
	}
}

func Run(ctx context.Context, log *slog.Logger, cmd *cobra.Command, args []string) (err error) {
	ttl, _ := cmd.Flags().GetString("ttl")
	cleanup, _ := cmd.Flags().GetBool("cleanup")
	cleanupExplicit := cmd.Flags().Changed("cleanup")

	// Kept apart from ctx: after the timeout ctx no longer tells about a signal, and the cleanup has to know.
	interruptCtx, stop := util.WithInterrupt(ctx, cmd.Context(), cleanup)
	defer stop()

	defer func() { err = util.ExplainInterrupt(interruptCtx, err) }()

	ctx, cancel := context.WithTimeout(interruptCtx, 5*time.Minute)
	defer cancel()

	dataName, srcPath, err := parseArgs(args)
	if err != nil {
		return fmt.Errorf("arguments parsing error: %s", err.Error())
	}

	flags := cmd.Flags()
	safeClient.SupportNoAuth = false

	sClient, err := safeClient.NewSafeClient(flags)
	if err != nil {
		return fmt.Errorf("initialize Kubernetes client: %w", err)
	}

	dataio.ApplySkipTLSVerify(cmd, sClient)

	if err := dataio.ApplyPublishPort(flags, sClient); err != nil {
		return fmt.Errorf("configure publish port: %w", err)
	}

	namespace, err := dataio.ResolveNamespace(cmd, sClient)
	if err != nil {
		return fmt.Errorf("resolve namespace: %w", err)
	}

	backend, rtClient, err := util.ResolveClientFunc(ctx, sClient, namespace, log)
	if err != nil {
		return fmt.Errorf("resolve DataExport client: %w", err)
	}

	publishFlag, err := dataio.ParsePublishFlag(cmd.Flags())
	if err != nil {
		return fmt.Errorf("parse publish option: %w", err)
	}

	publish, err := dataio.ResolvePublish(ctx, publishFlag, rtClient, sClient, log)
	if err != nil {
		return fmt.Errorf("resolve publish mode: %w", err)
	}

	dataio.WarnUnusedPublishPort(log, sClient.PublishPort(), publish)

	deName, err := util.CreateDataExporterIfNeededFunc(ctx, log, dataName, namespace, publish, ttl, rtClient)

	if deName != dataName {
		stopWarning := util.WarnOnInterrupt(interruptCtx, log, deName, namespace)
		defer stopWarning()
	}

	if err != nil {
		err = fmt.Errorf("prepare DataExport: %w", err)
		if cleanup && errors.Is(err, util.ErrCreateUnconfirmed) {
			err = errors.Join(err, util.CleanupDataExport(interruptCtx, log, deName, namespace, rtClient))
		}

		return err
	}

	if deName == dataName {
		if cleanup {
			log.Warn("--cleanup deletes only a DataExport created by this command, this one is kept", slog.String("name", deName))
		}
	} else {
		log.Info("DataExport created", slog.String("name", deName), slog.String("namespace", namespace))

		// Deferred, so that every failure below leaves no DataExport behind either.
		defer func() {
			if dataio.ShouldCleanup(cleanup, cleanupExplicit) {
				err = errors.Join(err, util.CleanupDataExport(interruptCtx, log, deName, namespace, rtClient))
			}
		}()
	}

	return downloadFunc(ctx, log, backend, namespace, deName, srcPath, publish, sClient, func(body io.Reader) error {
		_, err := io.Copy(os.Stdout, body)
		if err == io.EOF {
			err = nil
		}

		return err
	})
}
