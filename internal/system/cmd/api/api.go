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

package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"

	pkgerrors "github.com/pkg/errors"
	"github.com/spf13/cobra"
	"golang.org/x/term"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/kubectl/pkg/util/templates"

	queueview "github.com/deckhouse/deckhouse-cli/internal/hookqueue/view"
	packagesview "github.com/deckhouse/deckhouse-cli/internal/packages/view"
	schedulerview "github.com/deckhouse/deckhouse-cli/internal/scheduler/view"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/system/monitor"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

const outputText = "text"

var apiLong = templates.LongDesc(`
Query the runtime API of the Deckhouse controller (/api/v1).

The controller serves the API only when it runs Module v2
(DECKHOUSE_ENABLE_MODULE_V2=true). A protected controller API
(enableProtectedControllerAPI) is reached over HTTPS at the Pod IP with the
current kubeconfig identity. An unprotected one is reached through the
Kubernetes pods/proxy subresource. The packages commands use the private
Unix socket in the deckhouse container and require create on pods/exec.

© Flant JSC 2026`)

// NewCommand returns the hidden "api" command tree, one leaf per API route.
func NewCommand() *cobra.Command {
	apiCmd := &cobra.Command{
		Use:    "api",
		Short:  "Query the runtime API of the Deckhouse controller.",
		Long:   apiLong,
		Hidden: true,
	}

	apiCmd.PersistentFlags().String("pod", "", "Controller pod to query instead of the leader.")

	apiCmd.AddCommand(
		newHealthzCommand(),
		newReadyzCommand(),
		newEndpointsCommand(),
		newMetricsCommand(),
		newPprofCommand(),
		newGetCommand(),
		newQueuesCommand(),
		newSchedulerCommand(),
		newRequirementsCommand(),
		newPackagesCommand(),
	)

	return apiCmd
}

func newHealthzCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "healthz",
		Short: "Check that the controller process is up (GET /healthz).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			status, err := client.Healthz(cmd.Context())
			if err != nil {
				return fmt.Errorf("check API health: %w", err)
			}

			fmt.Fprintln(cmd.OutOrStdout(), status)

			return nil
		},
	}
}

func newReadyzCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "readyz",
		Short: "Check the readiness of the controller replica (GET /readyz); fails while it is not ready.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			readiness, err := client.Readyz(cmd.Context())
			if err != nil {
				return fmt.Errorf("check API readiness: %w", err)
			}

			if !readiness.Ready {
				return fmt.Errorf("%w: %s", apiclient.ErrNotReady, readiness.Message)
			}

			fmt.Fprintln(cmd.OutOrStdout(), readiness.Message)

			return nil
		},
	}
}

func newEndpointsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "endpoints",
		Short: "List the routes the API serves (GET /endpoints).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			endpoints, err := client.Endpoints(cmd.Context())
			if err != nil {
				return fmt.Errorf("list API endpoints: %w", err)
			}

			for _, endpoint := range endpoints {
				fmt.Fprintln(cmd.OutOrStdout(), endpoint.Method, endpoint.Path)
			}

			return nil
		},
	}
}

func newMetricsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "metrics",
		Short: "Print the Prometheus metrics of the controller (GET /metrics).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			metrics, err := client.Metrics(cmd.Context())
			if err != nil {
				return fmt.Errorf("fetch API metrics: %w", err)
			}

			return writeText(cmd.OutOrStdout(), metrics)
		},
	}
}

func newPprofCommand() *cobra.Command {
	pprofCmd := &cobra.Command{
		Use:   "pprof NAME",
		Short: "Fetch /debug/pprof/NAME: heap, goroutine, allocs, block, mutex, threadcreate, profile, trace, cmdline or symbol.",
		Example: `  d8 system api pprof heap > heap.pprof
  d8 system api pprof profile --seconds 30 > cpu.pprof
  d8 system api pprof goroutine --debug 2`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			seconds, err := cmd.Flags().GetInt("seconds")
			if err != nil {
				return fmt.Errorf("read seconds flag: %w", err)
			}

			debug, err := cmd.Flags().GetInt("debug")
			if err != nil {
				return fmt.Errorf("read debug flag: %w", err)
			}

			// Profiles are binary unless debug asks named ones for text; cmdline and symbol are text anyway.
			binary := debug == 0 && args[0] != "cmdline" && args[0] != "symbol"
			if binary && cmd.OutOrStdout() == os.Stdout && term.IsTerminal(int(os.Stdout.Fd())) {
				return errors.New("refusing to write a binary profile to the terminal: redirect stdout to a file or pass --debug 1")
			}

			query := url.Values{}
			if seconds > 0 {
				query.Set("seconds", strconv.Itoa(seconds))
			}

			if debug > 0 {
				query.Set("debug", strconv.Itoa(debug))
			}

			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			profile, err := client.Pprof(cmd.Context(), args[0], query)
			if err != nil {
				return fmt.Errorf("fetch profile: %w", err)
			}

			_, err = cmd.OutOrStdout().Write(profile)

			return pkgerrors.WithMessage(err, "write profile")
		},
	}

	pprofCmd.Flags().Int("seconds", 0, "How long profile and trace record.")
	pprofCmd.Flags().Int("debug", 0, "Text format of named profiles: 1 or 2 (0 writes the binary format).")

	return pprofCmd
}

func newGetCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "get PATH",
		Short: "GET any route and print the answer as it comes.",
		Example: `  d8 system api get '/api/v1/queues/dump?output=yaml'
  d8 system api get /debug/vars`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target, err := url.Parse(args[0])
			if err != nil || !strings.HasPrefix(target.Path, "/") {
				return fmt.Errorf("PATH must be an absolute path with an optional query, got %q", args[0])
			}

			client, err := publicAPI.newClient(cmd)
			if err != nil {
				return err
			}

			body, err := client.Get(cmd.Context(), target.EscapedPath(), target.Query())
			if err != nil {
				return fmt.Errorf("fetch API resource: %w", err)
			}

			_, err = cmd.OutOrStdout().Write(body)

			return pkgerrors.WithMessage(err, "write API response")
		},
	}
}

func newQueuesCommand() *cobra.Command {
	queuesCmd := &cobra.Command{Use: "queues", Short: "Hook queues of the packages."}

	dumpCmd := &cobra.Command{
		Use:   "dump",
		Short: "Dump package hook queues (GET " + apiclient.APIPrefix + "/queues/dump).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			name, err := cmd.Flags().GetString("name")
			if err != nil {
				return fmt.Errorf("read name flag: %w", err)
			}

			return publicAPI.runDump(cmd, apiclient.APIPrefix+"/queues/dump", name, func(ctx context.Context, client *apiclient.Client, w io.Writer) error {
				dump, err := client.Queues(ctx, name)
				if err != nil {
					return fmt.Errorf("list queues: %w", err)
				}

				// A named package can have only idle queues.
				text := queueview.Render(*dump, monitor.Options(w), name != "")

				return writeText(w, []byte(text))
			})
		},
	}

	dumpCmd.Flags().String("name", "", "Only the queues of this package.")
	addOutputFlag(dumpCmd, true)
	queuesCmd.AddCommand(dumpCmd)

	return queuesCmd
}

func newSchedulerCommand() *cobra.Command {
	schedulerCmd := &cobra.Command{Use: "scheduler", Short: "Scheduling state of the packages."}

	dumpCmd := &cobra.Command{
		Use:   "dump",
		Short: "Show scheduling decisions for Module v2 packages.",
		Example: `  d8 system api scheduler dump -o text
  d8 system api scheduler dump --name monitoring-kubernetes -o text`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			name, err := cmd.Flags().GetString("name")
			if err != nil {
				return fmt.Errorf("read name flag: %w", err)
			}

			return publicAPI.runDump(cmd, apiclient.APIPrefix+"/scheduler/dump", name, func(ctx context.Context, client *apiclient.Client, w io.Writer) error {
				if name == "" {
					dump, err := client.Scheduler(ctx)
					if err != nil {
						return fmt.Errorf("query scheduler: %w", err)
					}

					return writeText(w, []byte(schedulerview.Render(*dump, monitor.Options(w))))
				}

				node, err := client.SchedulerNode(ctx, name)
				if err != nil {
					return fmt.Errorf("query scheduler node: %w", err)
				}

				return writeText(w, []byte(schedulerview.RenderNode(name, *node, monitor.Options(w))))
			})
		},
	}

	dumpCmd.Flags().String("name", "", "Show one package. Text output includes the decision, dependencies and subscriptions.")
	addOutputFlag(dumpCmd, true)
	schedulerCmd.AddCommand(dumpCmd)

	return schedulerCmd
}

func newRequirementsCommand() *cobra.Command {
	requirementsCmd := &cobra.Command{Use: "requirements", Short: "Values stored for the release requirement checks."}

	dumpCmd := &cobra.Command{
		Use:   "dump",
		Short: "Dump the requirement values (GET " + apiclient.APIPrefix + "/requirements/dump).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return publicAPI.runDump(cmd, apiclient.APIPrefix+"/requirements/dump", "", nil)
		},
	}

	addOutputFlag(dumpCmd, false)
	requirementsCmd.AddCommand(dumpCmd)

	return requirementsCmd
}

func newPackagesCommand() *cobra.Command {
	packagesCmd := &cobra.Command{
		Use:   "packages",
		Short: "Inspect applications and modules over the private controller socket.",
		Long: templates.LongDesc(`
  Query the Module v2 packages API in the deckhouse container.
  Requires create on pods/exec in d8-system. Dumps, snapshots and rendered manifests can
  include sensitive values. Use packages dump -o text for status information.`),
	}

	dumpCmd := &cobra.Command{
		Use:   "dump",
		Short: "Show Module v2 applications and modules, including pending updates and hook failures.",
		Long: templates.LongDesc(`
  Inspect packages over the controller's private socket. Requires create on pods/exec in d8-system.
  Use -o text for a summary or add --name for details. Raw YAML and JSON dumps may contain
  sensitive package values and registry credentials.`),
		Example: `  d8 system api packages dump -o text
  d8 system api packages dump --name monitoring-kubernetes -o text`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			name, err := cmd.Flags().GetString("name")
			if err != nil {
				return fmt.Errorf("read name flag: %w", err)
			}

			return packagesAPI.runDump(cmd, apiclient.APIPrefix+"/packages/dump", name, func(ctx context.Context, client *apiclient.Client, w io.Writer) error {
				if name == "" {
					dump, err := client.Packages(ctx)
					if err != nil {
						return fmt.Errorf("list packages: %w", err)
					}

					return writeText(w, []byte(packagesview.Render(*dump, monitor.Options(w))))
				}

				pkg, err := client.Package(ctx, name)
				if name == "global" && errors.Is(err, apiclient.ErrUnknownPackage) {
					return fmt.Errorf("%w. Use 'd8 system api packages global dump' for the global module", err)
				}

				if err != nil {
					return fmt.Errorf("get package: %w", err)
				}

				return writeText(w, []byte(packagesview.RenderPackage(name, *pkg, monitor.Options(w))))
			})
		},
	}

	dumpCmd.Flags().String("name", "", "Show one module or namespace.name application. Text output includes lifecycle, hooks and queues.")
	addOutputFlag(dumpCmd, true)

	globalCmd := &cobra.Command{Use: "global", Short: "The global module."}
	globalDumpCmd := &cobra.Command{
		Use:   "dump",
		Short: "Dump the global module (GET " + apiclient.APIPrefix + "/packages/global/dump).",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return packagesAPI.runDump(cmd, apiclient.APIPrefix+"/packages/global/dump", "", nil)
		},
	}

	addOutputFlag(globalDumpCmd, false)
	globalCmd.AddCommand(globalDumpCmd)

	renderCmd := &cobra.Command{
		Use:   "render NAME",
		Short: "Render the Helm manifests of a package (GET " + apiclient.APIPrefix + "/packages/render/NAME).",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := packagesAPI.newClient(cmd)
			if err != nil {
				return err
			}

			manifests, err := client.Render(cmd.Context(), args[0])
			if err != nil {
				return fmt.Errorf("render package: %w", err)
			}

			return writeText(cmd.OutOrStdout(), []byte(manifests))
		},
	}

	snapshotsCmd := &cobra.Command{
		Use:   "snapshots NAME",
		Short: "Dump the hook snapshots of a package (GET " + apiclient.APIPrefix + "/packages/snapshots/NAME).",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return packagesAPI.runDump(cmd, apiclient.APIPrefix+"/packages/snapshots/"+url.PathEscape(args[0]), "", nil)
		},
	}

	addOutputFlag(snapshotsCmd, false)

	packagesCmd.AddCommand(dumpCmd, globalCmd, renderCmd, snapshotsCmd)

	return packagesCmd
}

type apiAccess uint8

const (
	publicAPI apiAccess = iota
	packagesAPI
)

// newClient connects to the named replica or leader using its configured API transport.
func (access apiAccess) newClient(cmd *cobra.Command) (*apiclient.Client, error) {
	kubeconfigPath, err := cmd.Flags().GetString("kubeconfig")
	if err != nil {
		return nil, fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	contextName, err := cmd.Flags().GetString("context")
	if err != nil {
		return nil, fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	config, kubeCl, err := utilk8s.SetupK8sClientSet(kubeconfigPath, contextName)
	if err != nil {
		return nil, fmt.Errorf("Failed to setup Kubernetes client: %w", err)
	}

	podName, err := cmd.Flags().GetString("pod")
	if err != nil {
		return nil, fmt.Errorf("read pod flag: %w", err)
	}

	var pod *corev1.Pod
	if podName != "" {
		pod, err = apiclient.Pod(cmd.Context(), kubeCl, podName)
	} else {
		pod, err = apiclient.LeaderPod(cmd.Context(), kubeCl)
	}

	if err != nil {
		return nil, fmt.Errorf("find Deckhouse controller pod: %w", err)
	}

	var apiClient *apiclient.Client

	if access == packagesAPI {
		apiClient, err = apiclient.NewPackagesForPod(config, kubeCl, pod)
	} else {
		apiClient, err = apiclient.NewForPod(cmd.Context(), config, kubeCl, pod)
	}

	return apiClient, pkgerrors.WithMessage(err, "create Deckhouse API client")
}

// addOutputFlag registers -o; text is offered where a summary view exists.
func addOutputFlag(cmd *cobra.Command, withText bool) {
	usage := "Output format: yaml|json, as the API encodes it."
	if withText {
		usage = "Output format: yaml|json, as the API encodes it, or text for a summary."
	}

	cmd.Flags().StringP("output", "o", apiclient.OutputYAML, usage)
}

// runDump prints the dump at path as the API encodes it in yaml or json, or hands
// the typed client to text for the summary view. A non-empty name narrows the dump.
func (access apiAccess) runDump(cmd *cobra.Command, path, name string, text func(context.Context, *apiclient.Client, io.Writer) error) error {
	format, err := cmd.Flags().GetString("output")
	if err != nil {
		return fmt.Errorf("read output format: %w", err)
	}

	switch {
	case format == apiclient.OutputYAML, format == apiclient.OutputJSON:
	case format == outputText && text != nil:
	case text != nil:
		return fmt.Errorf("unknown output %q, want yaml, json or text", format)
	default:
		return fmt.Errorf("unknown output %q, want yaml or json", format)
	}

	client, err := access.newClient(cmd)
	if err != nil {
		return err
	}

	if format == outputText {
		return text(cmd.Context(), client, cmd.OutOrStdout())
	}

	query := url.Values{"output": {format}}
	if name != "" {
		query.Set("name", name)
	}

	body, err := client.Get(cmd.Context(), path, query)
	if err != nil {
		return fmt.Errorf("fetch diagnostic data: %w", err)
	}

	return writeText(cmd.OutOrStdout(), body)
}

// writeText writes body and makes sure it ends with a newline.
func writeText(w io.Writer, body []byte) error {
	if _, err := w.Write(body); err != nil {
		return fmt.Errorf("write API response: %w", err)
	}

	if len(body) > 0 && body[len(body)-1] != '\n' {
		_, err := io.WriteString(w, "\n")

		return pkgerrors.WithMessage(err, "write API response")
	}

	return nil
}
