package debugtar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

// Tarball collects the cluster-wide debug archive.
func Tarball(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, excludeFiles []string, opts Options) error {
	if err := ValidateExcludes(excludeFiles); err != nil {
		return err
	}

	pod, err := deckhousePod(ctx, kubeCl, opts.CommandTimeout)
	if err != nil {
		return err
	}

	moduleV2, err := apiclient.ModuleV2Enabled(pod)
	if err != nil {
		return fmt.Errorf("detect module engine: %w", err)
	}

	client := moduleapi.Discover(nil, kubeCl.Discovery())
	client.OnFallback = func(error) {
		fmt.Fprintln(opts.Diagnostics, "Module v2 readiness unavailable, trying legacy modules.")
	}
	activeModules, modulesErr := moduleapi.WithFallback(client, func(c *moduleapi.Client) (map[string]bool, error) {
		modulesCtx, cancel := context.WithTimeout(ctx, opts.CommandTimeout)
		defer cancel()

		return fetchActiveModules(modulesCtx, config, kubeCl, pod.Name, c.V2)
	})

	if err := ctx.Err(); err != nil {
		return err
	}

	// The leader exposes controller snapshots independently of the served Module resources.
	templates := archiveCommands(moduleV2, client.V2)
	commands, skipped := filterAndExpandCommands(templates, activeModules, modulesErr == nil, newExcludeSet(excludeFiles))

	var report string
	if modulesErr != nil {
		report = fmt.Sprintf("Could not fetch the list of active modules: %v\nCollection continues without module filtering.\n", modulesErr)
		if len(skipped) > 0 {
			report += fmt.Sprintf("Skipped module-dependent entries: %s\n", strings.Join(skipped, ", "))
		}

		report += "\n"
	}

	fmt.Fprintln(opts.Diagnostics, "Collecting debug info from Deckhouse...")

	return writeArchive(ctx, opts, deckhouseCollector(config, kubeCl, pod.Name), commands, report)
}

type moduleList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Status struct {
			Phase   string `json:"phase"`
			Summary struct {
				State string `json:"state"`
			} `json:"summary"`
		} `json:"status"`
	} `json:"items"`
}

func fetchActiveModules(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, pod string, moduleV2 bool) (map[string]bool, error) {
	args := []string{"kubectl", "get", "modules.v1alpha1.deckhouse.io", "-o", "json"}
	if moduleV2 {
		// Module v2 resources also contain settings. The lookup only needs names and readiness.
		args = []string{"bash", "-c", filteredJSON(getModulesV2, readyModuleFields)}
	}

	data, stderr, err := utilk8s.ExecCommandInPod(ctx, config, kubeCl, args, pod, "d8-system", "deckhouse")

	diagnostic := truncateForReport(strings.TrimSpace(stderr))
	if err != nil {
		return nil, fmt.Errorf("stream kubectl get module: %w (stderr: %s)", err, diagnostic)
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("kubectl get module returned no output (stderr: %s)", diagnostic)
	}

	return readyModules(data, moduleV2)
}

// An enabled module may still be applying or degraded. Only Ready modules have their logs collected.
func readyModules(data []byte, moduleV2 bool) (map[string]bool, error) {
	var list moduleList
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("parse module list: %w", err)
	}

	if list.Items == nil {
		return nil, errors.New("module list is missing its items array")
	}

	active := make(map[string]bool, len(list.Items))
	for _, item := range list.Items {
		state := item.Status.Phase
		if moduleV2 {
			state = item.Status.Summary.State
		}

		if state == "Ready" {
			active[item.Metadata.Name] = true
		}
	}

	return active, nil
}
