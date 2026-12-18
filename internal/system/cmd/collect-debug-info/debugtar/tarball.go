package debugtar

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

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

	modulesCtx, cancel := context.WithTimeout(ctx, opts.CommandTimeout)
	activeModules, modulesErr := fetchActiveModules(modulesCtx, config, kubeCl, pod)

	cancel()

	if err := ctx.Err(); err != nil {
		return err
	}

	commands, skipped := filterAndExpandCommands(debugCommands, activeModules, modulesErr == nil, newExcludeSet(excludeFiles))

	var report string
	if modulesErr != nil {
		report = fmt.Sprintf("Could not fetch the list of active modules: %v\nCollection continues without module filtering.\n", modulesErr)
		if len(skipped) > 0 {
			report += fmt.Sprintf("Skipped module-dependent entries: %s\n", strings.Join(skipped, ", "))
		}

		report += "\n"
	}

	fmt.Fprintln(opts.Diagnostics, "Collecting debug info from Deckhouse...")

	return writeArchive(ctx, opts, deckhouseCollector(config, kubeCl, pod), commands, report)
}

type moduleList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Status struct {
			Phase string `json:"phase"`
		} `json:"status"`
	} `json:"items"`
}

// fetchActiveModules returns a map with the names of modules that are in the Ready phase.
func fetchActiveModules(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, pod string) (map[string]bool, error) {
	data, stderr, err := utilk8s.ExecCommandInPod(ctx, config, kubeCl, []string{"kubectl", "get", "module", "-o", "json"}, pod, "d8-system", "deckhouse")

	diagnostic := truncateForReport(strings.TrimSpace(stderr))
	if err != nil {
		return nil, fmt.Errorf("stream kubectl get module: %w (stderr: %s)", err, diagnostic)
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("kubectl get module returned no output (stderr: %s)", diagnostic)
	}

	var list moduleList
	if err = json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("parse module list: %w", err)
	}

	active := make(map[string]bool, len(list.Items))
	for _, item := range list.Items {
		if item.Status.Phase == "Ready" {
			active[item.Metadata.Name] = true
		}
	}

	return active, nil
}
