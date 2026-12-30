package debugtar

import (
	"context"
	"fmt"
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const virtualizationNamespace = "d8-virtualization"

// virtualizationCommands - additional resource-intensive commands collected only in the virtualization archive
var virtualizationCommands = []command{
	{
		File: "d8-virtualization-pods-wide.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", virtualizationNamespace, "get", "pod", "-o", "wide", "--ignore-not-found=true"},
	},
}

type virtualizationPod struct {
	Name           string
	DaemonSetOwned bool
}

// VirtualizationTarball collects a separate, virtualization-focused debug
// archive: the list of pods in the d8-virtualization namespace
// plus per-pod logs, optionally skipping pods owned by a DaemonSet
// (virt-handler, virtualization-dra, vm-route-forge, ...) since their log
// volume scales with the number of nodes.
//
// The pod list is the entire payload of this archive, so a failure to obtain it
// aborts the collection.
func VirtualizationTarball(ctx context.Context, config *rest.Config, kubeCl kubernetes.Interface, skipDsLogs bool, opts Options) error {
	pod, err := deckhousePod(ctx, kubeCl, opts.CommandTimeout)
	if err != nil {
		return err
	}

	pods, err := fetchVirtualizationPods(ctx, kubeCl, opts.CommandTimeout)
	if err != nil {
		return fmt.Errorf("failed to list pods in namespace %s: %w", virtualizationNamespace, err)
	}

	if len(pods) == 0 {
		return fmt.Errorf("no pods found in namespace %s, is the virtualization module enabled?", virtualizationNamespace)
	}

	fmt.Fprintln(opts.Diagnostics, "Collecting virtualization debug info from Deckhouse...")

	return writeArchive(ctx, opts, deckhouseCollector(config, kubeCl, pod.Name), buildVirtualizationCommands(pods, skipDsLogs), "")
}

// fetchVirtualizationPods lists the pods currently running in the
// virtualization namespace and reports which ones are owned by a DaemonSet,
// so the DaemonSet-managed pods can be identified without hardcoding their names.
func fetchVirtualizationPods(parent context.Context, kubeCl kubernetes.Interface, timeout time.Duration) ([]virtualizationPod, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	list, err := kubeCl.CoreV1().Pods(virtualizationNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list virtualization pods: %w", err)
	}

	pods := make([]virtualizationPod, 0, len(list.Items))

	for i := range list.Items {
		owner := metav1.GetControllerOf(&list.Items[i])

		pods = append(pods, virtualizationPod{
			Name:           list.Items[i].Name,
			DaemonSetOwned: owner != nil && owner.Kind == "DaemonSet",
		})
	}

	sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })

	return pods, nil
}

// buildVirtualizationCommands transforms the discovered list of pods into a final list.
// first the static commands, then one log collection command for each pod (skipping pods belonging to DaemonSet if skipDsLogs is set).
func buildVirtualizationCommands(pods []virtualizationPod, skipDsLogs bool) []command {
	commands := make([]command, 0, len(virtualizationCommands)+len(pods))
	commands = append(commands, virtualizationCommands...)

	for _, pod := range pods {
		if skipDsLogs && pod.DaemonSetOwned {
			continue
		}

		commands = append(commands, command{
			File: fmt.Sprintf("d8-virtualization-%s-logs.txt", pod.Name),
			Cmd:  "kubectl",
			Args: []string{"-n", virtualizationNamespace, "logs", pod.Name, "--tail=-1", "--ignore-errors=true"},
		})
	}

	return commands
}
