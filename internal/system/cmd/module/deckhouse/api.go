package deckhouse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
	constants "github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/const"
	"github.com/deckhouse/deckhouse-cli/internal/system/monitor"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

// Legacy endpoints can return HTTP errors on a v2 controller. A fallback
// succeeds only when curl receives a successful response.
func moduleCommand(pod *corev1.Pod, pathFromOption string) []string {
	return utilk8s.DeckhouseDebugAPICommand(pod, "module/"+pathFromOption, "--fail", "--silent", "--show-error")
}

// QueryAPI preserves the legacy output formats across controller generations.
func QueryAPI(ctx context.Context, out io.Writer, config *rest.Config, kubeCl kubernetes.Interface, name, operation, format string) error {
	client := moduleapi.Discover(nil, kubeCl.Discovery())
	if client.V2 && strings.Contains(name, ".") {
		hint := "dump --name " + name
		if operation == "snapshots" {
			hint = "snapshots " + name
		}

		return fmt.Errorf("%q is an application. Use 'd8 system api packages %s'", name, hint)
	}

	data, err := moduleapi.WithFallback(client, func(c *moduleapi.Client) ([]byte, error) {
		if c.V2 && operation == "list" {
			return listModules(ctx, config, format)
		}

		pod, err := apiclient.LeaderPod(ctx, kubeCl)
		if err != nil {
			return nil, fmt.Errorf("find Deckhouse leader: %w", err)
		}

		if !c.V2 {
			path := operation + "." + format
			if name != "" {
				path = name + "/" + path
			}

			stdout, _, err := utilk8s.ExecCommandInPod(ctx, config, kubeCl, moduleCommand(pod, path), pod.Name, pod.Namespace, "deckhouse")
			if err != nil {
				return nil, fmt.Errorf("read module data via pods/exec: %w", err)
			}

			return stdout, nil
		}

		api, err := apiclient.NewPackagesForPod(config, kubeCl, pod)
		if err != nil {
			return nil, fmt.Errorf("create Deckhouse packages client: %w", err)
		}

		return packageData(ctx, api, name, operation, format)
	})
	if err != nil {
		return fmt.Errorf("query module %s: %w", operation, err)
	}

	if err := monitor.WriteDump(out, data); err != nil {
		return fmt.Errorf("write module %s: %w", operation, err)
	}

	return nil
}

func listModules(ctx context.Context, config *rest.Config, format string) ([]byte, error) {
	d, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("create Module client: %w", err)
	}

	result, err := enabledModules(ctx, d.Resource(moduleapi.Module))
	if err != nil {
		return nil, err
	}

	if format == apiclient.OutputJSON {
		body, err := json.Marshal(result)
		if err != nil {
			return nil, fmt.Errorf("encode module list as JSON: %w", err)
		}

		return body, nil
	}

	var buf bytes.Buffer

	encoder := yaml.NewEncoder(&buf)
	encoder.SetIndent(2)

	if err := encoder.Encode(result); err != nil {
		return nil, fmt.Errorf("encode module list as YAML: %w", err)
	}

	return buf.Bytes(), nil
}

func enabledModules(ctx context.Context, modules dynamic.ResourceInterface) (map[string][]string, error) {
	ctx, cancel := context.WithTimeout(ctx, constants.DefaultAPITimeout)
	defer cancel()

	list, err := modules.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Modules: %w", err)
	}

	names := make([]string, 0, len(list.Items))
	for i := range list.Items {
		m := &list.Items[i]
		if m.GetName() == "global" {
			continue
		}

		// The controller resolves the bundle, dependencies and enabled script.
		enabled, _, err := unstructured.NestedBool(m.Object, "status", "enabled")
		if err != nil {
			return nil, fmt.Errorf("read status.enabled of module %q: %w", m.GetName(), err)
		}

		if enabled {
			names = append(names, m.GetName())
		}
	}

	slices.Sort(names)

	return map[string][]string{"enabledModules": names}, nil
}

func packageData(ctx context.Context, client *apiclient.Client, name, operation, format string) ([]byte, error) {
	var (
		data []byte
		err  error
	)

	switch operation {
	case "snapshots":
		data, err = client.SnapshotsRaw(ctx, name, format)
		if errors.Is(err, apiclient.ErrNotFound) {
			return nil, fmt.Errorf("module %q was not found or has no active revision", name)
		}
	case "values":
		data, err = client.ModuleValues(ctx, name, format)
		if errors.Is(err, apiclient.ErrUnknownPackage) {
			return nil, fmt.Errorf("module %q not found", name)
		}
	default:
		return nil, fmt.Errorf("unknown module operation %q", operation)
	}

	if err != nil {
		return nil, fmt.Errorf("read package %q: %w", name, err)
	}

	return data, nil
}
