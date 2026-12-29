package main

import (
	"context"
	"os"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/deckhouse/deckhouse-cli/internal/licensing"
)

// Cobra runs only the closest persistent hook. Wrap existing hooks without
// changing inheritance or enabling traversal for embedded CLIs.
func installLicenseBanner(root, kubectl *cobra.Command, kubeConfig func() (*rest.Config, error)) {
	var walk func(*cobra.Command, func() (*rest.Config, error))

	walk = func(c *cobra.Command, config func() (*rest.Config, error)) {
		if c == kubectl {
			config = kubeConfig
		}

		preE, pre := c.PersistentPreRunE, c.PersistentPreRun
		if c == root || preE != nil || pre != nil {
			c.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
				showLicenseBanner(cmd, config)

				if preE != nil {
					return preE(cmd, args)
				}

				if pre != nil {
					pre(cmd, args)
				}

				return nil
			}
		}

		for _, child := range c.Commands() {
			walk(child, config)
		}
	}
	walk(root, nil)
}

func showLicenseBanner(cmd *cobra.Command, config func() (*rest.Config, error)) {
	// Avoid recursive credential lookup when d8 itself is a kubeconfig exec plugin.
	if os.Getenv("KUBERNETES_EXEC_INFO") != "" || cmd.Name() == cobra.ShellCompRequestCmd || cmd.Name() == cobra.ShellCompNoDescRequestCmd {
		return
	}

	if config == nil {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		if cmd.Flags().Changed("kubeconfig") {
			rules.ExplicitPath, _ = cmd.Flags().GetString("kubeconfig")
		}

		name, _ := cmd.Flags().GetString("context")
		config = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: name}).ClientConfig
	}

	cfg, err := config()
	if err != nil {
		return
	}

	cfg = rest.CopyConfig(cfg)
	cfg.WarningHandler = rest.NoWarnings{}
	cfg.WarningHandlerWithContext = nil

	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(cmd.Context(), time.Second)
	defer cancel()

	obj, err := licensing.GetEffective(ctx, client)
	if err != nil {
		return
	}

	cmd.SetContext(licensing.WithEffective(cmd.Context(), obj))

	state, _, _ := unstructured.NestedString(obj.Object, "status", "compliance", "state")
	if state == "Violation" {
		cmd.PrintErrln("WARNING: DKP license violation. Run 'd8 system licenses' for details.")
	}
}
