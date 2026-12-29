package licenses

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/deckhouse/deckhouse-cli/internal/licensing"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

func NewCommand() *cobra.Command {
	var keys bool

	cmd := &cobra.Command{
		Use:     "licenses",
		Aliases: []string{"license"},
		Short:   "Show effective DKP license and usage",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if keys {
				return printKeys(cmd)
			}

			s, err := effective(cmd)
			if err != nil {
				return err
			}

			return printSummary(cmd.OutOrStdout(), s)
		},
	}
	cmd.Flags().BoolVar(&keys, "keys", false, "List installed keys and their records")

	var output, file string

	request := &cobra.Command{
		Use:   "request",
		Short: "Export the cluster data JWT for registration",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := effective(cmd)
			if err != nil {
				return err
			}

			return exportRequest(cmd.OutOrStdout(), s.RegistrationRequest, output, time.Now())
		},
	}
	request.Flags().StringVarP(&output, "output", "o", "", "Output file or directory for an automatically named file (default stdout)")

	add := &cobra.Command{
		Use:   "add [-f FILE | JWT]",
		Short: "Install a license key for validation by the controller",
		Args: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("file") {
				if file != "" && len(args) == 0 {
					return nil
				}
			} else if len(args) == 1 {
				return nil
			}

			return errors.New("provide exactly one license key as -f FILE or JWT")
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			var token string

			if file != "" {
				data, err := os.ReadFile(file)
				if err != nil {
					return fmt.Errorf("read license key: %w", err)
				}

				token = string(data)
			} else {
				token = args[0]
			}

			return install(cmd, strings.TrimSpace(token))
		},
	}
	add.Flags().StringVarP(&file, "file", "f", "", "Read the license key from a JWT file")

	nodes := &cobra.Command{
		Use:   "nodes",
		Short: "Show license allocation by node",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := effective(cmd)
			if err != nil {
				return err
			}

			return printNodes(cmd.OutOrStdout(), s)
		},
	}

	remove := &cobra.Command{
		Use:   "remove NAME",
		Short: "Remove an installed ClusterLicense by name",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			if len(validation.IsDNS1123Subdomain(name)) != 0 {
				return errors.New("invalid ClusterLicense name")
			}

			client, err := utilk8s.NewDynamicClient(cmd)
			if err != nil {
				return fmt.Errorf("connect to cluster: %w", err)
			}

			if err = client.Resource(licensing.ClusterLicenses).Delete(cmd.Context(), name, metav1.DeleteOptions{}); err != nil {
				return fmt.Errorf("remove ClusterLicense %s: %w", name, licensing.APIError("request failed", err))
			}

			fmt.Fprintln(cmd.OutOrStdout(), "Removed ClusterLicense", name)

			return nil
		},
	}

	cmd.AddCommand(request, add, nodes, remove)

	return cmd
}

func effective(cmd *cobra.Command) (*licensing.EffectiveStatus, error) {
	client, err := utilk8s.NewDynamicClient(cmd)
	if err != nil {
		return nil, fmt.Errorf("connect to cluster: %w", err)
	}

	obj, err := licensing.GetEffective(cmd.Context(), client)
	if apierrors.IsNotFound(err) {
		return nil, errors.New("DKP licensing is unavailable or has not started yet")
	}

	if err != nil {
		return nil, fmt.Errorf("read EffectiveLicense/deckhouse-platform: %w", licensing.APIError("request failed", err))
	}

	var status licensing.EffectiveStatus
	if err = licensing.DecodeStatus(obj, &status); err != nil {
		return nil, fmt.Errorf("read EffectiveLicense/deckhouse-platform: %w", err)
	}

	return &status, nil
}

func install(cmd *cobra.Command, token string) error {
	prefix, err := tokenPrefix(token, keyType)
	if err != nil {
		return err
	}

	name := "key-" + prefix
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": licensing.ClusterLicenses.GroupVersion().String(),
		"kind":       "ClusterLicense",
		"metadata":   map[string]any{"name": name},
		"spec":       map[string]any{"licenseKey": token},
	}}

	client, err := utilk8s.NewDynamicClient(cmd)
	if err != nil {
		return fmt.Errorf("connect to cluster: %w", err)
	}

	_, err = client.Resource(licensing.ClusterLicenses).Create(cmd.Context(), obj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("ClusterLicense %s already exists", name)
	}

	if err != nil {
		return fmt.Errorf("create ClusterLicense %s: %w", name, licensing.APIError("request failed", err))
	}

	fmt.Fprintf(cmd.OutOrStdout(), "Created ClusterLicense %s. Check validation with d8 system licenses --keys.\n", name)

	return nil
}
