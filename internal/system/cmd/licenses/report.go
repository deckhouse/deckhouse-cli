package licenses

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"unicode"

	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/licensing"
	"github.com/deckhouse/deckhouse-cli/internal/utilk8s"
)

func field(s string) string {
	if s == "" || strings.IndexFunc(s, unicode.IsControl) >= 0 {
		return "-"
	}

	return s
}

func printSummary(w io.Writer, s *licensing.EffectiveStatus) error {
	t := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)

	expiry := "-"
	if s.Key != nil {
		expiry = s.Key.ValidUntil
		if expiry == "" {
			expiry = "no expiry"
		}
	}

	fmt.Fprintf(t, "State\t%s\nReason\t%s\nValid until\t%s\nUnlicensed nodes\t%d\n\n", field(s.Compliance.State), field(s.Compliance.Reason), field(expiry), s.Allocation.Unlicensed.Nodes)
	fmt.Fprintln(t, "METRIC\tLIMIT\tUSED\tCONSUMPTION")

	usage := s.Consumption
	if usage == nil {
		usage = &licensing.ClusterConsumption{}
	}

	for _, m := range []struct {
		name        string
		allocation  licensing.MetricAllocation
		consumption int64
	}{
		{"servers", s.Allocation.Servers, usage.Servers},
		{"cores", s.Allocation.Cores, usage.Cores},
		{"vCPU", s.Allocation.VCPU, usage.VCPU},
	} {
		limit, ok := s.Limits.Values[m.name]
		if !ok {
			limit = m.allocation.Limit
		}

		fmt.Fprintf(t, "%s\t%d\t%d\t%d\n", m.name, limit, m.allocation.Used, m.consumption)
	}

	return flush(t)
}

func printNodes(w io.Writer, s *licensing.EffectiveStatus) error {
	t := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(t, "NODE\tGROUP\tvCPU\tFREE REASON")

	for _, node := range s.Nodes {
		reason := "-"
		if node.Billing == "Free" {
			reason = field(node.Reservation)
		}

		fmt.Fprintf(t, "%s\t%s\t%d\t%s\n", field(node.Name), field(node.Billing), node.VCPU, reason)
	}

	return flush(t)
}

func acceptance(accepted *bool) string {
	if accepted == nil {
		return "Pending"
	}

	if *accepted {
		return "Accepted"
	}

	return "Rejected"
}

func printKeys(cmd *cobra.Command) error {
	client, err := utilk8s.NewDynamicClient(cmd)
	if err != nil {
		return fmt.Errorf("list license keys: %w", err)
	}

	t := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintln(t, "NAME\tKEY STATE\tRECORD\tTYPE\tRECORD STATE\tREASON")

	err = licensing.VisitKeys(cmd.Context(), client.Resource(licensing.ClusterLicenses), func(name string, key licensing.KeyStatus) {
		state := acceptance(key.Accepted)
		if key.Superseded {
			state = "Superseded"
		}

		if len(key.Records) == 0 {
			reason := "-"

			for _, c := range key.Conditions {
				if c.Type == "Valid" && c.Status == "False" {
					reason = field(c.Reason)
				}
			}

			fmt.Fprintf(t, "%s\t%s\t-\t-\t-\t%s\n", field(name), state, reason)
		}

		for _, r := range key.Records {
			fmt.Fprintf(t, "%s\t%s\t%s\t%s\t%s\t%s\n", field(name), state, field(r.ID), field(r.Type), acceptance(r.Accepted), field(r.Reason))
		}
	})
	if err != nil {
		return fmt.Errorf("list license keys: %w", err)
	}

	return flush(t)
}

func flush(t *tabwriter.Writer) error {
	if err := t.Flush(); err != nil {
		return fmt.Errorf("write license report: %w", err)
	}

	return nil
}
