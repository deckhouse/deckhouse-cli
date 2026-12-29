// Copyright 2026 Flant JSC
// SPDX-License-Identifier: Apache-2.0

package testkit

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// RunWithoutNoColor runs a top-level test in a fresh process if NO_COLOR
// was set at startup. fatih/color records it on each palette entry during
// package initialization, before t.Setenv or color.NoColor can affect it.
func RunWithoutNoColor(t *testing.T, check func(*testing.T)) {
	t.Helper()

	if os.Getenv("NO_COLOR") == "" {
		check(t)
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")

	cmd.Env = append(os.Environ(), "NO_COLOR=")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}
