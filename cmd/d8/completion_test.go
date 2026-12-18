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

package main

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// runCompletion runs `d8 completion <shell>` with stdout going to out and returns its stderr.
func runCompletion(t *testing.T, shell string, out io.Writer) string {
	t.Helper()

	root := &cobra.Command{Use: "d8", Run: func(cmd *cobra.Command, _ []string) { _ = cmd.Help() }}
	root.AddCommand(&cobra.Command{Use: "status", Run: func(*cobra.Command, []string) {}})
	// Cobra's completion commands take the output writer when they are created.
	var stderr bytes.Buffer
	root.SetOut(out)
	root.SetErr(&stderr)
	addBashCompletionWarning(root)
	root.SetArgs([]string{"completion", shell})
	if err := root.Execute(); err != nil {
		t.Fatalf("d8 completion %s: %v", shell, err)
	}

	return stderr.String()
}

func generateCompletion(t *testing.T, shell string) string {
	t.Helper()

	var stdout bytes.Buffer
	if stderr := runCompletion(t, shell, &stdout); stderr != "" {
		t.Errorf("unexpected stderr when not saving to a file: %q", stderr)
	}

	return stdout.String()
}

// sourceInBash loads the script in a clean bash, after prelude, and returns what it printed to stderr.
func sourceInBash(t *testing.T, script, prelude string) string {
	t.Helper()

	bashPath, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("requires bash")
	}
	file := filepath.Join(t.TempDir(), "d8.bash")
	if err := os.WriteFile(file, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	cmd := exec.Command(bashPath, "--norc", "--noprofile", "-c", prelude+"\nsource "+file)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("source script: %v\n%s", err, stderr.String())
	}

	return stderr.String()
}

func TestBashCompletion_WarnsWithoutBashCompletionPackage(t *testing.T) {
	script := generateCompletion(t, "bash")

	stderr := sourceInBash(t, script, "")

	if !strings.Contains(stderr, "needs the bash-completion package") {
		t.Errorf("no warning on stderr, got %q", stderr)
	}
}

func TestBashCompletion_NoWarningWithBashCompletionPackage(t *testing.T) {
	script := generateCompletion(t, "bash")

	stderr := sourceInBash(t, script, "_get_comp_words_by_ref() { :; }")

	if stderr != "" {
		t.Errorf("unexpected stderr %q", stderr)
	}
}

func TestZshCompletion_NoBashCheck(t *testing.T) {
	script := generateCompletion(t, "zsh")

	if strings.Contains(script, "_get_comp_words_by_ref") {
		t.Errorf("zsh script holds the bash check:\n%s", script)
	}
}

func TestBashCompletion_WarnsWhenSavedToFile(t *testing.T) {
	file, err := os.Create(filepath.Join(t.TempDir(), "d8.bash"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	stderr := runCompletion(t, "bash", file)

	if !strings.Contains(stderr, "saved script needs the bash-completion package") {
		t.Errorf("no warning on stderr, got %q", stderr)
	}
	script, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(script), "Warning") || !strings.Contains(string(script), "__start_d8") {
		t.Errorf("file must hold only the script, got:\n%s", script)
	}
}
