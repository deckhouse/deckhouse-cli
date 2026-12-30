package debugtar

import (
	"bytes"
	"encoding/json"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"

	kubeexec "k8s.io/utils/exec"
)

func TestLicensingCollector(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("requires bash")
	}
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("requires jq")
	}
	index := slices.IndexFunc(debugCommands, func(c command) bool { return c.File == licensingArchiveFile })
	if index < 0 {
		t.Fatal("licensing collector is missing")
	}
	entry := debugCommands[index]
	if entry.Cmd != "bash" || len(entry.Args) != 2 || entry.Args[0] != "-c" {
		t.Fatalf("unexpected collector command: %+v", entry)
	}

	const kubectl = `kubectl() {
  case "$*" in
    'get effectivelicenses.deckhouse.io -o json --ignore-not-found')
      case "$LICENSE_STATE" in
        unavailable) printf '%s\n' "error: the server doesn't have a resource type \"effectivelicenses\"" >&2; return 1 ;;
        denied) echo 'license denied' >&2; return 1 ;;
      esac
      echo '{"items":[]}' ;;
    '-n d8-system get secret cluster-key -o json --ignore-not-found')
      if [[ "$SECRET_STATE" == absent ]]; then return 0; fi
      if [[ "$SECRET_STATE" == silent-failure ]]; then return 1; fi
      echo '{"metadata":{"name":"'"$5"'","annotations":{"kubectl.kubernetes.io/last-applied-configuration":"old payload","keep":"visible"}},"data":{"key":"payload"}}'
      if [[ "$SECRET_STATE" == denied ]]; then echo 'secret denied' >&2; return 1; fi ;;
    *) echo "unexpected kubectl invocation: $*" >&2; return 2 ;;
  esac
}
`
	const clusterKey = `{"name":"cluster-key","annotations":{"keep":"visible"}}`
	const noLicenseAPI = "error: the server doesn't have a resource type \"effectivelicenses\"\n"
	for _, tc := range []struct {
		name, licenseState, secretState, want, diagnostic string
		exitCode                                          int
		wantInfo                                          bool
	}{
		{name: "licensing", want: `[` + clusterKey + `,{"items":[]}]`},
		{name: "missing secret", secretState: "absent", want: `[null,{"items":[]}]`},
		{name: "license API unavailable", licenseState: "unavailable", secretState: "absent", want: `[null,null]`, diagnostic: noLicenseAPI, exitCode: 1, wantInfo: true},
		{name: "license denied", licenseState: "denied", want: `[` + clusterKey + `,null]`, diagnostic: "license denied\n", exitCode: 1},
		{name: "secret denied", secretState: "denied", want: `[null,{"items":[]}]`, diagnostic: "secret denied\n", exitCode: 2},
		{name: "license API unavailable and secret failed", licenseState: "unavailable", secretState: "silent-failure", want: `[null,null]`, diagnostic: noLicenseAPI, exitCode: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), bash, "-c", kubectl+entry.Args[1])
			cmd.Env = append(cmd.Environ(), "LICENSE_STATE="+tc.licenseState, "SECRET_STATE="+tc.secretState)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if (err != nil) != (tc.exitCode != 0) || stderr.String() != tc.diagnostic {
				t.Fatalf("collector error = %v, stderr = %q", err, stderr.String())
			}
			if err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != tc.exitCode {
					t.Fatalf("collector error = %v, want exit status %d", err, tc.exitCode)
				}
				report := string(formatCollectionErrors([]commandFailure{{
					file:   entry.File,
					err:    kubeexec.CodeExitError{Err: err, Code: exitErr.ExitCode()},
					stderr: strings.TrimSpace(stderr.String()),
					kept:   int64(len(out)),
				}}))
				if strings.HasPrefix(report, "[INFO] "+entry.File+": licensing API is unavailable") != tc.wantInfo {
					t.Fatalf("unexpected diagnostics: %s", report)
				}
			}
			parts := strings.Split(string(out), "\n---\n")
			if len(parts) != 2 {
				t.Fatalf("expected two sections, got %q", out)
			}
			combined := []byte("[" + strings.Join(parts, ",") + "]")
			var compact bytes.Buffer
			if err := json.Compact(&compact, combined); err != nil || compact.String() != tc.want {
				t.Fatalf("collector output = %q, want %s, parse error = %v", out, tc.want, err)
			}
		})
	}
}

// TestDebugCommandsModuleExpansionInvariant guards the contract documented on
// command.RequiredModule: a command whose File or Args contains the
// {module-name} placeholder must also set RequiredModule, since that is what
// filterAndExpandCommands uses to resolve the placeholder into a real module
// name. Without RequiredModule, needsModuleExpansion is never even checked,
// so the placeholder would leak into the collected archive as a literal
// string instead of a resolved module name.
func TestDebugCommandsModuleExpansionInvariant(t *testing.T) {
	for _, cmd := range slices.Concat(debugCommands, controllerV2Commands, resourceV2Commands) {
		if cmd.RequiredModule != "" {
			continue
		}

		if !needsModuleExpansion(cmd) {
			continue
		}

		t.Errorf("command %q uses the {module-name} placeholder but has no RequiredModule set, so it will never be resolved", cmd.File)
	}
}

// TestBashPipelinesSetPipefail guards the exit status the collection sees. In a
// pipeline bash reports only the status of the last stage, so
// `kubectl get ... | jq ...` exits 0 when kubectl fails and jq happily consumes
// the empty input: ExecCommandInPod returns no error, the ERROR branch in
// runCommands never fires, the failure is absent from archive-diagnostics.txt,
// and the archive gets an empty file indistinguishable from "the resource
// exists but holds nothing". `set -o pipefail` is what makes that failure
// observable.
//
// The check deliberately over-approximates: a "|" inside a quoted regexp or
// jsonpath counts as a pipeline too. Deciding otherwise would mean parsing
// shell here, and an extra `set -o pipefail` costs nothing.
func TestBashPipelinesSetPipefail(t *testing.T) {
	for _, cmd := range slices.Concat(debugCommands, controllerV2Commands, resourceV2Commands, virtualizationCommands) {
		if cmd.Cmd != "bash" {
			continue
		}

		for _, arg := range cmd.Args {
			if !hasShellPipeline(arg) || strings.Contains(arg, "set -o pipefail") {
				continue
			}

			t.Errorf("command %q runs a pipeline without `set -o pipefail`, a failure of its left-hand side would be collected as an empty file: %s", cmd.File, arg)
		}
	}
}

// hasShellPipeline reports whether script contains a "|" that is not part of
// the "||" operator.
func hasShellPipeline(script string) bool {
	for i := 0; i < len(script); i++ {
		if script[i] != '|' {
			continue
		}

		if i+1 < len(script) && script[i+1] == '|' {
			i++
			continue
		}

		if i > 0 && script[i-1] == '|' {
			continue
		}

		return true
	}

	return false
}
