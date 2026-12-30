package debugtar

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCollectorListArrays(t *testing.T) {
	bash := requireCollectorShell(t)
	names := []string{
		"deckhouse-enabled-modules.json", "deckhouse-module-sources.json",
		"deckhouse-module-pull-overrides.json", "deckhouse-module-update-policies.json",
		"instance-manager-capi-machines.json", "instance-manager-instances.json",
		"instance-manager-staticinstances.json", "instance-manager-machine-controller-manager.json",
		"instance-manager-mcm-cloud-machines.json", "cluster-alerts.json",
		"security-cluster-authorization-rules.json", "security-authorization-rules.json",
		"d8-istio-resources.json",
	}

	for _, file := range names {
		t.Run(file, func(t *testing.T) {
			entry := findShellCollector(t, file)
			for _, tc := range []struct {
				name, input, want string
				requestStatus     string
			}{
				{name: "empty stdout", want: "[]"},
				{name: "empty list", input: `{"items":[]}`, want: "[]"},
				{name: "one item", input: `{"items":[{"name":"first"}]}`, want: `[{"name":"first"}]`},
				{name: "multiple items", input: `{"items":[{"name":"first"},{"name":"second"}]}`, want: `[{"name":"first"},{"name":"second"}]`},
				{name: "request failed", requestStatus: "17"},
				{name: "invalid JSON", input: "{"},
				{name: "missing items", input: "{}"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cmd := exec.CommandContext(t.Context(), bash, "-c", `kubectl() {
  printf '%s' "$MOCK_RESULT"
  return "${MOCK_STATUS:-0}"
}
`+entry.Args[1])
					cmd.Env = append(cmd.Environ(), "MOCK_RESULT="+tc.input, "MOCK_STATUS="+tc.requestStatus)

					out, err := cmd.Output()
					if tc.want == "" {
						var exitErr *exec.ExitError

						if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
							t.Fatalf("output %q, want nonzero exit status, got %v", out, err)
						}

						return
					}

					if err != nil {
						t.Fatalf("unexpected collector error: %v", err)
					}

					assertCollectorJSON(t, out, tc.want)
				})
			}
		})
	}
}

func TestCollectorPartialResults(t *testing.T) {
	const namespaces = `kubectl() {
  case "$*" in
    'get ns '*) if [[ "$MOCK_DISCOVERY" == failed ]]; then return 7; fi
      printf 'd8-first\nd8-error\nd8-last\n' ;;
    '-n d8-error '*) echo '{"items":[{"name":"discard"}]}'; return 7 ;;
    '-n '*) printf '{"items":[{"name":"%s"}]}\n' "$2" ;;
    *) return 8 ;;
  esac
}
`
	const istio = `kubectl() {
  case "$*" in
    'get crds '*) case "$MOCK_DISCOVERY" in
      failed) return 7 ;;
      empty) echo unrelated.example.com ;;
      *) printf 'first.networking.istio.io\nerror.istio.io\nlast.gateway.networking.k8s.io\n' ;;
    esac ;;
    'get error.istio.io '*) echo '{"items":[{"name":"discard"}]}'; return 7 ;;
    'get first.networking.istio.io '*) echo '{"items":[{"name":"first"}]}' ;;
    'get last.gateway.networking.k8s.io '*) echo '{"items":[]}' ;;
    *) return 8 ;;
  esac
}
`
	const storage = `kubectl() {
  case "$*" in
    'api-resources --api-group=storage.deckhouse.io '*)
      if [[ "$MOCK_DISCOVERY" == empty ]]; then return 0; fi
      printf 'volumes.storage.deckhouse.io\npools.storage.deckhouse.io\n'
      if [[ "$MOCK_DISCOVERY" == failed ]]; then echo 'discovery failed' >&2; return 7; fi ;;
    'get volumes.storage.deckhouse.io,pools.storage.deckhouse.io '*)
      if [[ "$MOCK_DISCOVERY" == forbidden ]]; then echo 'list forbidden' >&2; return 7; fi
      echo '{"items":[
        {"apiVersion":"storage.deckhouse.io/v1alpha1","kind":"Volume","metadata":{"name":"old","namespace":"test","deletionTimestamp":"2026-01-01T00:00:00Z"}},
        {"apiVersion":"storage.deckhouse.io/v1alpha1","kind":"Pool","metadata":{"name":"active"}}
      ]}' ;;
    *) return 8 ;;
  esac
}
`
	const deployment = `kubectl() {
  if [[ "$*" != '-n d8-system get deployment deckhouse -o json' ]]; then return 8; fi
  echo called >> "$MOCK_CALLS"
  case "$MOCK_DISCOVERY" in
    failed) echo 'deployment unavailable' >&2; return 7 ;;
    invalid) echo 'invalid JSON' ;;
    missing) echo '{"metadata":{"annotations":{"core.deckhouse.io/version":"v1"}},"spec":{"template":{"spec":{"containers":[{"name":"sidecar","image":"other"}]}}}}' ;;
    *) echo '{"metadata":{"annotations":{"core.deckhouse.io/version":"v1","core.deckhouse.io/edition":"EE"}},"spec":{"template":{"spec":{"containers":[{"name":"deckhouse","image":"deckhouse:v1"}]}}}}' ;;
  esac
}
`
	bash := requireCollectorShell(t)
	for _, tc := range []struct {
		name, file, stub, discovery string
		want, diagnostic            string
	}{
		{"namespace partial", "d8-all.json", namespaces, "", `[{"name":"d8-first"},{"name":"d8-last"},{"name":"kube-system"}]`, "namespace d8-error"},
		{"namespace discovery failed", "d8-all.json", namespaces, "failed", `[{"name":"kube-system"}]`, "Could not discover Deckhouse namespaces"},
		{"Istio partial", "d8-istio-custom-resources.json", istio, "", `[{"resource":"first.networking.istio.io","items":[{"name":"first"}]},{"resource":"last.gateway.networking.k8s.io","items":[]}]`, "CRD error.istio.io"},
		{"Istio discovery failed", "d8-istio-custom-resources.json", istio, "failed", "[]", "Could not discover Istio and Gateway API CRDs"},
		{"no matching CRDs", "d8-istio-custom-resources.json", istio, "empty", "[]", ""},
		{"storage without resource types", "other-storage-deckhouse-io-terminating.txt", storage, "empty", "", ""},
		{"storage discovery failed", "other-storage-deckhouse-io-terminating.txt", storage, "failed", "", "discovery failed"},
		{"storage terminating objects", "other-storage-deckhouse-io-terminating.txt", storage, "", "[Volume] test/old\n", ""},
		{"storage list failed", "other-storage-deckhouse-io-terminating.txt", storage, "forbidden", "", "list forbidden"},
		{"deployment", "deckhouse-version.json", deployment, "", `{"core.deckhouse.io/edition":"EE","core.deckhouse.io/version":"v1","image":"deckhouse:v1"}`, ""},
		{"no deckhouse container", "deckhouse-version.json", deployment, "missing", `{"core.deckhouse.io/edition":null,"core.deckhouse.io/version":"v1"}`, ""},
		{"deployment request failed", "deckhouse-version.json", deployment, "failed", "", "deployment unavailable"},
		{"deployment parse failed", "deckhouse-version.json", deployment, "invalid", "", "parse error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := findShellCollector(t, tc.file)
			calls := filepath.Join(t.TempDir(), "calls")
			collect := func(ctx context.Context, args []string, out, stderr io.Writer) error {
				cmd := exec.CommandContext(ctx, bash, "-c", tc.stub+args[2])
				cmd.Env = append(cmd.Environ(), "MOCK_DISCOVERY="+tc.discovery, "MOCK_CALLS="+calls)
				cmd.Stdout, cmd.Stderr = out, stderr

				return cmd.Run()
			}

			entries := readCollectorArchive(t, entry, collect)
			if tc.want != "" && strings.HasSuffix(tc.file, ".json") {
				assertCollectorJSON(t, entries[tc.file], tc.want)
			} else if data, ok := entries[tc.file]; !ok || string(data) != tc.want {
				t.Fatalf("entry %s: present=%t, got %q, want %q", tc.file, ok, data, tc.want)
			}

			report := string(entries[archiveDiagnosticsFile])
			if tc.diagnostic == "" {
				if report != "" {
					t.Fatalf("unexpected diagnostics: %s", report)
				}
			} else if !strings.Contains(report, tc.file+": exit status ") || !strings.Contains(report, tc.diagnostic) {
				t.Fatalf("expected a failed collector with diagnostic %q, got %s", tc.diagnostic, report)
			}

			if tc.file == "deckhouse-version.json" {
				data, err := os.ReadFile(calls)
				if err != nil || string(data) != "called\n" {
					t.Fatalf("expected one deployment request, got %q (%v)", data, err)
				}
			}
		})
	}
}

func requireCollectorShell(t *testing.T) string {
	t.Helper()

	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("requires bash")
	}

	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("requires jq")
	}

	return bash
}

func findShellCollector(t *testing.T, name string) command {
	t.Helper()

	index := slices.IndexFunc(debugCommands, func(c command) bool { return c.File == name })
	if index < 0 {
		t.Fatalf("missing collector %s", name)
	}

	entry := debugCommands[index]
	if entry.Cmd != "bash" || len(entry.Args) != 2 || entry.Args[0] != "-c" {
		t.Fatalf("expected a bash collector, got %+v", entry)
	}

	return entry
}

func assertCollectorJSON(t *testing.T, data []byte, want string) {
	t.Helper()

	var compact bytes.Buffer
	if err := json.Compact(&compact, data); err != nil || compact.String() != want {
		t.Fatalf("collector output = %q, want %s, parse error = %v", data, want, err)
	}
}

func readCollectorArchive(t *testing.T, entry command, collect collector) map[string][]byte {
	t.Helper()

	var data bytes.Buffer

	opts := Options{Output: &data, Diagnostics: io.Discard, CommandTimeout: 10 * time.Second}
	if err := writeArchive(t.Context(), opts, collect, []command{entry}, ""); err != nil {
		t.Fatal(err)
	}

	gz, err := gzip.NewReader(&data)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()

	reader := tar.NewReader(gz)
	entries := make(map[string][]byte)

	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return entries
		}

		if err != nil {
			t.Fatal(err)
		}

		data, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}

		if _, exists := entries[header.Name]; exists {
			t.Fatalf("duplicate archive entry: %q", header.Name)
		}
		entries[header.Name] = data
	}
}

func TestV2Collectors(t *testing.T) {
	bash := requireCollectorShell(t)
	legacy := debugCommands
	v2 := debugCommandsV2
	for _, cmd := range legacy {
		if strings.Contains(cmd.File, "package-") {
			t.Fatalf("unexpected legacy command %s", cmd.File)
		}
	}
	checked := 0
	for _, entry := range v2 {
		switch entry.File {
		case "deckhouse-module-sources.json", "deckhouse-module-pull-overrides.json", "deckhouse-module-update-policies.json":
			t.Fatalf("unexpected legacy command %s", entry.File)
		case "deckhouse-package-repositories.json", "deckhouse-enabled-modules.json", "deckhouse-maintenance-modules.txt", "deckhouse-module-configs.json":
			checked++
			cmd := exec.CommandContext(t.Context(), bash, "-c", `kubectl() {
   echo '{"items":[{"metadata":{"name":"example","annotations":{"last":"private"}},"spec":{"registry":{"password":"private"},"settings":{"token":"private"},"maintenance":"NoResourceReconciliation"},"status":{"lastAppliedConfiguration":{"password":"private"}}}]}'
   }
   `+entry.Args[1])
			out, err := cmd.Output()
			if err != nil || !bytes.Contains(out, []byte("example")) {
				t.Fatalf("%s: %v %s", entry.File, err, out)
			}
			if bytes.Contains(out, []byte("private")) {
				t.Fatalf("credentials in %s", entry.File)
			}
		}
	}
	if checked != 4 {
		t.Fatalf("checked %d v2 collectors", checked)
	}
}

func TestModuleDiagnosticFallback(t *testing.T) {
	commands := debugCommandsV2
	i := slices.IndexFunc(commands, func(c command) bool { return c.File == "deckhouse-module-configs.json" })
	if i < 0 {
		t.Fatal("missing module config entry")
	}
	entry := commands[i]
	entries := readCollectorArchive(t, entry, func(_ context.Context, args []string, out, _ io.Writer) error {
		if strings.Contains(args[2], getModulesV2) {
			_, _ = io.WriteString(out, "partial")
			return errors.New("v2 unavailable")
		}
		if !strings.Contains(args[2], getModuleConfigs) {
			t.Fatalf("unexpected fallback: %v", args)
		}
		_, _ = io.WriteString(out, "legacy")
		return nil
	})
	if got := string(entries[entry.File]); got != "legacy" {
		t.Fatalf("expected legacy entry, got %q", got)
	}
}
