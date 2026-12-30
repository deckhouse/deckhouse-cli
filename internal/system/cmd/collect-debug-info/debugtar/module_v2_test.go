package debugtar

import (
	"bytes"
	"context"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadyModules(t *testing.T) {
	const input = `{"items":[
		{"metadata":{"name":"cert-manager"},"status":{"phase":"Disabled","summary":{"state":"Ready"}}},
		{"metadata":{"name":"cloud-provider-dvp"},"status":{"summary":{"state":"Ready"}}},
		{"metadata":{"name":"istio"},"status":{"phase":"Ready","enabled":true,"summary":{"state":"Degraded"}}},
		{"metadata":{"name":"cni-cilium"},"status":{"phase":"Ready"}},
		{"metadata":{"name":"new-module"}}
	]}`
	ready, err := readyModules([]byte(input), true)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"cert-manager": true, "cloud-provider-dvp": true}, ready)
	entries, skipped := filterAndExpandCommands(debugCommandsV2, ready, true, nil)
	require.Empty(t, skipped)
	var files []string
	for _, c := range entries {
		files = append(files, c.File)
	}
	require.Contains(t, files, "d8-cert-manager-logs.txt")
	require.Contains(t, files, "d8-cloud-provider-dvp-ccm-logs.txt")
	require.NotContains(t, files, "network-cni-cilium-health-status.txt")
	require.NotContains(t, files, "d8-istio-resources.json")

	ready, err = readyModules([]byte(input), false)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"istio": true, "cni-cilium": true}, ready)

	for _, bad := range []string{"", "null", "{}", `{"items":null}`, `{"items":[`} {
		_, err = readyModules([]byte(bad), true)
		require.Error(t, err)
	}
	ready, err = readyModules([]byte(`{"items":[]}`), true)
	require.NoError(t, err)
	require.Empty(t, ready)
}

func TestModuleV2ReadyLookupOmitsSettings(t *testing.T) {
	const source = `kubectl() {
  [[ "$*" == "get modules.v1beta1.deckhouse.io -o json" ]] || return 1
  echo '{"items":[{"metadata":{"name":"cert-manager","annotations":{"other":"SENTINEL"}},"spec":{"settings":{"password":"SENTINEL"}},"status":{"summary":{"state":"Ready"},"lastAppliedConfiguration":{"password":"SENTINEL"}}}]}'
}
`
	cmd := exec.CommandContext(t.Context(), requireCollectorShell(t), "-c", source+filteredJSON(getModulesV2, readyModuleFields))
	out, err := cmd.CombinedOutput()
	require.NoError(t, err)
	require.JSONEq(t, `{"items":[{"metadata":{"name":"cert-manager"},"status":{"summary":{"state":"Ready"}}}]}`, string(out))
}

func TestModuleV2Exclusions(t *testing.T) {
	for _, name := range []string{"deckhouse-converge.json", "deckhouse-queues.json", "deckhouse-scheduler.json", "deckhouse-module-overrides.json", "deckhouse-package-repositories.json", "deckhouse-module-packages.json", "deckhouse-module-package-versions.json"} {
		require.Contains(t, GetExcludableFiles(), name)
		require.False(t, slices.ContainsFunc(debugCommands, func(c command) bool { return c.File == name }))
		entries, _ := filterAndExpandCommands(debugCommandsV2, nil, true, newExcludeSet([]string{name}))
		require.False(t, slices.ContainsFunc(entries, func(c command) bool { return c.File == name }))
	}

	entries, _ := filterAndExpandCommands(debugCommandsV2, nil, true, newExcludeSet([]string{"deckhouse-queue.txt"}))
	for _, entry := range entries {
		require.False(t, strings.HasPrefix(entry.File, "deckhouse-queue"))
	}
	entries, _ = filterAndExpandCommands(debugCommandsV2, nil, true, newExcludeSet([]string{"deckhouse-queues"}))
	require.True(t, slices.ContainsFunc(entries, func(c command) bool { return c.File == "deckhouse-queue.txt" }))
}

// Run the actual in-pod filter against a fake source and inspect the resulting tar entry.
func v2ArchiveEntry(t *testing.T, file, input string) map[string][]byte {
	t.Helper()
	bash := requireCollectorShell(t)
	idx := slices.IndexFunc(debugCommandsV2, func(c command) bool { return c.File == file })
	require.NotEqual(t, -1, idx)
	entry := debugCommandsV2[idx]
	const sources = `kubectl() { printf '%s' "$INPUT"; }
curl() {
  case "$FILE" in
    deckhouse-converge.json) route=converge ;;
    deckhouse-queues.json) route=queues/dump ;;
    deckhouse-scheduler.json) route=scheduler/dump ;;
    cluster-global-values.json) route=packages/global/dump ;;
    *) return 98 ;;
  esac
  [[ "$*" == *"--unix-socket /tmp/deckhouse-debug.socket http://localhost/api/v1/$route" ]] || return 99
  printf '%s' "$INPUT"
}
`
	return readCollectorArchive(t, entry, func(ctx context.Context, args []string, out, stderr io.Writer) error {
		cmd := exec.CommandContext(ctx, bash, "-c", sources+args[2])
		cmd.Env = append(cmd.Environ(), "INPUT="+input, "FILE="+file)
		cmd.Stdout, cmd.Stderr = out, stderr
		return cmd.Run()
	})
}

func TestModuleV2Archive(t *testing.T) {
	const modules = `{"items":[
		{"metadata":{"name":"registry","annotations":{"kubectl.kubernetes.io/last-applied-configuration":"SENTINEL","owner":"ops"}},
		 "spec":{"maintenance":"NoResourceReconciliation","settings":{"primary":{"upstream":{"auth":{"username":"license-token","password":"SENTINEL"}}}}},
		 "status":{"lastAppliedConfiguration":{"users":[{"token":"SENTINEL"}],"license":"SENTINEL"},"summary":{"state":"Ready"}}},
		{"metadata":{"name":"empty"}}
	]}`
	const sanitized = `[
		{"metadata":{"name":"registry"},
		 "spec":{"maintenance":"NoResourceReconciliation","settings":{"primary":{"upstream":{"auth":{"username":"license-token","password":"REDACTED"}}}}}},
		{"metadata":{"name":"empty"}}
	]`
	const inventory = `[
		{"name":"registry","enabled":null,"summary":{"state":"Ready"},"currentVersion":null,"update":null},
		{"name":"empty","enabled":null,"summary":null,"currentVersion":null,"update":null}
	]`
	const queues = `{"lanes":{"module-a":{"main":{"waiting":{"count":15,"items":[{"hook":"test"}]}}}}}`
	const convergence = `{"converged":false,"packages":{"dns":{"waitsFor":["a","b"]}}}`
	const scheduler = `{"paused":true,"nodes":{}}`
	for _, tc := range []struct{ file, input, want string }{
		{"deckhouse-converge.json", convergence, convergence},
		{"deckhouse-queues.json", queues, queues},
		{"deckhouse-scheduler.json", scheduler, scheduler},
		{"deckhouse-enabled-modules.json", modules, inventory},
		{"deckhouse-module-configs.json", modules, `{"items":` + sanitized + `}`},
		{"cluster-global-values.json",
			`{"observed":{"payload":"SENTINEL"},"info":{"hooks":["SENTINEL"],"values":{"internal":{"modules":{"kubeRBACProxyCA":{"key":"SENTINEL"}}},"modulesImages":{"registry":{"dockercfg":"SENTINEL"}},"ordinary":true}}}`,
			`{"internal":{"modules":{"kubeRBACProxyCA":"REDACTED"}},"modulesImages":{"registry":{"dockercfg":"REDACTED"}},"ordinary":true}`},
		{"deckhouse-module-packages.json",
			`{"items":[{"metadata":{"name":"example","annotations":{"auth":"SENTINEL"}},"status":{"version":"1.0"}}]}`,
			`[{"name":"example","status":{"version":"1.0"}}]`},
		{"deckhouse-module-package-versions.json",
			`{"items":[{"metadata":{"name":"example-v1"},"spec":{"version":"1.0","token":"SENTINEL"},"status":{"used":true,"other":"SENTINEL"}}]}`,
			`[{"name":"example-v1","spec":{"version":"1.0","token":"REDACTED"},"used":true,"conditions":null}]`},
		{"deckhouse-package-repositories.json",
			`{"items":[{"metadata":{"name":"r","annotations":{"other":"SENTINEL"}},"spec":{"registry":{"repo":"host/path","dockerCfg":"SENTINEL","password":"SENTINEL","login":"SENTINEL"}},"status":{"phase":"Ready","lastScanTime":"now","lastChangeTime":"then","packagesCount":3,"conditions":[{"type":"Scanned","status":"True","reason":"OK","lastTransitionTime":"now","message":"SENTINEL"}]}}]}`,
			`[{"name":"r","repo":"host/path","phase":"Ready","lastScanTime":"now","lastChangeTime":"then","packagesCount":3,"conditions":[{"type":"Scanned","status":"True","reason":"OK","lastTransitionTime":"now"}]}]`},
		{"deckhouse-module-overrides.json",
			`{"items":[
		 {"metadata":{"name":"external","annotations":{"packages.deckhouse.io/dev-mode":"true","packages.deckhouse.io/dev-tag":"old"}},"spec":{"packageRepositoryName":"team","packageVersion":"pr-123","settings":{"password":"SENTINEL"}},"status":{"currentVersion":{"version":"v1.2.3"}}},
		 {"metadata":{"name":"global","annotations":{"packages.deckhouse.io/dev-mode":"true"}},"spec":{"packageVersion":"pr-22"}},
		 {"metadata":{"name":"off","annotations":{"packages.deckhouse.io/dev-mode":"false","packages.deckhouse.io/dev-tag":"stale"}}},
		 {"metadata":{"name":"embedded","annotations":{"packages.deckhouse.io/dev-mode":"true"}},"spec":{"packageRepositoryName":"embedded","packageVersion":"embedded"}},
		 {"metadata":{"name":"legacy","annotations":{"packages.deckhouse.io/dev-tag":"test"}},"spec":{"packageRepositoryName":"original"}}
		 ]}`,
			`[{"name":"external","packageRepositoryName":"team","tag":"pr-123","currentVersion":"v1.2.3"},{"name":"legacy","packageRepositoryName":"original","tag":"test","currentVersion":null}]`},
	} {
		t.Run(tc.file, func(t *testing.T) {
			entries := v2ArchiveEntry(t, tc.file, tc.input)
			require.Empty(t, string(entries[archiveDiagnosticsFile]))
			require.JSONEq(t, tc.want, string(entries[tc.file]))
			for _, body := range entries {
				require.NotContains(t, string(body), "SENTINEL")
			}
		})
	}
	const file = "deckhouse-maintenance-modules.txt"
	entries := v2ArchiveEntry(t, file, modules)
	require.Equal(t, "registry\n", string(entries[file]))
	require.Empty(t, string(entries[archiveDiagnosticsFile]))
}

func TestModuleV2MalformedDataNeverReachesArchive(t *testing.T) {
	for _, tc := range []struct{ file, input string }{
		{"cluster-global-values.json", `{"info":"SENTINEL"}`},
		{"cluster-global-values.json", `{"info":{"values":null}}`},
		{"cluster-global-values.json", `{"info":{"values":["SENTINEL"]}}`},
		{"cluster-global-values.json", `{"info":{"values":{"ok":true}}} {"SENTINEL":1}`},
		{"cluster-global-values.json", `{"info":{"values":{"password":"SENTINEL"}}`},
		{"deckhouse-enabled-modules.json", `{"items":"SENTINEL"}`},
		{"deckhouse-module-configs.json", `{"items":[{"spec":"SENTINEL"}]}`},
		{"deckhouse-module-packages.json", `{"items":"SENTINEL"}`},
		{"deckhouse-module-package-versions.json", `{"items":"SENTINEL"}`},
		{"deckhouse-maintenance-modules.txt", `{"items":"SENTINEL"}`},
		{"deckhouse-package-repositories.json", `{"items":"SENTINEL"}`},
		{"deckhouse-queues.json", `{"queues":{}}`},
		{"deckhouse-converge.json", `{"packages":{}}`},
		{"deckhouse-scheduler.json", `null`},
	} {
		entries := v2ArchiveEntry(t, tc.file, tc.input)
		require.Contains(t, string(entries[archiveDiagnosticsFile]), tc.file)
		require.Empty(t, entries[tc.file])
		require.False(t, bytes.Contains(entries[archiveDiagnosticsFile], []byte("SENTINEL")))
	}
}

func TestResourceFallbackFiltersSensitiveData(t *testing.T) {
	bash := requireCollectorShell(t)
	const data = `kubectl() {
  echo '{"items":[{"metadata":{"name":"example","annotations":{"private":"SENTINEL"}},"spec":{"maintenance":"NoResourceReconciliation","registry":{"dockerCfg":"SENTINEL"},"settings":{"token":"SENTINEL"}},"status":{"lastAppliedConfiguration":{"password":"SENTINEL"}}}]}'
}
`
	checked := 0
	for _, entry := range resourceV2Commands {
		if entry.Fallback == nil {
			continue
		}
		checked++
		t.Run(entry.File, func(t *testing.T) {
			require.Equal(t, entry.File, entry.Fallback.File)
			entries := readCollectorArchive(t, entry, func(ctx context.Context, args []string, out, stderr io.Writer) error {
				if args[2] == entry.Args[1] {
					_, _ = io.WriteString(out, "SENTINEL")
					return io.ErrUnexpectedEOF
				}
				cmd := exec.CommandContext(ctx, bash, "-c", data+args[2])
				cmd.Stdout, cmd.Stderr = out, stderr
				return cmd.Run()
			})
			require.Empty(t, entries[archiveDiagnosticsFile])
			require.Contains(t, string(entries[entry.File]), "example")
			require.NotContains(t, string(entries[entry.File]), "SENTINEL")
		})
	}
	require.Equal(t, 6, checked)
}

func TestControllerSnapshotsIndependentOfDiscovery(t *testing.T) {
	for _, controller := range []bool{false, true} {
		for _, resources := range []bool{false, true} {
			entries := archiveCommands(controller, resources)
			expanded, _ := filterAndExpandCommands(entries, nil, true, nil)
			require.NoError(t, validateCommands(expanded))
			has := func(file string) bool {
				return slices.ContainsFunc(entries, func(c command) bool { return c.File == file })
			}
			require.Equal(t, controller, has("deckhouse-converge.json"))
			require.Equal(t, resources, has("deckhouse-module-packages.json"))
			require.Equal(t, !resources, has("deckhouse-module-sources.json"))
		}
	}
}

func TestClassicModuleCredentials(t *testing.T) {
	bash := requireCollectorShell(t)
	const data = `kubectl() {
  echo '{"items":[{"metadata":{"name":"example","annotations":{"kubectl.kubernetes.io/last-applied-configuration":"SENTINEL","owner":"ops"}},"spec":{"registry":{"dockerCfg":"SENTINEL"},"settings":{"token":"SENTINEL"}},"status":{"phase":"Ready","lastAppliedConfiguration":{"password":"SENTINEL"}}}]}'
}
`
	for _, file := range []string{"deckhouse-module-configs.json", "deckhouse-module-sources.json"} {
		t.Run(file, func(t *testing.T) {
			entry := findShellCollector(t, file)
			cmd := exec.CommandContext(t.Context(), bash, "-c", data+entry.Args[1])
			out, err := cmd.CombinedOutput()
			require.NoError(t, err)
			require.Contains(t, string(out), "Ready")
			require.Contains(t, string(out), "ops")
			require.NotContains(t, string(out), "SENTINEL")
		})
	}
}
