package collectdebuginfo

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/spf13/cobra"

	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/collect-debug-info/debugtar"
)

// TestSubcommandTypoIsRejected guards the Args: cobra.NoArgs on the parent
// command. Without it cobra accepts an unknown positional argument silently
// (its "unknown command" check only fires for the root command) and the full
// cluster-wide collection runs instead of the requested subcommand.
func TestSubcommandTypoIsRejected(t *testing.T) {
	root := &cobra.Command{Use: "d8", SilenceErrors: true, SilenceUsage: true}
	system := &cobra.Command{Use: "system"}
	root.AddCommand(system)
	system.AddCommand(NewCommand())

	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs([]string{"system", "collect-debug-info", "virtualisation"})

	err := root.Execute()
	if err == nil {
		t.Fatal("a misspelled subcommand was accepted, the full collection would have run")
	}

	if !strings.Contains(err.Error(), "unknown command") {
		t.Errorf("error = %v, want it to mention an unknown command", err)
	}
}

func TestArchiveStreamsToRedirectedStdout(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EPERM) {
		t.Skipf("loopback listener unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	var failLeaderLookup, moduleV2 atomic.Bool
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/deckhouse.io/v1beta1":
			if moduleV2.Load() {
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"deckhouse.io/v1beta1","resources":[{"name":"modules","kind":"Module"}]}`)
			} else {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","reason":"NotFound","code":404}`)
			}
		case "/api/v1/namespaces/d8-system/pods", "/api/v1/namespaces/d8-virtualization/pods":
			if failLeaderLookup.Load() {
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","message":"test leader lookup denied","code":403}`)
				return
			}
			fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"deckhouse-0"},"spec":{"containers":[{"name":"deckhouse","env":[{"name":"DECKHOUSE_ENABLE_MODULE_V2","value":"%t"}]}]}}]}`, moduleV2.Load())
		case "/api/v1/namespaces/d8-system/pods/deckhouse-0/exec":
			// A refused pod exec still produces a completed archive with diagnostics.
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","message":"test exec denied","code":403}`)
		default:
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	})}}
	server.Start()
	defer server.Close()

	config := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(config, []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
    user: test
current-context: test
users:
- name: test
  user: {}
`, server.URL)), 0o600); err != nil {
		t.Fatal(err)
	}

	excluded := slices.DeleteFunc(debugtar.GetExcludableFiles(), func(file string) bool {
		return file == "ccm-logs" || file == "deckhouse-converge.json"
	})
	mainArgs := []string{"--exclude", strings.Join(excluded, ",")}
	for _, group := range []struct {
		name string
		args []string
	}{
		{"classic", mainArgs},
		{"module-v2", mainArgs},
		{"virtualization", []string{"virtualization"}},
	} {
		moduleV2.Store(group.name == "module-v2")
		for _, destination := range []string{"file", "pipe"} {
			t.Run(group.name+"/"+destination, func(t *testing.T) {
				dir := t.TempDir()
				t.Chdir(dir)

				cmd := NewCommand()
				cmd.PersistentFlags().String("kubeconfig", config, "")
				cmd.SetArgs(group.args)

				var stderr bytes.Buffer
				cmd.SetErr(&stderr)

				data := readArchiveOutput(t, cmd, destination == "pipe")
				verifyArchive(t, data, group.name)

				if got := stderr.String(); !strings.Contains(got, "Collecting ") ||
					!strings.Contains(got, "Debug archive collection completed.") {
					t.Fatalf("missing progress or completion in stderr: %q", got)
				}

				for _, message := range []string{"test exec denied", "Could not fetch the list of active modules"} {
					if strings.Contains(stderr.String(), message) {
						t.Fatalf("recoverable diagnostic reached stderr: %q", &stderr)
					}
				}

				if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
					t.Fatalf("working directory after streaming: %v, %v", files, err)
				}
			})
		}
	}

	t.Run("leader lookup failure leaves stdout empty", func(t *testing.T) {
		failLeaderLookup.Store(true)
		dir := t.TempDir()
		t.Chdir(dir)

		cmd := NewCommand()
		cmd.PersistentFlags().String("kubeconfig", config, "")
		cmd.SetArgs([]string{})

		var stdout, stderr bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&stderr)

		err := cmd.ExecuteContext(t.Context())
		if err == nil || !strings.Contains(err.Error(), "test leader lookup denied") {
			t.Fatalf("expected the fatal cause, got %v", err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatalf("archive directory after failed lookup: %v, %v", files, err)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Fatalf("unexpected output after failed lookup: stdout %q, stderr %q", &stdout, &stderr)
		}
	})
}

func readArchiveOutput(t *testing.T, cmd *cobra.Command, pipe bool) []byte {
	t.Helper()

	if !pipe {
		path := filepath.Join(t.TempDir(), "debug.tar.gz")

		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}

		cmd.SetOut(file)
		if err := errors.Join(cmd.ExecuteContext(t.Context()), file.Close()); err != nil {
			t.Fatal(err)
		}

		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		return data
	}

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	cmd.SetOut(writer)

	result := make(chan error, 1)

	go func() {
		result <- errors.Join(cmd.ExecuteContext(ctx), writer.Close())
	}()

	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close(), <-result); err != nil {
		t.Fatal(err)
	}

	return data
}

func verifyArchive(t *testing.T, data []byte, group string) {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			t.Fatal("expected a archive-diagnostics.txt entry")
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Name == "archive-diagnostics.txt" {
			report, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(report, []byte("This report contains errors, warnings, and informational messages")) ||
				!bytes.Contains(report, []byte("contact the debug archive developers")) {
				t.Fatalf("collection report missing its introduction: %s", report)
			}
			if !bytes.Contains(report, []byte("test exec denied")) {
				t.Fatalf("collection report missing exec failure: %s", report)
			}
			if bytes.Contains(report, []byte("deckhouse-converge.json")) != (group == "module-v2") {
				t.Fatalf("unexpected convergence collector for %s: %s", group, report)
			}
			if group != "virtualization" &&
				(!bytes.Contains(report, []byte("Could not fetch the list of active modules")) ||
					!bytes.Contains(report, []byte("d8-{module-name}-ccm-logs.txt")) ||
					bytes.Contains(report, []byte("csi-controller-logs"))) {
				t.Fatalf("unexpected report of skipped module collectors: %s", report)
			}
			break
		}
	}

	if _, err := io.Copy(io.Discard, zr); err != nil {
		t.Fatalf("validating gzip trailer: %v", err)
	}
}

func TestListExcludeSkipsArchiveSetup(t *testing.T) {
	t.Chdir(t.TempDir())

	cmd := NewCommand()
	cmd.SetArgs([]string{"--list-exclude"})
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "ccm-logs") || stderr.Len() != 0 {
		t.Fatalf("list output = %q, stderr = %q", stdout.String(), stderr.String())
	}
	if files, err := os.ReadDir("."); err != nil || len(files) != 0 {
		t.Fatalf("list-only command created files: %v, %v", files, err)
	}
}

func TestArchiveOutputHelp(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		file string
	}{
		{"main", []string{"--help"}, `deckhouse-debug-$(date +"%Y_%m_%d").tar.gz`},
		{"virtualization", []string{"virtualization", "--help"}, `deckhouse-debug-virtualization-$(date +"%Y_%m_%d").tar.gz`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewCommand()
			var help bytes.Buffer
			cmd.SetOut(&help)
			cmd.SetArgs(tt.args)
			if err := cmd.ExecuteContext(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				"> " + tt.file,
				"> /home/admin/" + tt.file,
			} {
				if !strings.Contains(help.String(), want) {
					t.Errorf("missing %q in help:\n%s", want, &help)
				}
			}

			for _, removed := range []string{"--output", "--stdout", "-o,"} {
				if strings.Contains(help.String(), removed) {
					t.Errorf("obsolete flag %q in help:\n%s", removed, &help)
				}
			}
		})
	}
}

func TestArchiveFlagsRejectInvalidValuesBeforeCollection(t *testing.T) {
	t.Chdir(t.TempDir())

	for _, path := range [][]string{nil, {"virtualization"}} {
		for _, flag := range []struct {
			args []string
			want string
		}{
			{[]string{"--command-timeout=0"}, "--command-timeout must be positive"},
			{[]string{"--request-interval=-1s"}, "--request-interval must be non-negative"},
			{[]string{"--output", "archive.tar.gz"}, "unknown flag: --output"},
			{[]string{"--output", "-"}, "unknown flag: --output"},
			{[]string{"-o", "archive.tar.gz"}, "unknown shorthand flag: 'o'"},
			{[]string{"--stdout"}, "unknown flag: --stdout"},
		} {
			cmd := NewCommand()
			cmd.SetArgs(append(append([]string(nil), path...), flag.args...))
			err := cmd.ExecuteContext(t.Context())
			if err == nil || !strings.Contains(err.Error(), flag.want) {
				t.Errorf("%v %v: got %v, want %q", path, flag.args, err, flag.want)
			}
		}
	}

	if files, err := os.ReadDir("."); err != nil || len(files) != 0 {
		t.Fatalf("invalid flags created archive files: %v, %v", files, err)
	}
}
