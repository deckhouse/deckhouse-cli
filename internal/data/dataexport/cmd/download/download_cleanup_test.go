package download

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/deckhouse-cli/internal/data/dataapi"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataexport/api/v1alpha1"
	"github.com/deckhouse/deckhouse-cli/internal/data/dataexport/util"
	safereq "github.com/deckhouse/deckhouse-cli/internal/saferequest/client"
)

// TestCleanup checks which DataExport is left in the cluster after the command, whether it succeeds or not.
func TestCleanup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "4")
		_, _ = w.Write([]byte("raw!"))
	}))
	defer srv.Close()

	errPrepare := errors.New("DataExport is not ready")
	errAnswer := errors.New("connection reset by peer")
	errDelete := apierrors.NewForbidden(schema.GroupResource{Resource: "dataexports"}, "de-vd-disk", errors.New("no rights"))

	for name, tc := range map[string]struct {
		target     string
		export     string
		cleanup    string
		prepareErr error
		deleteErr  error
		createErr  error
		wantKept   bool
	}{
		"success":                                {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup"},
		"failure before the transfer":            {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup", prepareErr: errPrepare},
		"created, but the answer is lost":        {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup", createErr: errAnswer},
		"cleanup is switched off":                {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup=false", wantKept: true},
		"the DataExport was created by the user": {target: "my-export", export: "my-export", cleanup: "--cleanup", wantKept: true},
		"the deletion fails after a success":     {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup", deleteErr: errDelete, wantKept: true},
		"the deletion fails after a failure":     {target: "vd/disk", export: "de-vd-disk", cleanup: "--cleanup", prepareErr: errPrepare, deleteErr: errDelete, wantKept: true},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1alpha1.AddToScheme(scheme))

			c := fakeclient.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
					return errors.Join(c.Create(ctx, obj, opts...), tc.createErr)
				},
				Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
					if tc.deleteErr != nil {
						return tc.deleteErr
					}

					return c.Delete(ctx, obj, opts...)
				},
			}).Build()
			if tc.target == tc.export {
				require.NoError(t, c.Create(t.Context(), &v1alpha1.DataExport{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: tc.export}}))
			}

			origResolve, origPrepare := util.ResolveClientFunc, util.PrepareDownloadFunc

			t.Cleanup(func() { util.ResolveClientFunc, util.PrepareDownloadFunc = origResolve, origPrepare })

			util.ResolveClientFunc = func(context.Context, *safereq.SafeClient, string, *slog.Logger) (dataapi.Backend, ctrlclient.Client, error) {
				return dataapi.Backend{GroupVersion: dataapi.FoundationGroupVersion, Module: "storage-foundation"}, c, nil
			}
			util.PrepareDownloadFunc = func(context.Context, *slog.Logger, dataapi.Backend, string, string, bool, *safereq.SafeClient) (string, string, *safereq.SafeClient, error) {
				safereq.SupportNoAuth = true

				return srv.URL + "/api/v1/block", "Block", newNoAuthSafe(), tc.prepareErr
			}

			cmd := NewCommand(t.Context(), slog.Default())
			cmd.SetArgs([]string{"-n", "ns", tc.target, tc.cleanup, "--publish=false", "-o", filepath.Join(t.TempDir(), "disk.img")})
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)

			err := cmd.Execute()

			switch {
			case tc.createErr != nil:
				require.ErrorIs(t, err, tc.createErr)
				require.ErrorContains(t, err, "d8 data export delete -n ns "+tc.export)
			case tc.prepareErr != nil || tc.deleteErr == nil:
				require.ErrorIs(t, err, tc.prepareErr)
			}

			if tc.deleteErr != nil {
				require.ErrorIs(t, err, tc.deleteErr)
				require.ErrorContains(t, err, "d8 data export delete -n ns "+tc.export)
			}

			err = c.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "ns", Name: tc.export}, &v1alpha1.DataExport{})
			if tc.wantKept {
				require.NoError(t, err)
			} else {
				require.True(t, apierrors.IsNotFound(err), "the DataExport must be deleted, got %v", err)
			}
		})
	}
}

// TestInterrupt cancels the context of the command, as the root command does on SIGINT and SIGTERM, while the
// data is being transferred.
func TestInterrupt(t *testing.T) {
	for name, tc := range map[string]struct {
		cleanup  string
		wantKept bool
	}{
		"with --cleanup":    {cleanup: "--cleanup"},
		"without --cleanup": {cleanup: "--cleanup=false", wantKept: true},
	} {
		t.Run(name, func(t *testing.T) {
			commandCtx, interrupt := context.WithCancel(t.Context())
			defer interrupt()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "4")
				_, _ = w.Write([]byte("ra"))
				_ = http.NewResponseController(w).Flush()

				interrupt()

				// Without --cleanup the signal does not stop the transfer, and it has to finish.
				if tc.wantKept {
					_, _ = w.Write([]byte("w!"))
					return
				}

				<-r.Context().Done()
			}))
			defer srv.Close()

			scheme := runtime.NewScheme()
			require.NoError(t, v1alpha1.AddToScheme(scheme))
			c := fakeclient.NewClientBuilder().WithScheme(scheme).Build()

			origResolve, origPrepare := util.ResolveClientFunc, util.PrepareDownloadFunc

			t.Cleanup(func() { util.ResolveClientFunc, util.PrepareDownloadFunc = origResolve, origPrepare })

			util.ResolveClientFunc = func(context.Context, *safereq.SafeClient, string, *slog.Logger) (dataapi.Backend, ctrlclient.Client, error) {
				return dataapi.Backend{GroupVersion: dataapi.FoundationGroupVersion, Module: "storage-foundation"}, c, nil
			}
			util.PrepareDownloadFunc = func(context.Context, *slog.Logger, dataapi.Backend, string, string, bool, *safereq.SafeClient) (string, string, *safereq.SafeClient, error) {
				safereq.SupportNoAuth = true

				return srv.URL + "/api/v1/block", "Block", newNoAuthSafe(), nil
			}

			cmd := NewCommand(t.Context(), slog.Default())
			cmd.SetArgs([]string{"-n", "ns", "vd/disk", tc.cleanup, "--publish=false", "-o", filepath.Join(t.TempDir(), "disk.img")})
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)

			err := cmd.ExecuteContext(commandCtx)

			getErr := c.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "ns", Name: "de-vd-disk"}, &v1alpha1.DataExport{})
			if tc.wantKept {
				require.NoError(t, err)
				require.NoError(t, getErr)

				return
			}

			require.ErrorIs(t, err, util.ErrInterrupted)
			require.True(t, apierrors.IsNotFound(getErr), "the DataExport must be deleted, got %v", getErr)
		})
	}
}
