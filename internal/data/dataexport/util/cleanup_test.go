package util

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlrtclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/deckhouse-cli/internal/data/dataexport/api/v1alpha1"
)

func TestCleanupDataExport(t *testing.T) {
	orig := cleanupRetryDelay
	cleanupRetryDelay = 0

	t.Cleanup(func() { cleanupRetryDelay = orig })

	transient := errors.New("connection reset by peer")
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "dataexports"}, "de-vd-disk", errors.New("no rights"))

	for name, tc := range map[string]struct {
		missing  bool
		failures []error
		attempts int
		wantErr  error
	}{
		"deleted at once":              {attempts: 1},
		"already gone":                 {missing: true, attempts: 1},
		"transient errors are retried": {failures: []error{transient, transient}, attempts: 3},
		"gives up in the end":          {failures: []error{transient, transient, transient, transient, transient}, attempts: 5, wantErr: transient},
		"no rights, no retry":          {failures: []error{forbidden}, attempts: 1, wantErr: forbidden},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1alpha1.AddToScheme(scheme))

			export := &v1alpha1.DataExport{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "de-vd-disk"}}

			builder := fake.NewClientBuilder().WithScheme(scheme)
			if !tc.missing {
				builder = builder.WithObjects(export)
			}

			attempts := 0
			c := builder.WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, c ctrlrtclient.WithWatch, obj ctrlrtclient.Object, opts ...ctrlrtclient.DeleteOption) error {
					require.NoError(t, ctx.Err(), "the cleanup must not inherit the cancellation of the command")

					attempts++
					if attempts <= len(tc.failures) {
						return tc.failures[attempts-1]
					}

					return c.Delete(ctx, obj, opts...)
				},
			}).Build()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			err := CleanupDataExport(ctx, slog.Default(), "de-vd-disk", "ns", c)

			require.Equal(t, tc.attempts, attempts)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.ErrorContains(t, err, "d8 data export delete -n ns de-vd-disk")

				return
			}

			require.NoError(t, err)

			err = c.Get(t.Context(), ctrlrtclient.ObjectKeyFromObject(export), &v1alpha1.DataExport{})
			require.True(t, apierrors.IsNotFound(err))
		})
	}
}

// TestCleanupDataExport_Interrupted blocks the deletion, and interrupts the command before or during it.
func TestCleanupDataExport_Interrupted(t *testing.T) {
	for name, delay := range map[string]time.Duration{"before the cleanup": 0, "during the cleanup": 5 * time.Second} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scheme := runtime.NewScheme()
				require.NoError(t, v1alpha1.AddToScheme(scheme))

				c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
					Delete: func(ctx context.Context, _ ctrlrtclient.WithWatch, _ ctrlrtclient.Object, _ ...ctrlrtclient.DeleteOption) error {
						<-ctx.Done()
						return ctx.Err()
					},
				}).Build()

				rootCtx, signal := context.WithCancel(t.Context())
				ctx, stop := WithInterrupt(t.Context(), rootCtx, true)
				defer stop()

				start := time.Now()

				if delay == 0 {
					signal()
					synctest.Wait()
				} else {
					time.AfterFunc(delay, signal)
				}

				var output bytes.Buffer

				log := slog.New(slog.NewTextHandler(&output, nil))
				defer WarnOnInterrupt(ctx, log, "de-vd-disk", "ns")()

				err := CleanupDataExport(ctx, log, "de-vd-disk", "ns", c)

				require.ErrorContains(t, err, "d8 data export delete -n ns de-vd-disk")
				require.Equal(t, delay+interruptedCleanupTimeout, time.Since(start))
				synctest.Wait()
				require.Contains(t, output.String(), "d8 data export delete -n ns de-vd-disk", "the hint is printed before a second signal")
			})
		})
	}
}

func TestInterrupt_WhileWaitingForDataExport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scheme := runtime.NewScheme()
		require.NoError(t, v1alpha1.AddToScheme(scheme))
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(&v1alpha1.DataExport{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "de-vd-disk"}}).Build()

		rootCtx, signal := context.WithCancel(t.Context())
		ctx, stop := WithInterrupt(t.Context(), rootCtx, true)
		defer stop()

		start := time.Now()

		time.AfterFunc(time.Second, signal)

		_, err := GetDataExportWithRestart(ctx, "de-vd-disk", "ns", c, slog.Default())

		require.ErrorIs(t, err, ErrInterrupted)
		require.Equal(t, time.Second, time.Since(start))
	})
}

// TestCreateDataExport_Interrupted covers a signal during the request: the answer has to be waited for, or the
// command would not know that there is something to delete.
func TestCreateDataExport_Interrupted(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))

	ctx, cancel := context.WithCancel(t.Context())
	creates := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlrtclient.WithWatch, obj ctrlrtclient.Object, opts ...ctrlrtclient.CreateOption) error {
			creates++

			cancel()
			require.NoError(t, ctx.Err())

			return c.Create(ctx, obj, opts...)
		},
	}).Build()

	require.NoError(t, CreateDataExport(ctx, "de-vd-disk", "ns", "", "", "VirtualDisk", "disk", false, c))
	require.ErrorIs(t, CreateDataExport(ctx, "de-vd-other", "ns", "", "", "VirtualDisk", "other", false, c), context.Canceled)
	require.Equal(t, 1, creates, "nothing is created after the signal")
}

// TestCreateDataExport_Unconfirmed tells apart a request that was refused and one whose outcome is unknown.
func TestCreateDataExport_Unconfirmed(t *testing.T) {
	resource := schema.GroupResource{Resource: "dataexports"}

	for name, tc := range map[string]struct {
		err         error
		unconfirmed bool
	}{
		"no rights":          {err: apierrors.NewForbidden(resource, "de-vd-disk", errors.New("no rights"))},
		"connection refused": {err: syscall.ECONNREFUSED},
		"connection lost":    {err: errors.New("connection reset by peer"), unconfirmed: true},
		"server timeout":     {err: apierrors.NewTimeoutError("slow", 1), unconfirmed: true},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1alpha1.AddToScheme(scheme))

			c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
				Create: func(context.Context, ctrlrtclient.WithWatch, ctrlrtclient.Object, ...ctrlrtclient.CreateOption) error {
					return tc.err
				},
			}).Build()

			err := CreateDataExport(t.Context(), "de-vd-disk", "ns", "", "", "VirtualDisk", "disk", false, c)

			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.unconfirmed, errors.Is(err, ErrCreateUnconfirmed))
		})
	}
}

// TestCreateDataExporterIfNeeded_InterruptedWithoutAnswer creates the object, but never answers.
func TestCreateDataExporterIfNeeded_InterruptedWithoutAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scheme := runtime.NewScheme()
		require.NoError(t, v1alpha1.AddToScheme(scheme))

		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, _ ctrlrtclient.WithWatch, _ ctrlrtclient.Object, _ ...ctrlrtclient.CreateOption) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}).Build()

		rootCtx, signal := context.WithCancel(t.Context())
		ctx, stop := WithInterrupt(t.Context(), rootCtx, true)
		defer stop()

		start := time.Now()

		time.AfterFunc(time.Second, signal)

		var output bytes.Buffer

		name, err := CreateDataExporterIfNeeded(ctx, slog.New(slog.NewTextHandler(&output, nil)), "vd/disk", "ns", false, "", c)

		require.Equal(t, "de-vd-disk", name)
		require.ErrorIs(t, err, ErrCreateUnconfirmed)
		require.ErrorContains(t, err, "d8 data export delete -n ns de-vd-disk", "it may appear after the cleanup")
		require.Equal(t, time.Second+interruptedCreateTimeout, time.Since(start))
		synctest.Wait()
		require.Contains(t, output.String(), "d8 data export delete -n ns de-vd-disk", "the hint is printed before a second signal")
	})
}

// TestInterrupt_WhileRecreatingExpired interrupts between the deletion of an expired DataExport and its creation.
// It belongs to the user and has to be there afterwards.
func TestInterrupt_WhileRecreatingExpired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scheme := runtime.NewScheme()
		require.NoError(t, v1alpha1.AddToScheme(scheme))

		expired := &v1alpha1.DataExport{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "my-export"}}
		expired.Spec.TargetRef.Kind, expired.Spec.TargetRef.Name = "VirtualDisk", "disk"
		expired.Status.Conditions = []metav1.Condition{{Type: "Expired", Status: metav1.ConditionTrue, Reason: "Expired"}}

		rootCtx, signal := context.WithCancel(t.Context())
		ctx, stop := WithInterrupt(t.Context(), rootCtx, true)
		defer stop()

		var output bytes.Buffer

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(expired).WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(deleteCtx context.Context, c ctrlrtclient.WithWatch, obj ctrlrtclient.Object, opts ...ctrlrtclient.DeleteOption) error {
				signal()
				synctest.Wait()
				require.Contains(t, output.String(), "it may be missing from the cluster", "the hint is printed before a second signal")

				return c.Delete(deleteCtx, obj, opts...)
			},
		}).Build()

		_, err := GetDataExportWithRestart(ctx, "my-export", "ns", c, slog.New(slog.NewTextHandler(&output, nil)))

		require.ErrorIs(t, err, ErrInterrupted)

		recreated := &v1alpha1.DataExport{}
		require.NoError(t, c.Get(t.Context(), ctrlrtclient.ObjectKeyFromObject(expired), recreated))
		require.Empty(t, recreated.Status.Conditions)
	})
}
