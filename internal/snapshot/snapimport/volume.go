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

package snapimport

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	neturl "net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pkgerrors "github.com/pkg/errors"
	kubeerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"

	dataio "github.com/deckhouse/deckhouse-cli/internal/data"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/archive"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/compress"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/transport"
)

const (
	dataImportKind             = "DataImport"
	dataImportModePopulateData = "PopulateData"
	volumeModeBlock            = "Block"
	conditionReady             = "Ready"
	conditionCompleted         = "Completed"
	// reasonExpired is the Ready-condition reason the producer sets when a DataImport idle-expires. The
	// standalone "Expired" condition type was removed from the catalog in favour of this reason (plus a
	// terminal status.phase=Expired).
	reasonExpired         = "Expired"
	uploadBlockSubpath    = "api/v1/block"
	uploadFinishedSubpath = "api/v1/finished"
	volumeModeFilesystem  = "Filesystem"

	// The SVDM importer's CheckRequiredHeaders middleware rejects any PUT missing these
	// attribute headers. The block import handler ignores their values (it writes raw bytes
	// to the device), but they must be present and non-empty, so we send fixed defaults.
	blockAttrPermissions = "0644"
	blockAttrUID         = "0"
	blockAttrGID         = "0"

	blockDiscardBufferSize             = 32 * 1024
	blockPutPayloadLimit               = 32 * 1024 * 1024
	maxConsecutiveBlockConflicts       = 8
	maxBlockConflictReplays            = 4 * maxConsecutiveBlockConflicts
	maxBlockReplayBytes          int64 = maxBlockConflictReplays * blockPutPayloadLimit

	uploadConnectTimeout        = 30 * time.Second
	uploadTLSHandshakeTimeout   = 10 * time.Second
	uploadResponseHeaderTimeout = 30 * time.Second
	uploadWriteIdleTimeout      = 30 * time.Second
	uploadReadIdleTimeout       = 15 * time.Second
	uploadResponseTotalTimeout  = 30 * time.Second
	uploadResponseByteLimit     = 1 * 1024 * 1024

	dataImportIdentityVersion  = "v1"
	dataImportIdentityIDLength = 16
	dataImportNameMaxLength    = 63
	sha256HexLength            = 64

	dataImportPayloadBlock      = "block"
	dataImportPayloadFilesystem = "filesystem"

	dataImportMetadataPrefix            = "snapshot.deckhouse.io/"
	dataImportIdentityLabel             = dataImportMetadataPrefix + "data-import-id"
	dataImportIdentityVersionAnnotation = dataImportMetadataPrefix + "data-import-identity-version"
	dataImportIdentityAnnotation        = dataImportMetadataPrefix + "data-import-identity"
	dataImportNodeChecksumAnnotation    = dataImportMetadataPrefix + "node-checksum"
	dataImportVolumeModeAnnotation      = dataImportMetadataPrefix + "volume-mode"
	dataImportStorageClassAnnotation    = dataImportMetadataPrefix + "storage-class-name"
	dataImportSizeBytesAnnotation       = dataImportMetadataPrefix + "size-bytes"
	dataImportPayloadKindAnnotation     = dataImportMetadataPrefix + "payload-kind"
	dataImportCodecAnnotation           = dataImportMetadataPrefix + "codec"
)

// dataImportGVR is the storage-foundation DataImport resource
// (storage-foundation.deckhouse.io/v1alpha1).
var dataImportGVR = schema.GroupVersionResource{Group: "storage-foundation.deckhouse.io", Version: "v1alpha1", Resource: "dataimports"}

// ErrForeignDataImport is returned when a shared DataImport name is occupied by an
// object whose content identity or normalized upload spec belongs to another archive.
var ErrForeignDataImport = errors.New("foreign DataImport collision")

// errDataImportRecheck signals EnsureDataImport that the DataImport changed under our feet
// while alignDataImportSpec was retrying a conflicting update — it was deleted, or it
// transitioned to Ready=False/Expired — so the object must be re-evaluated from the top of
// EnsureDataImport's reconcile loop (recreate or delete-and-recreate) rather than patched as
// if it were still the healthy object the caller started with.
var errDataImportRecheck = errors.New("DataImport changed during TTL alignment")

// errUploadUnauthorized marks an importer response that rejected the client's
// identity (401) or permissions (403).
var errUploadUnauthorized = errors.New("importer rejected the client identity")

// uploadStatusError wraps err with errUploadUnauthorized when statusCode is 401 or 403, so
// callers can detect a rejected identity via errors.Is without parsing message text.
func uploadStatusError(statusCode int, err error) error {
	if statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden {
		return fmt.Errorf("%w: %w", err, errUploadUnauthorized)
	}

	return err
}

// VolumeImporter imports a data leaf's volume bytes by creating an SVDM DataImport,
// waiting for the importer to be ready, streaming the archive bytes, finalising the
// upload, and waiting for the durable artifact to be produced. It is satisfied by
// clusterVolumeImporter and stubbed in tests.
type VolumeImporter interface {
	// DataImportName returns the deterministic identity-qualified DataImport name for the leaf.
	// The DataImport is created bottom-up immediately before its upload — its TTL is an idle
	// timer that starts at importer-pod start, so a freshly created importer must not sit
	// idle waiting for earlier siblings to finish.
	DataImportName(leaf PlannedNode) string
	// EnsureDataImport creates (idempotently) the DataImport for the leaf and returns its name.
	EnsureDataImport(ctx context.Context, leaf PlannedNode, namespace string) (string, error)
	// UploadVolumeData waits for the DataImport to become ready, streams the leaf's block
	// or filesystem data, finalises, and waits for completion. onProgress, when non-nil, is
	// called as raw bytes become known durable, including a validated server-side resume
	// prefix and each chunk or file upload; nil disables progress reporting and leaves upload
	// behaviour unchanged. setTotal, when non-nil, is
	// called with the expected total byte count: once, before any bytes are sent, on the
	// block path (the total is known up front from leaf.Size); progressively, with a
	// growing running sum as each file's exact size becomes known, on the filesystem path
	// (see sendVolumeData for why an accurate a-priori FS total is not free). activate, when
	// non-nil, is called at least once but ONLY when a real transfer occurs — never on a
	// leaf whose upload is entirely a server-side skip (offset==totalSize on the block HEAD,
	// or every file already done on the filesystem HEAD) — so the caller's progress stream
	// can distinguish a genuine transfer from a full resume-skip (see progress.Stream.Activate).
	UploadVolumeData(ctx context.Context, leaf PlannedNode, diName, namespace string, setTotal func(int64), onProgress func(int), activate func()) error
}

// clusterVolumeImporter is the live VolumeImporter backed by a dynamic client (DataImport
// CR lifecycle and status) and a snapshot transport client (authenticated HTTPS byte upload to the
// importer pod, trusting status.ca).
type clusterVolumeImporter struct {
	dyn               dynamic.Interface
	sc                *transport.Client
	newUploadClient   func([]byte, string) (uploadHTTPClient, error)
	ttl               string
	publish           bool
	publishPort       int
	poll              time.Duration
	wait              time.Duration
	requestTimeout    time.Duration
	newRequestContext requestContextFactory
	fsDecodeDeps      fsDecodeDependencies
	log               *slog.Logger
}

// ClusterVolumeImporterOptions configures NewClusterVolumeImporter.
type ClusterVolumeImporterOptions struct {
	// Dynamic is the dynamic client used for DataImport CR lifecycle and status polling.
	Dynamic dynamic.Interface
	// Transport authenticates the HTTPS byte upload to the importer pod (or, when Publish
	// is set, the published ingress endpoint).
	Transport *transport.Client
	// TTL is the idle TTL applied to every DataImport this importer creates or reuses.
	TTL string
	// Publish selects the published (ingress) upload endpoint instead of the in-cluster
	// importer service.
	Publish bool
	// PublishPort is the port status.publicURL is reached at; zero takes the kubeconfig
	// server port as dataio.PublicEndpoint.Resolve does.
	PublishPort int
	// Wait bounds the per-DataImport readiness/completion waits.
	Wait time.Duration
	// Poll is the polling cadence used while waiting on DataImport status.
	Poll time.Duration
	// Log receives lifecycle events; a nil Log defaults to slog.Default().
	Log *slog.Logger
}

// NewClusterVolumeImporter builds the live VolumeImporter. Block-volume uploads
// stream-decode directly into the PUT (see putBlock), so no scratch directory for
// decompressed temporary files is needed.
func NewClusterVolumeImporter(opts ClusterVolumeImporterOptions) VolumeImporter {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}

	return &clusterVolumeImporter{
		dyn:               opts.Dynamic,
		sc:                opts.Transport,
		ttl:               opts.TTL,
		publish:           opts.Publish,
		publishPort:       opts.PublishPort,
		poll:              opts.Poll,
		wait:              opts.Wait,
		requestTimeout:    DefaultControlRequestTimeout,
		newRequestContext: context.WithTimeout,
		fsDecodeDeps:      defaultFSDecodeDependencies(),
		log:               log,
	}
}

// DataImportName returns the deterministic identity-qualified DataImport name for the leaf.
func (c *clusterVolumeImporter) DataImportName(leaf PlannedNode) string {
	if len(leaf.DataImportIdentity) < dataImportIdentityIDLength {
		return leaf.Name
	}

	suffix := leaf.DataImportIdentity[:dataImportIdentityIDLength]
	maxBaseLength := dataImportNameMaxLength - len(suffix) - 1

	base := strings.TrimRight(leaf.Name[:min(len(leaf.Name), maxBaseLength)], "-.")
	if base == "" {
		base = "dataimport"
	}

	return base + "-" + suffix
}

// EnsureDataImport upserts the PopulateData DataImport for the leaf snapshot node. The import
// stages the uploaded bytes into a transient scratch volume (spec.storageParams, sourced from
// the leaf's captured VolumeInfo in the archive) and captures them into a durable
// VolumeSnapshotContent bound to the leaf via spec.snapshotRef. The state-snapshotter
// reverse-lookup matches the leaf against spec.snapshotRef (apiVersion/kind/name); the
// DataImport controller itself does not read that ref.
func (c *clusterVolumeImporter) EnsureDataImport(ctx context.Context, leaf PlannedNode, namespace string) (string, error) {
	if err := validateDataImportLeaf(leaf); err != nil {
		return "", err
	}

	name := c.DataImportName(leaf)

	// storageParams.storageClassName and size are required by the DataImport CRD (CEL rule +
	// minLength). They originate from the leaf's captured VolumeInfo carried through the
	// archive; a blank value means a malformed or stale archive, so fail early with a clear
	// message rather than letting the API server reject an incomplete DataImport.
	if leaf.StorageClassName == "" || leaf.SizeBytes <= 0 {
		return "", fmt.Errorf("data leaf %s/%s is missing captured storage parameters in the archive "+
			"(storageClassName=%q sizeBytes=%d); re-download the snapshot with a current d8 version",
			leaf.Kind, leaf.Name, leaf.StorageClassName, leaf.SizeBytes)
	}

	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion(dataImportGVR.GroupVersion().String())
	obj.SetKind(dataImportKind)
	obj.SetNamespace(namespace)
	obj.SetName(name)
	obj.SetLabels(map[string]string{
		dataImportIdentityLabel: dataImportShortID(leaf),
	})
	obj.SetAnnotations(dataImportAnnotations(leaf))

	storageParams := map[string]interface{}{
		"storageClassName": leaf.StorageClassName,
		"size":             strconv.FormatInt(leaf.SizeBytes, 10),
		"volumeMode":       leaf.VolumeMode,
	}

	spec := map[string]interface{}{
		"ttl": c.ttl,
		// Always set explicitly, including false: alignDataImportSpec compares this
		// field against the server's returned value, and an implicit server-side
		// default would make that comparison depend on a value we never sent.
		"publish": c.publish,
		"mode":    dataImportModePopulateData,
		"snapshotRef": map[string]interface{}{
			"apiVersion": leaf.APIVersion,
			"kind":       leaf.Kind,
			"name":       leaf.Name,
		},
		"storageParams": storageParams,
	}

	if err := unstructured.SetNestedMap(obj.Object, spec, "spec"); err != nil {
		return "", fmt.Errorf("build DataImport spec: %w", err)
	}

	ri := c.dyn.Resource(dataImportGVR).Namespace(namespace)

	// Bounded reconcile loop so a create-vs-existing race converges deterministically: a
	// healthy existing import is reused; a terminally Expired one is deleted and recreated;
	// an AlreadyExists on create (lost race) loops back to re-read and re-evaluate Expired
	// rather than blindly treating the pre-existing object as good.
	for attempt := 0; attempt < 3; attempt++ {
		existing, err := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
			func(requestCtx context.Context) (*unstructured.Unstructured, error) {
				return ri.Get(requestCtx, name, metav1.GetOptions{})
			})
		if err == nil {
			if matchErr := validateDataImport(existing, leaf); matchErr != nil {
				return "", fmt.Errorf("reuse DataImport %s/%s: %w", namespace, name, matchErr)
			}

			if !conditionFalseWithReason(existing, conditionReady, reasonExpired) {
				// Align spec.ttl and spec.publish with the current run so retrying a stalled
				// import with a longer --ttl, or a different --publish, is honoured instead
				// of keeping the first create's values.
				if tErr := c.alignDataImportSpec(ctx, ri, existing, leaf); tErr != nil {
					if errors.Is(tErr, errDataImportRecheck) {
						continue
					}

					return "", tErr
				}

				return name, nil
			}

			c.log.Info("recreating expired DataImport", slog.String("namespace", namespace), slog.String("name", name))

			if dErr := c.deleteDataImportAndWait(ctx, ri, name); dErr != nil {
				return "", dErr
			}
		} else if !kubeerrors.IsNotFound(err) {
			return "", fmt.Errorf("get DataImport %s/%s: %w", namespace, name, err)
		}

		_, err = runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
			func(requestCtx context.Context) (*unstructured.Unstructured, error) {
				return ri.Create(requestCtx, obj, metav1.CreateOptions{})
			})
		if err != nil {
			if kubeerrors.IsAlreadyExists(err) {
				continue
			}

			return "", fmt.Errorf("create DataImport %s/%s: %w", namespace, name, err)
		}

		c.log.Info("created DataImport", slog.String("namespace", namespace), slog.String("name", name))

		return name, nil
	}

	return "", fmt.Errorf("data import %s/%s did not converge (repeated create/expire races)", namespace, name)
}

func validateDataImportLeaf(leaf PlannedNode) error {
	if len(leaf.DataImportIdentity) != sha256HexLength || len(leaf.NodeChecksum) != sha256HexLength {
		return fmt.Errorf("data leaf %s/%s has no verified content identity", leaf.Kind, leaf.Name)
	}

	if leaf.VolumeMode == "" || leaf.StorageClassName == "" || leaf.SizeBytes <= 0 ||
		leaf.PayloadKind == "" || leaf.Codec == "" {
		return fmt.Errorf("data leaf %s/%s has incomplete canonical upload metadata", leaf.Kind, leaf.Name)
	}

	return nil
}

func dataImportShortID(leaf PlannedNode) string {
	return leaf.DataImportIdentity[:dataImportIdentityIDLength]
}

// dataImportAnnotations intentionally excludes spec.publish: publish is a property of
// how the CLI transports bytes to an existing DataImport, not of the archive content it
// identifies, so a --publish value change on a retry must not turn a reused DataImport
// into a foreign one (see validateDataImportSpec) and block resume.
func dataImportAnnotations(leaf PlannedNode) map[string]string {
	return map[string]string{
		dataImportIdentityVersionAnnotation: dataImportIdentityVersion,
		dataImportIdentityAnnotation:        leaf.DataImportIdentity,
		dataImportNodeChecksumAnnotation:    leaf.NodeChecksum,
		dataImportVolumeModeAnnotation:      leaf.VolumeMode,
		dataImportStorageClassAnnotation:    leaf.StorageClassName,
		dataImportSizeBytesAnnotation:       strconv.FormatInt(leaf.SizeBytes, 10),
		dataImportPayloadKindAnnotation:     leaf.PayloadKind,
		dataImportCodecAnnotation:           leaf.Codec,
	}
}

func validateDataImport(obj *unstructured.Unstructured, leaf PlannedNode) error {
	if err := validateDataImportMetadata(obj, leaf); err != nil {
		return err
	}

	return validateDataImportSpec(obj, leaf)
}

func validateDataImportMetadata(obj *unstructured.Unstructured, leaf PlannedNode) error {
	labels := obj.GetLabels()
	if labels[dataImportIdentityLabel] != dataImportShortID(leaf) {
		return fmt.Errorf("label %q does not match content identity: %w", dataImportIdentityLabel, ErrForeignDataImport)
	}

	annotations := obj.GetAnnotations()
	for key, want := range dataImportAnnotations(leaf) {
		if annotations[key] != want {
			return fmt.Errorf("annotation %q is %q, want %q: %w", key, annotations[key], want, ErrForeignDataImport)
		}
	}

	return nil
}

// validateDataImportSpec does not check spec.publish for the same reason
// dataImportAnnotations does not carry it: publish is a transport property, not part of
// the leaf's content identity.
func validateDataImportSpec(obj *unstructured.Unstructured, leaf PlannedNode) error {
	mode, found, err := unstructured.NestedString(obj.Object, "spec", "mode")
	if err != nil || !found || mode != dataImportModePopulateData {
		return fmt.Errorf("spec.mode is %q, want %q: %w", mode, dataImportModePopulateData, ErrForeignDataImport)
	}

	for field, want := range map[string]string{
		"apiVersion": leaf.APIVersion,
		"kind":       leaf.Kind,
		"name":       leaf.Name,
	} {
		got, refFound, refErr := unstructured.NestedString(obj.Object, "spec", "snapshotRef", field)
		if refErr != nil || !refFound || got != want {
			return fmt.Errorf("spec.snapshotRef.%s is %q, want %q: %w", field, got, want, ErrForeignDataImport)
		}
	}

	storageClass, found, err := unstructured.NestedString(obj.Object, "spec", "storageParams", "storageClassName")
	if err != nil || !found || storageClass != leaf.StorageClassName {
		return fmt.Errorf("spec.storageParams.storageClassName is %q, want %q: %w",
			storageClass, leaf.StorageClassName, ErrForeignDataImport)
	}

	volumeMode, found, err := unstructured.NestedString(obj.Object, "spec", "storageParams", "volumeMode")
	if err != nil || !found || volumeMode != leaf.VolumeMode {
		return fmt.Errorf("spec.storageParams.volumeMode is %q, want %q: %w",
			volumeMode, leaf.VolumeMode, ErrForeignDataImport)
	}

	size, found, err := unstructured.NestedString(obj.Object, "spec", "storageParams", "size")
	if err != nil || !found {
		return fmt.Errorf("spec.storageParams.size is missing: %w", ErrForeignDataImport)
	}

	quantity, parseErr := resource.ParseQuantity(size)
	if parseErr != nil || quantity.Value() != leaf.SizeBytes {
		return fmt.Errorf("spec.storageParams.size is %q, want %d bytes: %w",
			size, leaf.SizeBytes, ErrForeignDataImport)
	}

	return nil
}

// alignDataImportSpec patches a reused DataImport's spec.ttl and spec.publish to the
// current run's intent when either drifted, so increasing --ttl on a retry, or changing
// --publish between runs, takes effect. No-op when both are already aligned. publish is
// aligned in both directions (including true -> false): a prior --publish=true run must
// not keep exposing the upload publicly once a later run asks for the in-cluster path.
//
// Both fields share one Update because they land on the same object in the same
// reconcile pass; a second Update here would open a second, redundant conflict window on
// top of the one this function's own retry loop already handles.
//
// The whole body runs inside retry.RetryOnConflict, mirroring reconcileExistingMarker: a
// conflicting Update forces a re-Get on the next attempt (current = nil), and the re-Get's
// result is re-validated against leaf and re-checked for the Expired condition before any
// patch is attempted, so a concurrent run cannot cause a stale-revision patch to land on
// a foreign or already-expired object. errDataImportRecheck is returned as-is (never wrapped)
// when the re-Get finds the object gone or expired, so EnsureDataImport's caller can tell
// "retry from scratch" apart from a genuine patch failure via errors.Is.
func (c *clusterVolumeImporter) alignDataImportSpec(ctx context.Context, ri dynamic.ResourceInterface, existing *unstructured.Unstructured, leaf PlannedNode) error {
	current := existing
	didUpdate := false

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if current == nil {
			latest, getErr := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
				func(requestCtx context.Context) (*unstructured.Unstructured, error) {
					return ri.Get(requestCtx, existing.GetName(), metav1.GetOptions{})
				})
			if getErr != nil {
				if kubeerrors.IsNotFound(getErr) {
					return errDataImportRecheck
				}

				return fmt.Errorf("get DataImport %s/%s after conflict: %w", existing.GetNamespace(), existing.GetName(), getErr)
			}

			current = latest
		}

		if matchErr := validateDataImport(current, leaf); matchErr != nil {
			return matchErr
		}

		if conditionFalseWithReason(current, conditionReady, reasonExpired) {
			return errDataImportRecheck
		}

		curTTL, _, _ := unstructured.NestedString(current.Object, "spec", "ttl")
		curPublish, _, _ := unstructured.NestedBool(current.Object, "spec", "publish")

		if curTTL == c.ttl && curPublish == c.publish {
			return nil
		}

		candidate := current.DeepCopy()
		if setErr := unstructured.SetNestedField(candidate.Object, c.ttl, "spec", "ttl"); setErr != nil {
			return fmt.Errorf("set DataImport ttl: %w", setErr)
		}

		if setErr := unstructured.SetNestedField(candidate.Object, c.publish, "spec", "publish"); setErr != nil {
			return fmt.Errorf("set DataImport publish: %w", setErr)
		}

		patched, updateErr := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
			func(requestCtx context.Context) (*unstructured.Unstructured, error) {
				return ri.Update(requestCtx, candidate, metav1.UpdateOptions{})
			})
		if updateErr != nil {
			current = nil

			return updateErr
		}

		current = patched
		didUpdate = true

		return nil
	})
	if err != nil {
		if errors.Is(err, errDataImportRecheck) || errors.Is(err, ErrForeignDataImport) {
			return fmt.Errorf("update DataImport specification: %w", err)
		}

		return fmt.Errorf("patch DataImport %s/%s spec: %w", existing.GetNamespace(), existing.GetName(), err)
	}

	if didUpdate {
		c.log.Info("aligned DataImport spec",
			slog.String("namespace", existing.GetNamespace()), slog.String("name", existing.GetName()),
			slog.String("ttl", c.ttl), slog.Bool("publish", c.publish))
	}

	return nil
}

// deleteDataImportAndWait deletes the named DataImport and blocks until it is gone (bounded
// by the importer wait budget), so a fresh one can be created under the same name.
func (c *clusterVolumeImporter) deleteDataImportAndWait(ctx context.Context, ri dynamic.ResourceInterface, name string) error {
	err := runControlRequestNoResult(ctx, c.requestTimeout, c.newRequestContext,
		func(requestCtx context.Context) error {
			return ri.Delete(requestCtx, name, metav1.DeleteOptions{})
		})
	if err != nil && !kubeerrors.IsNotFound(err) {
		return fmt.Errorf("delete expired DataImport %s: %w", name, err)
	}

	deadline := time.Now().Add(c.wait)

	for {
		_, err := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
			func(requestCtx context.Context) (*unstructured.Unstructured, error) {
				return ri.Get(requestCtx, name, metav1.GetOptions{})
			})
		if kubeerrors.IsNotFound(err) {
			return nil
		} else if err != nil {
			return fmt.Errorf("await deletion of DataImport %s: %w", name, err)
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for expired DataImport %s to be deleted", name)
		}

		if !sleepCtx(ctx, c.poll) {
			return ctx.Err()
		}
	}
}

// UploadVolumeData waits for the DataImport endpoint, uploads the volume data
// (filesystem tar or raw block), finalises, and waits for the durable artifact.
func (c *clusterVolumeImporter) UploadVolumeData(ctx context.Context, leaf PlannedNode, diName, namespace string, setTotal func(int64), onProgress func(int), activate func()) error {
	if !leaf.FilesystemData && !leaf.HasBlockData() {
		return fmt.Errorf("data leaf %s/%s has no volume data file in the archive", leaf.Kind, leaf.Name)
	}

	if err := validateDataImportLeaf(leaf); err != nil {
		return err
	}

	// Idempotent retry: if a prior run already produced this leaf's durable artifact, skip
	// the upload. A Completed importer typically has no live endpoint, so waiting for Ready
	// would just time out.
	done, err := c.dataImportCompleted(ctx, leaf, diName, namespace)
	if err != nil {
		return err
	}

	if done {
		if err := verifyLeafPayloadCurrent(ctx, leaf); err != nil {
			return fmt.Errorf("validate archive payload before reusing completed DataImport %s/%s: %w",
				namespace, diName, err)
		}

		c.log.Info("volume data already imported; skipping upload",
			slog.String("namespace", namespace), slog.String("dataimport", diName))

		return nil
	}

	di, err := c.waitDataImportReady(ctx, leaf, diName, namespace)
	if err != nil {
		return err
	}

	url, err := c.uploadEndpoint(di)
	if err != nil {
		return fmt.Errorf("resolve DataImport %s/%s endpoint: %w", namespace, diName, err)
	}

	volumeMode, _, _ := unstructured.NestedString(di.Object, "status", "volumeMode")
	caB64, _, _ := unstructured.NestedString(di.Object, "status", "ca")

	httpClient, err := c.uploadClient(caB64, url)
	if err != nil {
		return err
	}
	defer httpClient.CloseIdleConnections()

	if err := c.sendVolumeData(ctx, httpClient, url, volumeMode, leaf, namespace, diName, setTotal, onProgress, activate); err != nil {
		if c.publish && errors.Is(err, errUploadUnauthorized) {
			return fmt.Errorf("%w; ingress does not forward client TLS certificates — "+
				"use a kubeconfig with a bearer token, or --publish=false from inside the cluster", err)
		}

		return err
	}

	return c.waitDataImportCompleted(ctx, leaf, diName, namespace)
}

// uploadBaseURL returns the endpoint clients must upload to: the published
// ingress URL when publish is enabled, otherwise the in-cluster importer URL.
func (c *clusterVolumeImporter) uploadBaseURL(di *unstructured.Unstructured) string {
	field := "url"
	if c.publish {
		field = "publicURL"
	}

	url, _, _ := unstructured.NestedString(di.Object, "status", field)

	return url
}

// uploadEndpoint returns uploadBaseURL, with status.publicURL turned into the address this
// client reaches it at (see dataio.PublicEndpoint).
func (c *clusterVolumeImporter) uploadEndpoint(di *unstructured.Unstructured) (string, error) {
	url := c.uploadBaseURL(di)
	if !c.publish {
		return url, nil
	}

	var config *rest.Config
	if c.sc != nil {
		config = c.sc.RESTConfig()
	}

	endpoint, err := dataio.ResolvePublicURL(c.log, config, c.publishPort, url)

	return endpoint, pkgerrors.WithMessage(err, "resolve public transfer URL")
}

func verifyLeafPayloadCurrent(ctx context.Context, leaf PlannedNode) error {
	if leaf.archiveView == nil || leaf.payloadFile == nil {
		return nil
	}

	handle, err := leaf.archiveView.OpenVerifiedFile(ctx, leaf.payloadFile)
	if err != nil {
		return fmt.Errorf("open verified volume payload: %w", err)
	}

	verifyErr := handle.Verify(ctx)

	closeErr := handle.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close verified payload: %w", closeErr)
	}

	return errors.Join(verifyErr, closeErr)
}

// sendVolumeData streams the volume payload (FS tar or raw block data) to the importer
// and signals end-of-upload via postFinished. It does NOT poll for DataImport completion;
// the caller must invoke waitDataImportCompleted afterwards.
// Using leaf.TarFile (not leaf.DataFile) for the FS path is essential: DataFile holds the
// block-data glob result (data.bin*), which is always empty for FS-only leaves.
func (c *clusterVolumeImporter) sendVolumeData(ctx context.Context, httpClient httpDoer, url, volumeMode string, leaf PlannedNode, namespace, diName string, setTotal func(int64), onProgress func(int), activate func()) error {
	if leaf.archiveView == nil || leaf.payloadFile == nil {
		return c.sendVolumeDataFromSource(ctx, httpClient, url, volumeMode, leaf, namespace, diName,
			nil, setTotal, onProgress, activate)
	}

	handle, err := leaf.archiveView.OpenVerifiedFile(ctx, leaf.payloadFile)
	if err != nil {
		return fmt.Errorf("open verified payload for %s/%s: %w", leaf.Kind, leaf.Name, err)
	}

	sendErr := c.sendVolumeDataFromSource(ctx, httpClient, url, volumeMode, leaf, namespace, diName,
		handle, setTotal, onProgress, activate)

	closeErr := handle.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close verified payload for %s/%s: %w", leaf.Kind, leaf.Name, closeErr)
	}

	return errors.Join(sendErr, closeErr)
}

func (c *clusterVolumeImporter) sendVolumeDataFromSource(
	ctx context.Context,
	httpClient httpDoer,
	url, volumeMode string,
	leaf PlannedNode,
	namespace, diName string,
	handle *archive.VerifiedHandle,
	setTotal func(int64),
	onProgress func(int),
	activate func(),
) error {
	switch volumeMode {
	case volumeModeFilesystem:
		c.log.Info("uploading filesystem data",
			slog.String("namespace", namespace),
			slog.String("dataimport", diName))

		// The FS-upload total, like the block path's setTotal(totalSize) below, is reported
		// up front: importFSFromTar's header-only preflight pass already knows every entry's
		// exact PAX raw size, so it sums them and calls setTotal once, before any HEAD/PUT.
		var err error
		if handle == nil {
			err = importFSFromTarWithDependencies(
				ctx, httpClient, url, leaf.TarFile, c.log, setTotal, onProgress, activate, c.fsDecodeDeps,
			)
		} else {
			err = importFSFromTarSourceWithDependencies(
				ctx, httpClient, url, leaf.TarFile, handle, c.log, setTotal, onProgress, activate, c.fsDecodeDeps,
			)
		}

		if err != nil {
			return fmt.Errorf("upload filesystem data for %s/%s: %w", namespace, diName, err)
		}

		if err := verifyPayloadHandle(ctx, handle); err != nil {
			return fmt.Errorf("verify filesystem payload for %s/%s before finalisation: %w",
				namespace, diName, err)
		}

		if err := postFinished(ctx, httpClient, url); err != nil {
			return fmt.Errorf("finalise upload for %s/%s: %w", namespace, diName, err)
		}

	case volumeModeBlock:
		ext := leaf.Ext

		var (
			totalSize int64
			err       error
		)

		if handle == nil {
			totalSize, err = resolveBlockPayloadSize(ctx, leaf, nil)
		} else {
			totalSize, err = resolveBlockPayloadSize(ctx, leaf, handle)
		}

		if err != nil {
			return err
		}

		blockURL, err := neturl.JoinPath(url, uploadBlockSubpath)
		if err != nil {
			return fmt.Errorf("build block upload URL: %w", err)
		}

		c.log.Info("uploading volume data",
			slog.String("namespace", namespace),
			slog.String("dataimport", diName),
			slog.Int64("bytes", totalSize))

		// totalSize is known up front — trusted from the archive's recorded measurement, or
		// else measured by resolveBlockPayloadSize without a full decode — and matches the
		// onProgress increments, so report it as the total before any bytes are sent.
		if setTotal != nil {
			setTotal(totalSize)
		}

		if handle == nil {
			err = putBlock(ctx, httpClient, blockURL, leaf.DataFile, ext, totalSize,
				c.log, onProgress, activate)
		} else {
			err = putBlockFromSource(ctx, httpClient, blockURL, leaf.DataFile, ext, totalSize,
				handle, c.log, onProgress, activate)
		}

		if err != nil {
			return fmt.Errorf("upload block data for %s/%s: %w", namespace, diName, err)
		}

		if err := verifyPayloadHandle(ctx, handle); err != nil {
			return fmt.Errorf("verify block payload for %s/%s before finalisation: %w",
				namespace, diName, err)
		}

		if err := postFinished(ctx, httpClient, url); err != nil {
			return fmt.Errorf("finalise upload for %s/%s: %w", namespace, diName, err)
		}

	default:
		return fmt.Errorf("data import %s/%s reports unsupported volumeMode %q", namespace, diName, volumeMode)
	}

	return nil
}

func verifyPayloadHandle(ctx context.Context, handle *archive.VerifiedHandle) error {
	if handle == nil {
		return nil
	}

	return pkgerrors.WithMessage(handle.Verify(ctx), "verify payload identity")
}

// uploadClient materializes one isolated authenticated transport stack that trusts
// the importer's status.ca. Its caller owns the result for exactly one DataImport
// upload lifecycle and closes its private idle HTTP/1.1 and HTTP/2 pools.
func (c *clusterVolumeImporter) uploadClient(caB64, rawURL string) (uploadHTTPClient, error) {
	ca, err := base64.StdEncoding.DecodeString(caB64)
	if err != nil {
		return nil, fmt.Errorf("decode DataImport status.ca: %w", err)
	}

	// Through Ingress, TLS terminates at ingress-nginx's own certificate, which never chains
	// to the importer pod's internal CA — endpoint-specific pinning is impossible there, so
	// publish=true trades it for a merged trust pool (below). Confined to that branch. Both
	// branches force server certificate verification on regardless of what the caller's
	// kubeconfig set for insecure-skip-tls-verify/tls-server-name — only the trust model
	// differs: publish EXTENDS trust (system roots + kubeconfig CA + status.ca merged into one
	// pool), non-publish REPLACES it (pinned exclusively to the importer pod's internal CA).
	if c.publish {
		if err := transport.ValidateHTTPSURL(rawURL); err != nil {
			return nil, fmt.Errorf("validate DataImport publish upload URL: %w", err)
		}
	}

	// status.ca is normally empty on the publish path (no internal CA to pin to there), so
	// identity pinning is skipped only in that case; it stays mandatory otherwise.
	if !c.publish || len(ca) > 0 {
		if err := transport.ValidateHTTPSIdentity(rawURL, ca); err != nil {
			return nil, fmt.Errorf("validate DataImport upload identity: %w", err)
		}
	}

	if c.newUploadClient != nil {
		return c.newUploadClient(ca, rawURL)
	}

	if c.sc == nil {
		return nil, errors.New("build DataImport upload HTTP client: no safe client")
	}

	sub := c.sc.Copy()
	sub.SetRequestTimeout(0)

	if c.publish {
		sub.SetTLSCAData(ca)
	}

	if !c.publish {
		if err := sub.SetTLSIdentityCAData(ca); err != nil {
			return nil, fmt.Errorf("configure DataImport upload TLS identity: %w", err)
		}
	}

	if err := sub.SetNetworkTimeouts(transport.NetworkTimeouts{
		Connect:        uploadConnectTimeout,
		TLSHandshake:   uploadTLSHandshakeTimeout,
		ResponseHeader: uploadResponseHeaderTimeout,
		WriteIdle:      uploadWriteIdleTimeout,
		ReadIdle:       uploadReadIdleTimeout,
		ResponseTotal:  uploadResponseTotalTimeout,
		ResponseBytes:  uploadResponseByteLimit,
	}); err != nil {
		return nil, fmt.Errorf("configure DataImport upload network timeouts: %w", err)
	}

	httpClient, err := sub.NewPersistentHTTPSClientForOrigin(rawURL)
	if err != nil {
		return nil, fmt.Errorf("build DataImport upload HTTP client: %w", err)
	}

	return httpClient, nil
}

// waitDataImportReady blocks until the DataImport reports Ready=True with a populated
// volumeMode and upload endpoint — status.url normally, or status.publicURL when c.publish
// is set (the controller never revokes Ready once granted, so a DataImport republished after
// becoming Ready can sit at Ready=True with an empty publicURL until the ingress catches up).
func (c *clusterVolumeImporter) waitDataImportReady(
	ctx context.Context,
	leaf PlannedNode,
	name, namespace string,
) (*unstructured.Unstructured, error) {
	deadline := time.Now().Add(c.wait)

	for {
		di, err := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
			func(requestCtx context.Context) (*unstructured.Unstructured, error) {
				return c.dyn.Resource(dataImportGVR).Namespace(namespace).
					Get(requestCtx, name, metav1.GetOptions{})
			})
		if err != nil {
			return nil, fmt.Errorf("get DataImport %s/%s: %w", namespace, name, err)
		}

		if err := validateDataImport(di, leaf); err != nil {
			return nil, fmt.Errorf("wait for DataImport %s/%s readiness: %w", namespace, name, err)
		}

		// A DataImport whose idle TTL elapses before the endpoint comes up never becomes
		// Ready; surface that terminal state instead of waiting out the whole timeout.
		if conditionFalseWithReason(di, conditionReady, reasonExpired) {
			return nil, fmt.Errorf("data import %s/%s expired before becoming Ready (idle TTL elapsed); increase --ttl or retry", namespace, name)
		}

		url := c.uploadBaseURL(di)
		volumeMode, _, _ := unstructured.NestedString(di.Object, "status", "volumeMode")

		if conditionTrue(di, conditionReady) && url != "" && volumeMode != "" {
			return di, nil
		}

		if time.Now().After(deadline) {
			if c.publish && url == "" {
				return nil, fmt.Errorf(
					"timeout waiting for DataImport %s/%s to become Ready: status.publicURL is still empty; "+
						"the storage-foundation ingress may not be configured, or retry with --publish=false from inside the cluster",
					namespace, name,
				)
			}

			return nil, fmt.Errorf("timeout waiting for DataImport %s/%s to become Ready", namespace, name)
		}

		if !sleepCtx(ctx, c.poll) {
			return nil, ctx.Err()
		}
	}
}

// dataImportCompleted reports whether the named DataImport already produced its durable
// artifact (Completed=True with a populated status.data.artifactRef). A missing object is not
// an error: it simply means "not completed".
func (c *clusterVolumeImporter) dataImportCompleted(
	ctx context.Context,
	leaf PlannedNode,
	name, namespace string,
) (bool, error) {
	di, err := runControlRequest(ctx, c.requestTimeout, c.newRequestContext,
		func(requestCtx context.Context) (*unstructured.Unstructured, error) {
			return c.dyn.Resource(dataImportGVR).Namespace(namespace).
				Get(requestCtx, name, metav1.GetOptions{})
		})
	if err != nil {
		if kubeerrors.IsNotFound(err) {
			return false, nil
		}

		return false, fmt.Errorf("get DataImport %s/%s: %w", namespace, name, err)
	}

	if err := validateDataImport(di, leaf); err != nil {
		return false, fmt.Errorf("validate DataImport %s/%s completion identity: %w", namespace, name, err)
	}

	_, hasArtifact, _ := unstructured.NestedMap(di.Object, "status", "data", "artifactRef")

	return conditionTrue(di, conditionCompleted) && hasArtifact, nil
}

// waitDataImportCompleted blocks until the DataImport produces its durable artifact
// (Completed=True with a populated status.data.artifactRef).
func (c *clusterVolumeImporter) waitDataImportCompleted(
	ctx context.Context,
	leaf PlannedNode,
	name, namespace string,
) error {
	deadline := time.Now().Add(c.wait)

	for {
		done, err := c.dataImportCompleted(ctx, leaf, name, namespace)
		if err != nil {
			return err
		}

		if done {
			c.log.Info("volume data import completed", slog.String("namespace", namespace), slog.String("name", name))

			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for DataImport %s/%s to complete", namespace, name)
		}

		if !sleepCtx(ctx, c.poll) {
			return ctx.Err()
		}
	}
}

// httpDoer is the minimal HTTP surface putBlock/postFinished need.
type httpDoer interface {
	HTTPDo(req *http.Request) (*http.Response, error)
}

type uploadHTTPClient interface {
	httpDoer
	CloseIdleConnections()
}

type requestBodyRange struct {
	start int64
	end   int64
}

type requestBodyReport struct {
	bodyRange requestBodyRange
	expected  int64
	consumed  int64
	readErr   error
	closeErr  error
	closed    bool

	// sourceEndedShort records that the body's own reader ended — cleanly or
	// with an error — before it had produced the declared number of bytes.
	//
	// It separates the two failures that otherwise look identical from the
	// outside, both surfacing as a round trip that did not complete having
	// consumed fewer bytes than declared: a link that broke mid-request, and a
	// local source that ran out. A transport that gives up simply stops ASKING
	// the body for bytes and leaves no mark on it; a source that ends says so,
	// and this is that mark.
	//
	// Telling the two apart matters twice over. An upload asks the importer
	// where it stands only when the TRANSPORT is what failed — asking is
	// pointless when this client is the one that could not deliver — and only a
	// body that ran dry earns the compressed path's "the archive's declared
	// size may not match its content" diagnosis, which on a broken link would
	// be a plain falsehood pointing the next reader at the wrong thing.
	sourceEndedShort bool
}

func (r requestBodyReport) lifecycleError() error {
	return errors.Join(r.readErr, r.closeErr)
}

func (r requestBodyReport) validateExact() error {
	var validationErr error

	rangeSize := r.bodyRange.end - r.bodyRange.start
	if r.bodyRange.start < 0 || rangeSize < 0 || rangeSize != r.expected {
		validationErr = fmt.Errorf(
			"request body range [%d,%d) has size %d, want declared size %d",
			r.bodyRange.start,
			r.bodyRange.end,
			rangeSize,
			r.expected,
		)
	}

	if r.consumed != r.expected {
		validationErr = errors.Join(
			validationErr,
			fmt.Errorf(
				"request body range [%d,%d) consumed %d bytes, want exactly %d",
				r.bodyRange.start,
				r.bodyRange.end,
				r.consumed,
				r.expected,
			),
		)
	}

	if !r.closed {
		validationErr = errors.Join(validationErr, errors.New("request body did not close"))
	}

	return errors.Join(validationErr, r.lifecycleError())
}

type attestedRequestBody struct {
	mu               sync.Mutex
	body             io.ReadCloser
	bodyRange        requestBodyRange
	expected         int64
	consumed         int64
	readErr          error
	closeErr         error
	closed           bool
	sourceEndedShort bool
	closeOnce        sync.Once
	done             chan struct{}
}

func newAttestedRequestBody(body io.ReadCloser, bodyRange requestBodyRange, expected int64) *attestedRequestBody {
	return &attestedRequestBody{
		body:      body,
		bodyRange: bodyRange,
		expected:  expected,
		done:      make(chan struct{}),
	}
}

func (b *attestedRequestBody) Read(p []byte) (int, error) {
	b.mu.Lock()

	if b.closed {
		b.mu.Unlock()

		return 0, http.ErrBodyReadAfterClose
	}

	count, err := b.body.Read(p)
	if count < 0 || count > len(p) {
		readerErr := fmt.Errorf("request body reader returned invalid byte count %d for buffer length %d", count, len(p))
		b.readErr = errors.Join(b.readErr, readerErr)
		b.mu.Unlock()

		return 0, readerErr
	}

	if count > 0 {
		b.consumed += int64(count)

		if b.consumed > b.expected {
			b.readErr = errors.Join(
				b.readErr,
				fmt.Errorf("request body consumed %d bytes, exceeding declared size %d", b.consumed, b.expected),
			)
		}
	}

	// An end of input — clean or not — reached before the declared size is the
	// body itself saying it has no more, which is what separates a source that
	// ran out from a transport that stopped asking. Recorded for both shapes:
	// io.LimitReader ends a dry stream with io.EOF, while terminalProofReader
	// ends one with io.ErrNoProgress.
	if err != nil && b.consumed < b.expected {
		b.sourceEndedShort = true
	}

	if err != nil && !errors.Is(err, io.EOF) {
		b.readErr = errors.Join(b.readErr, err)
	}

	b.mu.Unlock()

	return count, err
}

func (b *attestedRequestBody) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		defer b.mu.Unlock()

		b.closeErr = b.body.Close()
		b.closed = true
		close(b.done)
	})

	b.mu.Lock()
	defer b.mu.Unlock()

	return b.closeErr
}

// NetworkStall records the persistent transport's progress-idle cause and
// closes the body so asynchronous body-completion attestation cannot outlive
// the watchdog that canceled the request.
func (b *attestedRequestBody) NetworkStall(err error) {
	b.mu.Lock()
	b.readErr = errors.Join(b.readErr, err)
	b.mu.Unlock()

	_ = b.Close()
}

func (b *attestedRequestBody) wait(ctx context.Context) (requestBodyReport, error) {
	select {
	case <-b.done:
		return b.report(), nil
	default:
	}

	select {
	case <-b.done:
		return b.report(), nil
	case <-ctx.Done():
		closeErr := b.Close()

		return b.report(), errors.Join(ctx.Err(), closeErr)
	}
}

func (b *attestedRequestBody) report() requestBodyReport {
	b.mu.Lock()
	defer b.mu.Unlock()

	report := requestBodyReport{
		bodyRange:        b.bodyRange,
		expected:         b.expected,
		consumed:         b.consumed,
		readErr:          b.readErr,
		closeErr:         b.closeErr,
		closed:           b.closed,
		sourceEndedShort: b.sourceEndedShort,
	}

	return report
}

func doAttestedRequest(
	client httpDoer,
	req *http.Request,
	bodyRange requestBodyRange,
) (*http.Response, requestBodyReport, error) {
	if req.ContentLength <= 0 {
		resp, err := client.HTTPDo(req)
		responseErr := drainAndCloseResponseBody(resp)
		report := requestBodyReport{
			bodyRange: bodyRange,
			expected:  req.ContentLength,
			closed:    true,
		}

		// A request with no body has no source that could have run dry, so
		// every failure of this round trip is the transport's.
		return resp, report, markUploadTransportFailure(errors.Join(err, responseErr), false)
	}

	if req.Body == nil || req.Body == http.NoBody {
		return nil, requestBodyReport{}, fmt.Errorf(
			"request range [%d,%d) declares %d body bytes but has no body",
			bodyRange.start,
			bodyRange.end,
			req.ContentLength,
		)
	}

	body := newAttestedRequestBody(req.Body, bodyRange, req.ContentLength)
	req.Body = body
	req.GetBody = nil

	resp, requestErr := client.HTTPDo(req)
	responseErr := drainAndCloseResponseBody(resp)
	report, waitErr := body.wait(req.Context())

	roundTripErr := markUploadTransportFailure(
		errors.Join(requestErr, responseErr), report.sourceEndedShort)

	return resp, report, errors.Join(roundTripErr, waitErr, report.lifecycleError())
}

// markUploadTransportFailure labels a failed round trip as the transport's,
// which is what licenses the caller to ask the importer where it stands (see
// errUploadTransportFailure). sourceEndedShort withholds the label: a request
// this client could not feed says nothing about the link, and the importer has
// nothing to add about it.
func markUploadTransportFailure(err error, sourceEndedShort bool) error {
	if err == nil || sourceEndedShort {
		return err
	}

	return fmt.Errorf("%w: %w", errUploadTransportFailure, err)
}

func drainAndCloseResponseBody(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}

	_, drainErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	resp.Body = http.NoBody

	return errors.Join(drainErr, closeErr)
}

// ErrRawBlockSizeMismatch is returned by resolveBlockPayloadSize when a raw (codec none)
// data.bin's on-disk size disagrees with the archive's recorded StoredSizeBytes — for raw
// payloads the two are definitionally equal, so any mismatch means a corrupted archive.
// Checked before any HEAD/PUT. Never fires for an archive older than
// SnapshotFormatVersionPayloadSizes (nothing recorded to cross-check).
var ErrRawBlockSizeMismatch = errors.New("raw block size mismatch")

var errFailedBlockDecoderClose = errors.New("failed to close block decoder")

// resolveBlockPayloadSize determines a block leaf's exact upload size (totalSize).
//
// For a non-raw codec on a current-format archive (FormatVersion >= SnapshotFormatVersionPayloadSizes
// and PayloadRawSizeBytes > 0), it trusts the recorded measurement outright rather than
// re-decoding a possibly-huge file. A zero or legacy value always falls back to measuring
// (cheap header read for zstd, full decode otherwise).
//
// A raw (ext == "") payload is always measured — its on-disk length IS its decoded length,
// a cheap Seek — which also lets a current-format archive cross-check StoredSizeBytes
// (see ErrRawBlockSizeMismatch).
//
// source is the leaf's already-open reader when the caller holds one; nil means
// resolveBlockPayloadSize opens leaf.DataFile itself.
func resolveBlockPayloadSize(ctx context.Context, leaf PlannedNode, source io.ReadSeeker) (int64, error) {
	if leaf.Ext != "" && leaf.FormatVersion >= archive.SnapshotFormatVersionPayloadSizes && leaf.PayloadRawSizeBytes > 0 {
		return leaf.PayloadRawSizeBytes, nil
	}

	if source != nil {
		return measureBlockPayloadSize(ctx, leaf, source)
	}

	file, err := os.Open(leaf.DataFile)
	if err != nil {
		return 0, fmt.Errorf("open volume data %s: %w", leaf.DataFile, err)
	}

	size, measureErr := measureBlockPayloadSize(ctx, leaf, file)
	closeErr := file.Close()

	if err := errors.Join(measureErr, closeErr); err != nil {
		return 0, err
	}

	return size, nil
}

// measureBlockPayloadSize measures leaf's block payload size from an already-open source.
// For ext == "" it also cross-checks the result against StoredSizeBytes, but only when that
// value is strictly positive — zero is ambiguous between "empty" and "never recorded".
func measureBlockPayloadSize(ctx context.Context, leaf PlannedNode, source io.ReadSeeker) (int64, error) {
	size, err := compress.DecodedSize(ctx, leaf.Ext, source)
	if err != nil {
		return 0, fmt.Errorf("determine block payload size for %s: %w", leaf.DataFile, err)
	}

	if leaf.Ext == "" && leaf.FormatVersion >= archive.SnapshotFormatVersionPayloadSizes &&
		leaf.PayloadStoredSizeBytes > 0 && size != leaf.PayloadStoredSizeBytes {
		return 0, fmt.Errorf("%s: on-disk size %d does not match archive-recorded size %d: %w",
			leaf.DataFile, size, leaf.PayloadStoredSizeBytes, ErrRawBlockSizeMismatch)
	}

	return size, nil
}

type blockArchiveSource interface {
	io.Reader
	io.ReaderAt
	io.Seeker
}

type authenticatedReadResetter interface {
	ResetAuthenticatedRead()
}

func resetAuthenticatedRead(source any) {
	if resetter, ok := source.(authenticatedReadResetter); ok {
		resetter.ResetAuthenticatedRead()
	}
}

// putBlock streams the block-volume payload at dataFile to the importer's block
// endpoint, honouring the server-reported X-Next-Offset for resumable progress, and
// surviving a broken connection by continuing from the offset the importer confirms (see
// blockUploadTransfer). ext selects the decode codec via compress.NewReader ("" for
// raw/no codec, matching Codec.Ext); totalSize is the volume's exact decompressed byte
// count (see resolveBlockPayloadSize). onProgress, when non-nil, is called as validated
// server offsets make raw bytes known durable, including the initial HEAD prefix.
// activate, when non-nil, is called at the start of every real transfer iteration (never
// when offset==totalSize short-circuits before any PUT is attempted), so the caller's
// progress stream is activated only on a genuine transfer.
func putBlock(ctx context.Context, httpClient httpDoer, url, dataFile, ext string, totalSize int64, log *slog.Logger, onProgress func(int), activate func()) error {
	if err := validateBlockOffset(0, totalSize); err != nil {
		return fmt.Errorf("invalid block upload size %d: %w", totalSize, err)
	}

	offset, err := headBlockOffset(ctx, httpClient, url, totalSize)
	if err != nil {
		return err
	}

	progress := blockUploadProgress{onProgress: onProgress}
	progress.creditTo(offset)

	if offset == totalSize && ext == "" {
		return nil
	}

	file, err := os.Open(dataFile)
	if err != nil {
		return fmt.Errorf("open volume data %s: %w", dataFile, err)
	}

	transfer := newBlockUploadTransfer(httpClient, url, dataFile, ext, totalSize, offset,
		file, log, &progress, activate)

	uploadErr := transfer.run(ctx)

	closeErr := file.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close volume data %s: %w", dataFile, closeErr)
	}

	return errors.Join(uploadErr, closeErr)
}

func putBlockFromSource(ctx context.Context, httpClient httpDoer, url, dataFile, ext string, totalSize int64, source blockArchiveSource, log *slog.Logger, onProgress func(int), activate func()) error {
	if err := validateBlockOffset(0, totalSize); err != nil {
		return fmt.Errorf("invalid block upload size %d: %w", totalSize, err)
	}

	// Resume from the importer's recorded write offset: a reused (non-expired) DataImport
	// may already hold a partial upload, and the block handler rejects a PUT whose X-Offset
	// disagrees with its current offset (HTTP 409), so restarting at 0 would never converge.
	offset, err := headBlockOffset(ctx, httpClient, url, totalSize)
	if err != nil {
		return err
	}

	progress := blockUploadProgress{onProgress: onProgress}
	progress.creditTo(offset)

	return newBlockUploadTransfer(httpClient, url, dataFile, ext, totalSize, offset,
		source, log, &progress, activate).run(ctx)
}

// newBlockUploadTransfer builds the retryable transfer both block entry points
// run, with the production payload limit and decode dependencies.
func newBlockUploadTransfer(
	httpClient httpDoer,
	url, dataFile, ext string,
	totalSize, offset int64,
	source blockArchiveSource,
	log *slog.Logger,
	progress *blockUploadProgress,
	activate func(),
) *blockUploadTransfer {
	return &blockUploadTransfer{
		httpClient:   httpClient,
		url:          url,
		dataFile:     dataFile,
		ext:          ext,
		totalSize:    totalSize,
		payloadLimit: blockPutPayloadLimit,
		source:       source,
		log:          log,
		progress:     progress,
		activate:     activate,
		deps:         defaultBlockDecodeDependencies(),
		offset:       offset,
	}
}

// putBlockFromOffset is ONE attempt of a block upload from offset: it sends
// bounded PUTs until the importer holds the whole volume and stops at the first
// failure, returning the offset the importer last confirmed. It never retries
// internally — the retry seam is blockUploadTransfer.attempt.
//
// Returning the confirmed offset on the failure path is what makes a retry
// resume rather than restart, and the value is never this client's own count of
// bytes pushed: every assignment to it inside the two loops below comes from a
// header the importer sent and doBlockChunk validated.
//
// At offset == totalSize there is nothing left to send, and what remains is to
// prove the archive's declared size against its actual decoded content — the
// under-count check the compressed loops run after their last chunk. Reaching
// this branch is ordinary, not exceptional: a resumed run whose importer is
// already full lands here, and so does the attempt after a break whose last PUT
// turned out to have arrived.
func putBlockFromOffset(
	ctx context.Context,
	httpClient httpDoer,
	url, dataFile, ext string,
	totalSize, offset, payloadLimit int64,
	source blockArchiveSource,
	log *slog.Logger,
	progress *blockUploadProgress,
	activate func(),
	deps blockDecodeDependencies,
) (int64, error) {
	if offset == totalSize {
		switch ext {
		case ".zst":
			return offset, validateZstdBlockGeometry(ctx, source, dataFile, totalSize, offset)
		case "":
			return offset, nil
		default:
			return offset, verifyCompressedBlockSizeFromSource(ctx, source, dataFile, ext, totalSize)
		}
	}

	if ext == "" {
		return putBlockRawWithPayloadLimit(
			ctx, httpClient, url, source, offset, totalSize, payloadLimit, progress, activate)
	}

	return putBlockCompressedWithDependencies(
		ctx, httpClient, url, source, dataFile, ext, offset, totalSize, payloadLimit,
		log, progress, activate, deps)
}

type blockUploadProgress struct {
	onProgress func(int)
	credited   int64
}

func (p *blockUploadProgress) creditTo(offset int64) {
	if offset <= p.credited {
		return
	}

	if p.onProgress != nil {
		p.onProgress(int(offset - p.credited))
	}

	p.credited = offset
}

type blockConflictTracker struct {
	offsets       [maxConsecutiveBlockConflicts + 1]int64
	count         int
	total         int
	highWater     int64
	replayedBytes int64
}

func newBlockConflictTracker(offset int64) blockConflictTracker {
	return blockConflictTracker{highWater: offset}
}

func (t *blockConflictTracker) observeConflict(from, to int64) error {
	if t.total == maxBlockConflictReplays {
		return fmt.Errorf(
			"%w: too many block upload conflict replays (%d); latest transition from %d to %d",
			errConflictBudgetExhausted,
			maxBlockConflictReplays,
			from,
			to,
		)
	}

	replayBytes := max(t.highWater-to, 0)
	if replayBytes > maxBlockReplayBytes-t.replayedBytes {
		return fmt.Errorf(
			"%w: block upload replay budget exceeded (%d bytes); latest transition from %d to %d would replay %d bytes",
			errConflictBudgetExhausted,
			maxBlockReplayBytes,
			from,
			to,
			replayBytes,
		)
	}

	if to > t.highWater {
		t.highWater = to
		t.reset()
	}

	if t.count == 0 {
		t.offsets[0] = from
		t.count = 1
	}

	for _, offset := range t.offsets[:t.count] {
		if offset == to {
			return fmt.Errorf("%w: server-directed block upload offset loop from %d to %d",
				errConflictBudgetExhausted, from, to)
		}
	}

	if t.count == len(t.offsets) {
		return fmt.Errorf("%w: too many consecutive block upload conflicts (%d)",
			errConflictBudgetExhausted, maxConsecutiveBlockConflicts)
	}

	t.offsets[t.count] = to
	t.count++
	t.total++
	t.replayedBytes += replayBytes

	return nil
}

func (t *blockConflictTracker) observeSuccess(to int64) {
	if to <= t.highWater {
		return
	}

	t.highWater = to
	t.reset()
}

func (t *blockConflictTracker) reset() {
	t.count = 0
}

// putBlockRawWithPayloadLimit streams an uncompressed data.bin file starting at offset.
// Every request gets a fresh SectionReader limited to the client cap, so neither nginx's
// 64m ingress limit nor a server-directed reposition can make one PUT body unbounded.
//
// That per-request SectionReader is also the whole of this path's repositioning: a request
// at any offset, first or hundredth, retried or not, is built the same way from the source's
// own coordinates. There is no stream position to rewind, which is why a break costs this
// path nothing beyond the chunk it interrupted — unlike the compressed loop below.
func putBlockRawWithPayloadLimit(
	ctx context.Context,
	httpClient httpDoer,
	url string,
	source io.ReaderAt,
	offset, totalSize, payloadLimit int64,
	progress *blockUploadProgress,
	activate func(),
) (int64, error) {
	conflicts := newBlockConflictTracker(offset)

	for offset < totalSize {
		if activate != nil {
			activate()
		}

		requestEnd := offset + min(payloadLimit, totalSize-offset)

		resetAuthenticatedRead(source)

		section := io.NewSectionReader(source, offset, requestEnd-offset)

		req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, io.NopCloser(section))
		if err != nil {
			return offset, fmt.Errorf("build block upload request: %w", err)
		}

		req.ContentLength = requestEnd - offset
		req.Header.Set("X-Content-Length", strconv.FormatInt(totalSize, 10))
		req.Header.Set("X-Offset", strconv.FormatInt(offset, 10))
		req.Header.Set("X-Attribute-Permissions", blockAttrPermissions)
		req.Header.Set("X-Attribute-Uid", blockAttrUID)
		req.Header.Set("X-Attribute-Gid", blockAttrGID)

		next, reposition, err := doBlockChunk(httpClient, req, offset, requestEnd, totalSize)
		if err != nil {
			return offset, err
		}

		if reposition {
			if err := conflicts.observeConflict(offset, next); err != nil {
				return offset, err
			}
		} else {
			conflicts.observeSuccess(next)
		}

		progress.creditTo(next)
		offset = next
	}

	return offset, nil
}

func putBlockCompressedWithPayloadLimit(
	ctx context.Context,
	httpClient httpDoer,
	url string,
	source io.ReadSeeker,
	dataFile, ext string,
	offset, totalSize, payloadLimit int64,
	log *slog.Logger,
	progress *blockUploadProgress,
	activate func(),
) (int64, error) {
	return putBlockCompressedWithDependencies(
		ctx,
		httpClient,
		url,
		source,
		dataFile,
		ext,
		offset,
		totalSize,
		payloadLimit,
		log,
		progress,
		activate,
		defaultBlockDecodeDependencies(),
	)
}

// putBlockCompressedWithDependencies streams a compressed data.bin.<ext> file starting at
// offset, decoding it on the fly via compress.NewReader instead of decompressing it into a
// temporary file first — the whole point of this path is to keep peak disk usage at one
// copy (the compressed archive) instead of two.
//
// DECODE STRATEGY has three cases (see resolveBlockDecodeReader):
//
//  1. zstd: walk mandatory Frame_Content_Size metadata for every upload, seek to
//     the compressed boundary preceding offset, then decode and discard only the
//     intra-frame raw prefix. At offset zero the walk is still required so a
//     content-size-less stream cannot bypass geometry validation on a fresh upload.
//  2. gzip/lz4 at offset zero: open a fresh decoder from the start.
//  3. gzip/lz4 at a resumed offset: reset the source to byte zero and discard offset
//     decoded bytes. These compatibility codecs retain the O(offset) path.
//     The "none" codec never reaches this function; putBlockFromOffset routes it to
//     putBlockRawWithPayloadLimit.
//
// WHAT A BREAK COSTS HERE, said out loud because it is the one place in this package where
// resuming is not free. The request bodies come off ONE forward-decoding stream, so a
// stream that has already been read past the offset the importer confirms cannot serve the
// next request — its next bytes are the wrong bytes, and they would be sent under the right
// offset with the right length and no error anywhere. The stream is therefore never carried
// across a reposition: it is closed and rebuilt from the archive's start by
// openBlockDecodeReaderAt, which is the ONLY way this function ever obtains a decoder — on
// entry, after a server-directed 409, and, since a retry re-enters this function from
// blockUploadTransfer.attempt, after a break as well. For a codec without random access
// that rebuild re-reads the archive from the beginning, so the cost of one break grows with
// how far the transfer had got.
func putBlockCompressedWithDependencies(
	ctx context.Context,
	httpClient httpDoer,
	url string,
	source io.ReadSeeker,
	dataFile, ext string,
	offset, totalSize, payloadLimit int64,
	log *slog.Logger,
	progress *blockUploadProgress,
	activate func(),
	deps blockDecodeDependencies,
) (int64, error) {
	decodeReader, err := openBlockDecodeReaderAt(ctx, source, dataFile, ext, offset, totalSize, log, deps)
	if err != nil {
		return offset, err
	}

	defer func() {
		if decodeReader != nil {
			_ = decodeReader.Close()
		}
	}()

	conflicts := newBlockConflictTracker(offset)

	for offset < totalSize {
		if activate != nil {
			activate()
		}

		requestEnd := offset + min(payloadLimit, totalSize-offset)
		requestSize := requestEnd - offset
		bodyReader := boundedUploadReader(
			decodeReader,
			requestSize,
			totalSize,
			ext == ".zst" && requestEnd == totalSize,
		)

		req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, io.NopCloser(bodyReader))
		if err != nil {
			return offset, fmt.Errorf("build block upload request: %w", err)
		}

		// net/http only auto-detects Content-Length for *bytes.Buffer/*bytes.Reader/
		// *strings.Reader bodies; an io.LimitReader-wrapped decode stream needs it set
		// explicitly, or the request silently falls back to chunked transfer encoding.
		// Setting it also gives us the "too-large declared size" safety net for free: if
		// the decode stream runs dry before delivering requestSize bytes, net/http's transport
		// refuses to send a body shorter than its declared Content-Length and doBlockChunk
		// returns that error instead of silently truncating the request.
		req.ContentLength = requestSize

		req.Header.Set("X-Content-Length", strconv.FormatInt(totalSize, 10))
		req.Header.Set("X-Offset", strconv.FormatInt(offset, 10))
		req.Header.Set("X-Attribute-Permissions", blockAttrPermissions)
		req.Header.Set("X-Attribute-Uid", blockAttrUID)
		req.Header.Set("X-Attribute-Gid", blockAttrGID)

		next, reposition, err := doBlockChunk(httpClient, req, offset, requestEnd, totalSize)
		if err != nil {
			return offset, wrapCompressedBlockChunkError(dataFile, totalSize, err)
		}

		if reposition {
			if err := conflicts.observeConflict(offset, next); err != nil {
				return offset, err
			}
		} else {
			conflicts.observeSuccess(next)
		}

		progress.creditTo(next)

		if reposition {
			if closeErr := decodeReader.Close(); closeErr != nil {
				return offset, fmt.Errorf("%w for %s before repositioning to offset %d: %w",
					errFailedBlockDecoderClose, dataFile, next, closeErr)
			}

			decodeReader = nil
			offset = next

			if offset == totalSize {
				break
			}

			decodeReader, err = openBlockDecodeReaderAt(ctx, source, dataFile, ext, offset, totalSize, log, deps)
			if err != nil {
				return offset, fmt.Errorf("reposition block decoder for %s to offset %d: %w", dataFile, offset, err)
			}

			continue
		}

		offset = next
	}

	if ext == ".zst" {
		if decodeReader == nil {
			return offset, validateZstdBlockGeometry(ctx, source, dataFile, totalSize, offset)
		}

		var probe [1]byte

		n, readErr := decodeReader.Read(probe[:])
		if n > 0 {
			return offset, fmt.Errorf("%s: declared size %d bytes is smaller than the archive's actual decompressed content "+
				"(extra bytes found after the declared total); the archive may be corrupt or was built by a mismatched d8 version",
				dataFile, totalSize)
		}

		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return offset, fmt.Errorf("verifying end of archive %s after upload: %w", dataFile, readErr)
		}

		return offset, nil
	}

	// Safety net: totalSize came from the archive's captured metadata (leaf.Size), never
	// from decoding, so verify it wasn't an UNDER-count. If the decode stream still has
	// bytes left after every declared byte was sent, the archive is corrupt or was built
	// by a mismatched version — fail loudly instead of silently truncating the transfer
	// and reporting success (an under-count would otherwise write a truncated device and
	// still exit clean).
	var probe [1]byte

	if decodeReader == nil {
		return offset, verifyCompressedBlockSizeFromSource(ctx, source, dataFile, ext, totalSize)
	}

	n, rerr := decodeReader.Read(probe[:])
	if n > 0 {
		return offset, fmt.Errorf("%s: declared size %d bytes is smaller than the archive's actual decompressed content "+
			"(extra bytes found after the declared total); the archive may be corrupt or was built by a mismatched d8 version", dataFile, totalSize)
	}

	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return offset, fmt.Errorf("verifying end of archive %s after upload: %w", dataFile, rerr)
	}

	return offset, nil
}

// openBlockDecodeReaderAt rewinds source and builds a decode stream positioned at offset.
//
// It is the ONE way putBlockCompressedWithDependencies obtains a decoder, and keeping it
// that way is what makes resuming safe: every decoder that path uses is built from the
// archive's start for a named offset, so a stream can never be carried past the offset the
// importer confirmed. The three occasions are the first request of an attempt, a
// server-directed reposition, and — because a retry re-enters that function — an attempt
// following a break.
func openBlockDecodeReaderAt(
	ctx context.Context,
	source io.ReadSeeker,
	dataFile, ext string,
	offset, totalSize int64,
	log *slog.Logger,
	deps blockDecodeDependencies,
) (io.ReadCloser, error) {
	if _, err := source.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewind compressed block %s: %w", dataFile, err)
	}

	decodeReader, _, err := resolveBlockDecodeReaderWith(ctx, source, dataFile, ext, offset, totalSize, log, deps)
	if err != nil {
		return nil, err
	}

	return decodeReader, nil
}

// wrapCompressedBlockChunkError explains a failed compressed-block PUT, and explains it
// only where the explanation is true.
//
// A request body drawn from a decode stream can end early, and when it does net/http
// refuses to send fewer bytes than the declared Content-Length — so an archive whose
// recorded size overstates its content surfaces here rather than as a silently truncated
// device, and the reader deserves to be told that. A broken link surfaces here too, and
// telling that reader the same thing would send them to audit an archive that is fine.
// The two are separated by requestBodyReport.sourceEndedShort, carried out to here by
// errUploadTransportFailure.
func wrapCompressedBlockChunkError(dataFile string, totalSize int64, err error) error {
	if errors.Is(err, errUploadTransportFailure) || errors.Is(err, errConflictOffsetUnknown) {
		return err
	}

	return fmt.Errorf("%s: declared size %d bytes may not match the archive's actual decompressed content: %w",
		dataFile, totalSize, err)
}

type terminalProofReader struct {
	reader    io.Reader
	remaining int64
	totalSize int64
}

func boundedUploadReader(reader io.Reader, size, totalSize int64, terminalProof bool) io.Reader {
	if terminalProof {
		return &terminalProofReader{
			reader:    reader,
			remaining: size,
			totalSize: totalSize,
		}
	}

	return io.LimitReader(reader, size)
}

func (r *terminalProofReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	if r.remaining <= 0 {
		return r.reader.Read(p)
	}

	if r.remaining > 1 {
		readSize := min(int64(len(p)), r.remaining-1)
		n, err := r.reader.Read(p[:readSize])
		r.remaining -= int64(n)

		return n, err
	}

	var last [1]byte

	n, err := r.reader.Read(last[:])
	if n != 1 {
		if err == nil {
			err = io.ErrNoProgress
		}

		return 0, err
	}

	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}

	if err == nil {
		var probe [1]byte

		probeN, probeErr := r.reader.Read(probe[:])
		switch {
		case probeN > 0:
			return 0, fmt.Errorf("decoded stream exceeds declared size %d", r.totalSize)
		case errors.Is(probeErr, io.EOF):
		case probeErr != nil:
			return 0, probeErr
		default:
			return 0, io.ErrNoProgress
		}
	}

	p[0] = last[0]
	r.remaining = 0

	return 1, nil
}

func verifyCompressedBlockSizeFromSource(ctx context.Context, source io.ReadSeeker, dataFile, ext string, totalSize int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	resetAuthenticatedRead(source)

	if _, err := source.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind compressed block %s for decoded-size verification: %w", dataFile, err)
	}

	if ext == ".zst" {
		decodedSize, proofErr := compress.ZstdDecodedSize(source)
		if proofErr != nil {
			return wrapCompressedBlockProofError(dataFile, proofErr)
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if err := validateCompressedBlockSize(dataFile, decodedSize, totalSize); err != nil {
			return err
		}

		// Frame_Content_Size is only a bounded size preflight. A zstd decoder can
		// emit exactly that many bytes and report payload/checksum corruption only
		// on its terminal read, so finalisation requires a fresh authenticated
		// decoding pass through EOF.
		resetAuthenticatedRead(source)

		if _, err := source.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("rewind compressed block %s for payload verification: %w", dataFile, err)
		}
	}

	decodeReader, err := compress.NewReader(ext, source)
	if err != nil {
		return fmt.Errorf("open decompressor for %s size verification: %w", dataFile, err)
	}

	decodedSize, proofErr := countDecodedBlock(ctx, decodeReader, totalSize)
	decodeCloseErr := decodeReader.Close()

	if proofErr != nil || decodeCloseErr != nil {
		return errors.Join(
			wrapCompressedBlockProofError(dataFile, proofErr),
			wrapCompressedBlockDecoderCloseError(dataFile, decodeCloseErr),
		)
	}

	return validateCompressedBlockSize(dataFile, decodedSize, totalSize)
}

func countDecodedBlock(ctx context.Context, reader io.Reader, totalSize int64) (int64, error) {
	if totalSize < 0 {
		return 0, fmt.Errorf("negative expected decoded size %d", totalSize)
	}

	buf := make([]byte, blockDiscardBufferSize)

	var decodedSize int64

	for {
		if err := ctx.Err(); err != nil {
			return decodedSize, err
		}

		readBuf := buf
		if decodedSize == totalSize {
			readBuf = readBuf[:1]
		} else if remaining := totalSize - decodedSize; remaining < int64(len(readBuf)) {
			readBuf = readBuf[:remaining+1]
		}

		n, err := reader.Read(readBuf)
		decodedSize += int64(n)

		if decodedSize > totalSize {
			return decodedSize, nil
		}

		if errors.Is(err, io.EOF) {
			return decodedSize, nil
		}

		if err != nil {
			return decodedSize, fmt.Errorf("decode compressed block: %w", err)
		}

		if n == 0 {
			return decodedSize, io.ErrNoProgress
		}
	}
}

func validateCompressedBlockSize(dataFile string, decodedSize, totalSize int64) error {
	if decodedSize != totalSize {
		return fmt.Errorf("%s: declared size %d bytes does not match verified decoded size %d", dataFile, totalSize, decodedSize)
	}

	return nil
}

func wrapCompressedBlockProofError(dataFile string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("verify decoded size of %s: %w", dataFile, err)
}

func wrapCompressedBlockDecoderCloseError(dataFile string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("close decompressor after verifying %s: %w", dataFile, err)
}

type blockDecodeDependencies struct {
	locateZstdRawOffset func(context.Context, io.ReadSeeker, int64) (compress.ZstdRawOffset, error)
	newReader           func(string, io.Reader) (io.ReadCloser, error)
}

func defaultBlockDecodeDependencies() blockDecodeDependencies {
	return blockDecodeDependencies{
		locateZstdRawOffset: compress.LocateZstdRawOffset,
		newReader:           compress.NewReader,
	}
}

// resolveBlockDecodeReader returns a decode reader positioned at the requested
// decompressed offset. Zstd always validates the complete mandatory content-size
// geometry before opening its decoder. The discarded count is zero for a fresh
// or frame-aligned zstd upload, less than the containing frame for an unaligned
// zstd resume, and offset for the byte-zero gzip/lz4 fallback.
func resolveBlockDecodeReader(
	ctx context.Context,
	f io.ReadSeeker,
	dataFile, ext string,
	offset, totalSize int64,
	log *slog.Logger,
) (io.ReadCloser, int64, error) {
	return resolveBlockDecodeReaderWith(
		ctx, f, dataFile, ext, offset, totalSize, log, defaultBlockDecodeDependencies(),
	)
}

func resolveBlockDecodeReaderWith(
	ctx context.Context,
	f io.ReadSeeker,
	dataFile, ext string,
	offset, totalSize int64,
	log *slog.Logger,
	deps blockDecodeDependencies,
) (io.ReadCloser, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	if ext == ".zst" {
		return resolveZstdFrameDecodeReader(ctx, f, dataFile, offset, totalSize, deps)
	}

	if offset == 0 {
		decodeReader, err := deps.newReader(ext, f)
		if err != nil {
			return nil, 0, fmt.Errorf("open decompressor for %s: %w", dataFile, err)
		}

		return decodeReader, 0, nil
	}

	return discardFromStart(ctx, f, dataFile, ext, offset, log, deps.newReader, nil)
}

func resolveZstdFrameDecodeReader(
	ctx context.Context,
	f io.ReadSeeker,
	dataFile string,
	offset, totalSize int64,
	deps blockDecodeDependencies,
) (io.ReadCloser, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	location, err := deps.locateZstdRawOffset(ctx, f, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("locating zstd raw offset %d for %s: %w", offset, dataFile, err)
	}

	if err := validateCompressedBlockSize(dataFile, location.DecodedSize, totalSize); err != nil {
		return nil, 0, err
	}

	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	if _, err := f.Seek(location.CompressedOffset, io.SeekStart); err != nil {
		return nil, 0, fmt.Errorf("seeking %s to zstd frame at compressed offset %d: %w",
			dataFile, location.CompressedOffset, err)
	}

	decodeReader, err := deps.newReader(".zst", f)
	if err != nil {
		return nil, 0, fmt.Errorf("open zstd decompressor for %s at compressed offset %d: %w",
			dataFile, location.CompressedOffset, err)
	}

	skipped, err := discardDecoded(ctx, decodeReader, location.RawDiscard)
	if err != nil {
		discardErr := fmt.Errorf(
			"discarding intra-frame prefix for %s at raw offset %d (got %d of %d bytes): %w",
			dataFile,
			offset,
			skipped,
			location.RawDiscard,
			err,
		)

		closeErr := decodeReader.Close()
		if closeErr != nil {
			return nil, 0, errors.Join(discardErr, fmt.Errorf("%w for %s: %w", errFailedBlockDecoderClose, dataFile, closeErr))
		}

		return nil, 0, discardErr
	}

	return decodeReader, skipped, nil
}

func validateZstdBlockGeometry(
	ctx context.Context,
	source io.ReadSeeker,
	dataFile string,
	totalSize, offset int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	resetAuthenticatedRead(source)

	if _, err := source.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind compressed block %s for zstd geometry validation: %w", dataFile, err)
	}

	location, err := compress.LocateZstdRawOffset(ctx, source, offset)
	if err != nil {
		return fmt.Errorf("validate zstd geometry for %s: %w", dataFile, err)
	}

	return validateCompressedBlockSize(dataFile, location.DecodedSize, totalSize)
}

// discardFromStart resets f unconditionally before opening the fallback decoder.
// The reset is required even for codecs whose normal reader construction has not
// consumed bytes because a preceding failed zstd attempt may leave f anywhere.
func discardFromStart(
	ctx context.Context,
	f io.ReadSeeker,
	dataFile, ext string,
	offset int64,
	log *slog.Logger,
	newReader func(string, io.Reader) (io.ReadCloser, error),
	fastErr error,
) (io.ReadCloser, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		resetErr := fmt.Errorf("resetting %s before byte-zero resume fallback: %w", dataFile, err)

		return nil, 0, errors.Join(fastErr, resetErr)
	}

	decodeReader, err := newReader(ext, f)
	if err != nil {
		openErr := fmt.Errorf("open decompressor for %s: %w", dataFile, err)

		return nil, 0, errors.Join(fastErr, openErr)
	}

	start := time.Now()

	skipped, err := discardDecoded(ctx, decodeReader, offset)
	if err != nil {
		discardErr := fmt.Errorf("fast-forwarding %s to resume offset %d (got %d bytes): %w", dataFile, offset, skipped, err)

		closeErr := decodeReader.Close()
		if closeErr != nil {
			discardErr = errors.Join(discardErr, fmt.Errorf("%w for %s: %w", errFailedBlockDecoderClose, dataFile, closeErr))
		}

		return nil, 0, errors.Join(fastErr, discardErr)
	}

	log.Info("discarded already-uploaded bytes from the start",
		slog.String("file", dataFile),
		slog.Int64("bytes", skipped),
		slog.Duration("took", time.Since(start)))

	return decodeReader, skipped, nil
}

func discardDecoded(ctx context.Context, r io.Reader, count int64) (int64, error) {
	buf := make([]byte, blockDiscardBufferSize)

	var discarded int64

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	for discarded < count {
		if err := ctx.Err(); err != nil {
			return discarded, err
		}

		remaining := count - discarded

		readBuf := buf
		if remaining < int64(len(readBuf)) {
			readBuf = readBuf[:remaining]
		}

		n, err := r.Read(readBuf)
		discarded += int64(n)

		if discarded == count {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return discarded, ctxErr
			}

			return discarded, nil
		}

		if err != nil {
			return discarded, err
		}

		if n == 0 {
			return discarded, io.ErrNoProgress
		}
	}

	return discarded, nil
}

// headBlockOffset asks the importer (HEAD) how many bytes it has already durably written so
// an interrupted upload can resume. A missing object means "start at 0"; a successful
// producer response must carry its X-Next-Offset contract header.
func headBlockOffset(ctx context.Context, httpClient httpDoer, url string, totalSize int64) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return 0, fmt.Errorf("build block offset request: %w", err)
	}

	resp, err := httpClient.HTTPDo(req)
	if err != nil {
		return 0, fmt.Errorf("request block offset: %w", err)
	}

	if err := drainAndCloseResponseBody(resp); err != nil {
		return 0, fmt.Errorf("drain HEAD %s response: %w", url, err)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		next := resp.Header.Get("X-Next-Offset")
		if next == "" {
			return 0, fmt.Errorf("HEAD %s returned no X-Next-Offset header", url)
		}

		off, perr := strconv.ParseInt(next, 10, 64)
		if perr != nil {
			return 0, fmt.Errorf("invalid X-Next-Offset %q from %s: %w", next, url, perr)
		}

		if err := validateBlockOffset(off, totalSize); err != nil {
			return 0, fmt.Errorf("invalid X-Next-Offset %q from %s: %w", next, url, err)
		}

		if err := verifyDeviceCapacity(resp.Header.Get("X-Device-Size"), totalSize, url); err != nil {
			return 0, err
		}

		return off, nil
	case http.StatusNotFound:
		if err := validateBlockOffset(0, totalSize); err != nil {
			return 0, fmt.Errorf("invalid implicit X-Next-Offset 0 from %s: %w", url, err)
		}

		return 0, nil
	default:
		return 0, uploadStatusError(resp.StatusCode,
			fmt.Errorf("HEAD %s returned status %d (%s)", url, resp.StatusCode, resp.Status))
	}
}

// verifyDeviceCapacity fails BEFORE the first PUT when the importer's HEAD response
// (deviceSizeHeader, i.e. X-Device-Size) proves the target device is smaller than totalSize
// — otherwise this would only surface as a mid-transfer failure.
//
// A missing, empty, or unparsable header fails OPEN (returns nil): its absence isn't
// evidence the device is too small, only a proven shortfall is.
func verifyDeviceCapacity(deviceSizeHeader string, totalSize int64, url string) error {
	if deviceSizeHeader == "" {
		return nil
	}

	deviceSize, err := strconv.ParseInt(deviceSizeHeader, 10, 64)
	if err != nil {
		return nil
	}

	if deviceSize < totalSize {
		return fmt.Errorf(
			"target device size %d bytes is smaller than payload %d bytes (HEAD %s); "+
				"the target storage class may round up volumes differently than the source — check storageClassName",
			deviceSize, totalSize, url,
		)
	}

	return nil
}

// doBlockChunk performs one bounded PUT. Successful producer responses must acknowledge
// exactly requestEnd; a conflict returns the producer's validated reposition offset.
func doBlockChunk(httpClient httpDoer, req *http.Request, offset, requestEnd, totalSize int64) (int64, bool, error) {
	if err := validateBlockOffset(offset, totalSize); err != nil {
		return 0, false, fmt.Errorf("invalid PUT start offset: %w", err)
	}

	if err := validateBlockOffset(requestEnd, totalSize); err != nil {
		return 0, false, fmt.Errorf("invalid PUT end offset: %w", err)
	}

	if requestEnd <= offset {
		return 0, false, fmt.Errorf("invalid PUT range [%d,%d)", offset, requestEnd)
	}

	resp, bodyReport, err := doAttestedRequest(httpClient, req, requestBodyRange{start: offset, end: requestEnd})
	if resp != nil && resp.Body != nil {
		defer func() { _ = resp.Body.Close() }()
	}

	if err != nil {
		return 0, false, err
	}

	if resp == nil {
		return 0, false, errors.New("PUT returned neither a response nor an error")
	}

	if resp.StatusCode == http.StatusConflict {
		expectedStr := resp.Header.Get("X-Expected-Offset")
		if expectedStr == "" {
			// Marked, not interpreted: this answer is a question the importer
			// alone can settle, and blockUploadTransfer.ask is where it is put.
			return 0, false, fmt.Errorf("%w: block conflict at offset %d", errConflictOffsetUnknown, offset)
		}

		expected, parseErr := strconv.ParseInt(expectedStr, 10, 64)
		if parseErr != nil {
			return 0, false, fmt.Errorf("invalid X-Expected-Offset %q: %w", expectedStr, parseErr)
		}

		if err := validateBlockOffset(expected, totalSize); err != nil {
			return 0, false, fmt.Errorf("invalid X-Expected-Offset %q: %w", expectedStr, err)
		}

		if expected == offset {
			return 0, false, fmt.Errorf("server returned non-progressing X-Expected-Offset %d for PUT at offset %d", expected, offset)
		}

		return expected, true, nil
	}

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return 0, false, uploadStatusError(resp.StatusCode,
			fmt.Errorf("server error at offset %d: status %d (%s)", offset, resp.StatusCode, resp.Status))
	}

	if err := bodyReport.validateExact(); err != nil {
		return 0, false, fmt.Errorf("attest successful PUT body: %w", err)
	}

	wantStatus := http.StatusNoContent
	if requestEnd == totalSize {
		wantStatus = http.StatusCreated
	}

	if resp.StatusCode != wantStatus {
		return 0, false, fmt.Errorf(
			"server returned status %d (%s) for PUT range [%d,%d), want %d (%s)",
			resp.StatusCode,
			resp.Status,
			offset,
			requestEnd,
			wantStatus,
			http.StatusText(wantStatus),
		)
	}

	nextStr := resp.Header.Get("X-Next-Offset")
	if nextStr == "" {
		return 0, false, fmt.Errorf("successful PUT at offset %d returned no X-Next-Offset header", offset)
	}

	next, err := strconv.ParseInt(nextStr, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid X-Next-Offset %q: %w", nextStr, err)
	}

	if err := validateBlockOffset(next, totalSize); err != nil {
		return 0, false, fmt.Errorf("invalid X-Next-Offset %q: %w", nextStr, err)
	}

	if next != requestEnd {
		return 0, false, fmt.Errorf("server returned X-Next-Offset %d, want exact request end %d", next, requestEnd)
	}

	return next, false, nil
}

func validateBlockOffset(offset, totalSize int64) error {
	if offset < 0 || offset > totalSize {
		return fmt.Errorf("offset %d is outside [0,%d]", offset, totalSize)
	}

	return nil
}

// postFinished signals end-of-upload to the importer (POST .../api/v1/finished).
func postFinished(ctx context.Context, httpClient httpDoer, baseURL string) error {
	finishedURL, err := neturl.JoinPath(baseURL, uploadFinishedSubpath)
	if err != nil {
		return fmt.Errorf("build finished URL: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, finishedURL, nil)
	if err != nil {
		return fmt.Errorf("build import completion request: %w", err)
	}

	resp, err := httpClient.HTTPDo(req)
	if err != nil {
		return fmt.Errorf("send import completion request: %w", err)
	}

	if err := drainAndCloseResponseBody(resp); err != nil {
		return fmt.Errorf("drain finished response: %w", err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return uploadStatusError(resp.StatusCode,
			fmt.Errorf("finished returned status %d (%s)", resp.StatusCode, resp.Status))
	}

	return nil
}
