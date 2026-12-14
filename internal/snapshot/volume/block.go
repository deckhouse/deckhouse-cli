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

// Package volume provides workers for downloading block and filesystem volumes
// from a data-exporter HTTP endpoint into the snapshot output directory tree.
package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	pkgerrors "github.com/pkg/errors"
	"golang.org/x/sync/errgroup"

	"github.com/deckhouse/deckhouse-cli/internal/dataplane"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/archive"
	"github.com/deckhouse/deckhouse-cli/internal/snapshot/compress"
)

// DefaultChunkSize is the default raw-byte size of each block-volume chunk.
// A 256 MiB chunk keeps the chunk-file count manageable for large volumes;
// frame encoding streams from disk through codec-bounded windows and buffers.
const DefaultChunkSize = 256 * 1024 * 1024 // 256 MiB

// partSuffix names the durable, resumable raw-byte partial file for an
// in-flight chunk: "<chunk_NNNNN[.<ext>]>.part". It is DELIBERATELY not
// ".tmp": archive.resume.go removeTmpFiles deletes every *.tmp file under a
// node directory on every resume scan, which would silently discard durable
// mid-chunk progress on the very first resume attempt. A ".part" file holds
// RAW (uncompressed) bytes, never a partial codec frame — a compressed frame
// cannot be truncated and resumed by appending, but raw bytes can.
const partSuffix = ".part"

// partSyncInterval bounds how much of a chunk's durable partial download can
// be lost to an unsynced OS page cache if the process is killed mid-chunk:
// once this many bytes have been written to the .part file since the last
// fsync, it is synced again. Small enough to bound loss to a few MiB on a
// hard kill; large enough that fsync overhead does not dominate a healthy,
// uninterrupted download.
//
// This bound is only TRUE on resume because of partOffsetSuffix below: a
// hard kill (SIGKILL/OOM/power loss) can leave the ".part" file's on-disk
// SIZE ahead of its durably-flushed DATA (e.g. ext4 data=writeback), so
// os.Stat's reported length cannot be trusted as "bytes safe to resume
// from" on its own. partialChunkSize instead trusts only the offset last
// recorded in the sidecar and truncates away anything beyond it before a
// resumed download is allowed to append, which is what actually makes "at
// most partSyncInterval bytes lost" hold across a hard kill, not just a
// graceful interruption.
const partSyncInterval = 4 * 1024 * 1024 // 4 MiB

// partOffsetSuffix names the sidecar file that records the last byte offset
// (measured from the start of the chunk's raw bytes) PROVEN durable by a
// successful fsync of the corresponding ".part" file:
// "<chunk_NNNNN[.<ext>]>.part.offset". It is written only by
// syncingWriter.sync, immediately after the fsync it follows succeeds (see
// writeDurablePartOffset), so it can never claim an offset the data has not
// already been flushed to stable storage for.
//
// Like partSuffix, this is deliberately not ".tmp": archive.removeTmpFiles
// deletes every *.tmp file under a node directory on every resume scan,
// which would discard this durability record out from under an otherwise
// perfectly resumable ".part" file.
const partOffsetSuffix = ".offset"

// ErrShortChunkRead is returned when a chunk's Range GET body delivers fewer
// bytes than the requested range promised, leaving the durable ".part" file
// short of rawLen. It is never finalized into a codec frame.
var ErrShortChunkRead = errors.New("chunk range body ended before the requested range was fully delivered")

// DownloadBlockChunks downloads all chunks of a block volume into chunkDir.
// Chunk k covers raw bytes [k*chunkSize, min((k+1)*chunkSize, totalSize)).
// Each chunk is fetched via a Range GET, encoded as an independent frame using
// codec, and atomically written as chunk_NNNNN[.<ext>] where ext is codec.Ext().
//
// chunkDir is the absolute path to the chunk directory (the caller constructs it
// using archive.BlockChunksDirName).
//
// Already-complete chunks (final file exists) are skipped. Stale *.tmp files
// are cleaned before a chunk is fetched. workers bounds parallelism; the first
// error cancels all in-flight work.
//
// Durable sub-chunk resume: each chunk's raw bytes are streamed directly to a
// durable "<chunk>.part" file as they arrive (see partSuffix) instead of being
// buffered in memory for the whole chunk. An interrupted chunk resumes with a
// Range GET starting at the ".part" file's TRUSTED prefix — the offset last
// proven durable by a successful fsync (see partOffsetSuffix), never the raw
// file size alone — truncating away any tail the file may physically hold
// beyond that offset first. This bounds a kill mid-chunk to losing at most
// the bytes written since the last fsync (partSyncInterval), even when the
// process is killed hard enough that the file's on-disk SIZE outruns its
// DATA. The final codec frame is produced, and the ".part" file consumed,
// only once the raw bytes are fully durable on disk.
//
// The same durable-resume mechanism now also backs an IN-RUN retry: a
// transient transport failure (see dataplane.IsTransientDataPlaneError) does
// not fail the whole chunk. chunkRetrier re-issues the Range GET from the
// exact durable offset the interrupted attempt persisted, with bounded
// exponential backoff, so one broken connection mid-chunk no longer forces a
// second process run to make progress — resuming across attempts within a
// single call is exactly the same mechanism as resuming across runs.
//
// Memory note: once a chunk's ".part" file is complete, finalizeChunkFrame
// streams it through codec.EncodeFrameStream directly into the final chunk's
// AtomicWriter — the whole raw chunk is never read into memory as a []byte
// here. Finalize memory is bounded by each codec's own fixed windows and
// buffers, independently of chunkSize; zstd uses a fresh single-concurrency
// stream writer per frame. The outer pipeline still multiplies that
// per-frame bound by the concurrent-node and per-volume worker limits.
func DownloadBlockChunks(
	ctx context.Context,
	log *slog.Logger,
	chunkDir string,
	blockURL string,
	totalSize int64,
	chunkSize int64,
	workers int,
	fetcher *dataplane.Fetcher,
	codec compress.Codec,
	onProgress func(n int),
) error {
	return downloadBlockChunks(
		ctx,
		nil,
		log,
		chunkDir,
		blockURL,
		totalSize,
		chunkSize,
		workers,
		fetcher,
		codec,
		onProgress,
	)
}

// DownloadBlockChunksRooted downloads chunks through destination's locked view.
func DownloadBlockChunksRooted(
	ctx context.Context,
	destination *archive.RootedDestination,
	log *slog.Logger,
	chunkDir string,
	blockURL string,
	totalSize int64,
	chunkSize int64,
	workers int,
	fetcher *dataplane.Fetcher,
	codec compress.Codec,
	onProgress func(n int),
) error {
	return downloadBlockChunks(
		ctx,
		destination,
		log,
		chunkDir,
		blockURL,
		totalSize,
		chunkSize,
		workers,
		fetcher,
		codec,
		onProgress,
	)
}

func downloadBlockChunks(
	ctx context.Context,
	destination *archive.RootedDestination,
	log *slog.Logger,
	chunkDir string,
	blockURL string,
	totalSize int64,
	chunkSize int64,
	workers int,
	fetcher *dataplane.Fetcher,
	codec compress.Codec,
	onProgress func(n int),
) error {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	if workers <= 0 {
		workers = 1
	}

	if err := ensureChunkGeometry(ctx, destination, log, chunkDir, chunkSize, totalSize); err != nil {
		return fmt.Errorf("verify chunk geometry for %s: %w", chunkDir, err)
	}

	numChunks := int((totalSize + chunkSize - 1) / chunkSize)

	log.Info("downloading block chunks",
		slog.String("dir", chunkDir),
		slog.Int64("total_bytes", totalSize),
		slog.Int("chunks", numChunks),
		slog.Int("workers", workers))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)

	retrier := newChunkRetrier(dataplane.DefaultRetryPolicy())

	for i := range numChunks {
		chunkIdx := i

		g.Go(func() error {
			return downloadChunk(
				gctx,
				destination,
				log,
				chunkDir,
				blockURL,
				chunkIdx,
				chunkSize,
				totalSize,
				fetcher,
				codec,
				retrier,
				onProgress,
			)
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	if recovered := retrier.Recovered(); recovered > 0 {
		log.Warn("block chunk downloads completed after transient transport failures",
			slog.String("dir", chunkDir),
			slog.Int64("retries", recovered))
	}

	return nil
}

// ensureChunkGeometry guards against resuming a chunk directory that was
// produced with a DIFFERENT chunkSize or totalSize than the current call.
// Chunk k's byte range is derived purely from chunkSize/totalSize (see
// downloadChunk), and neither value is encoded in the chunk's filename — so
// silently reusing chunks written under a different geometry would duplicate
// or truncate byte ranges in the merged output without either
// DownloadBlockChunks or MergeBlockChunks ever noticing (chunks are opaque
// compressed frames; merged length cannot be checked against totalSize).
//
// If chunkDir does not exist yet, it is created and the current geometry is
// recorded: a fresh download. If it exists and archive.ReadChunkMeta reports a
// geometry that exactly matches chunkSize/totalSize, it is left untouched: a
// same-geometry resume, safe to reuse existing chunks from. Otherwise
// (missing metadata, a mismatch, or an unparseable sidecar) the ENTIRE
// directory is purged and recreated with the current geometry recorded —
// every chunk in it must be re-fetched, since none of them can be trusted to
// cover the byte range the current geometry expects.
//
// A sidecar that exists but fails to parse (archive.ErrCorruptChunkMeta, e.g.
// a torn write from a crash) is deliberately routed to the SAME purge path as
// a mismatch, not treated as a fatal error: the geometry it would have
// described is unknowable either way, and degrading to a clean re-fetch is
// the only response that keeps resume idempotent. Any OTHER ReadChunkMeta
// error (a genuine I/O failure, e.g. EACCES) still hard-aborts, since that is
// not a geometry problem this function can safely paper over.
func ensureChunkGeometry(
	ctx context.Context,
	destination *archive.RootedDestination,
	log *slog.Logger,
	chunkDir string,
	chunkSize, totalSize int64,
) error {
	_, statErr := blockPathStat(destination, chunkDir)

	switch {
	case statErr == nil:
		// Fall through to the metadata check below.
	case errors.Is(statErr, os.ErrNotExist):
		return createChunkDir(ctx, destination, chunkDir, chunkSize, totalSize)
	default:
		return fmt.Errorf("stat chunk dir %s: %w", chunkDir, statErr)
	}

	meta, found, err := readChunkMeta(ctx, destination, chunkDir)

	switch {
	case err != nil && errors.Is(err, archive.ErrCorruptChunkMeta):
		log.Warn("chunk geometry sidecar unreadable, discarding stale chunks and re-downloading",
			slog.String("dir", chunkDir))
	case err != nil:
		return fmt.Errorf("read chunk metadata: %w", err)
	case found && meta.ChunkSize == chunkSize && meta.TotalSize == totalSize:
		return nil
	default:
		log.Info("chunk geometry changed since last run, discarding stale chunks and re-downloading",
			slog.String("dir", chunkDir),
			slog.Int64("current_chunk_size", chunkSize),
			slog.Int64("current_total_size", totalSize),
			slog.Bool("previous_metadata_found", found),
			slog.Int64("previous_chunk_size", meta.ChunkSize),
			slog.Int64("previous_total_size", meta.TotalSize))
	}

	if err := blockPathRemoveAll(destination, chunkDir); err != nil {
		return fmt.Errorf("remove stale chunk dir %s: %w", chunkDir, err)
	}

	return createChunkDir(ctx, destination, chunkDir, chunkSize, totalSize)
}

// createChunkDir creates chunkDir and records the geometry it is being
// created for via chunks.meta, so a later run can detect a changed
// chunkSize/totalSize before trusting any chunk file already inside it.
func createChunkDir(
	ctx context.Context,
	destination *archive.RootedDestination,
	chunkDir string,
	chunkSize, totalSize int64,
) error {
	if err := blockPathEnsureDir(destination, chunkDir); err != nil {
		return fmt.Errorf("create chunk dir %s: %w", chunkDir, err)
	}

	if err := writeChunkMeta(
		ctx,
		destination,
		chunkDir,
		archive.ChunkMeta{ChunkSize: chunkSize, TotalSize: totalSize},
	); err != nil {
		return fmt.Errorf("write chunk metadata for %s: %w", chunkDir, err)
	}

	return nil
}

// downloadChunk fetches one chunk into a durable raw ".part" file (resuming
// from the part's persisted length if one already exists), then streams the
// complete raw bytes through codec (see finalizeChunkFrame) and writes the
// result atomically as the final chunk file. It is safe to call concurrently
// from multiple goroutines.
func downloadChunk(
	ctx context.Context,
	destination *archive.RootedDestination,
	log *slog.Logger,
	chunkDir string,
	blockURL string,
	chunkIdx int,
	chunkSize int64,
	totalSize int64,
	fetcher *dataplane.Fetcher,
	codec compress.Codec,
	retrier *chunkRetrier,
	onProgress func(n int),
) error {
	finalPath := filepath.Join(chunkDir, archive.ChunkFileName(chunkIdx, codec.Ext()))
	partPath := finalPath + partSuffix

	// startByte/endByte (and the raw length they cover) are computed up front so
	// the skip-existing-chunk branch below can credit onProgress before any
	// early return.
	startByte := int64(chunkIdx) * chunkSize
	endByte := min(startByte+chunkSize, totalSize) - 1 // Range header is inclusive
	rawLen := endByte - startByte + 1

	// Skip chunks that are already complete (resume). The skip still credits
	// this chunk's RAW (uncompressed) length to onProgress — the same units
	// SetTotal/HeadVolume's totalSize use — so the numerator can reach the
	// denominator on a resumed download. Crediting the on-disk (possibly
	// codec-compressed) file size instead would under-count and could leave
	// the bar short of 100% even though every chunk is present; mirrors
	// stageCompressedFile's identical skip-credit on the filesystem path.
	if _, err := blockPathStat(destination, finalPath); err == nil {
		log.Debug("chunk already present, skipping", slog.Int("chunk", chunkIdx))

		if onProgress != nil && rawLen > 0 {
			onProgress(int(rawLen))
		}

		return nil
	}

	// Remove any stale AtomicWriter temporary file from a previous aborted
	// finalize attempt. This is distinct from partPath: the ".part" file below
	// holds durable resumable progress and must survive across runs.
	tmpPath := finalPath + ".tmp"

	if err := blockPathRemove(destination, tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale tmp %s: %w", tmpPath, err)
	}

	if err := retrier.fetchChunk(
		ctx,
		destination,
		log,
		fetcher,
		blockURL,
		partPath,
		chunkIdx,
		startByte,
		endByte,
		rawLen,
		onProgress,
	); err != nil {
		return err
	}

	frameBytes, err := finalizeChunkFrame(destination, finalPath, partPath, rawLen, codec)
	if err != nil {
		return fmt.Errorf("encode chunk %d: %w", chunkIdx, err)
	}

	// A crash between the atomic rename above and this removal is harmless: the
	// final chunk file now exists, so the next run's skip check at the top of
	// this function fires before the stale ".part" (or its offset sidecar) is
	// ever looked at again, and MergeBlockChunks removes the whole chunk
	// directory (including any stale ".part"/".part.offset") once every final
	// chunk is present.
	if err := blockPathRemove(destination, partPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Warn("failed to remove durable partial chunk file after finalize",
			slog.String("path", partPath),
			slog.String("error", err.Error()))
	}

	if err := blockPathRemove(destination, partOffsetPath(partPath)); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Warn("failed to remove durable partial offset sidecar after finalize",
			slog.String("path", partOffsetPath(partPath)),
			slog.String("error", err.Error()))
	}

	log.Debug("chunk written", slog.Int("chunk", chunkIdx), slog.Int64("frame_bytes", frameBytes))

	return nil
}

// finalizeChunkFrame produces finalPath's independent codec frame by
// streaming partPath's durable raw bytes through codec.EncodeFrameStream
// directly into an AtomicWriter — no whole-chunk buffer is read into
// memory here, unlike the os.ReadFile+EncodeFrame this replaces. It returns
// the resulting frame's byte size (for logging only).
func finalizeChunkFrame(
	destination *archive.RootedDestination,
	finalPath, partPath string,
	rawLen int64,
	codec compress.Codec,
) (int64, error) {
	partFile, err := blockPathOpen(destination, partPath)
	if err != nil {
		return 0, fmt.Errorf("open persisted chunk: %w", err)
	}

	aw, err := blockPathAtomicWriter(destination, finalPath)
	if err != nil {
		_ = partFile.Close()
		return 0, fmt.Errorf("create chunk writer: %w", err)
	}

	encodeErr := codec.EncodeFrameStream(aw, partFile, rawLen)
	closeErr := partFile.Close()

	if encodeErr != nil {
		aw.Abort()
		return 0, fmt.Errorf("stream-encode: %w", encodeErr)
	}

	if closeErr != nil {
		aw.Abort()
		return 0, fmt.Errorf("close persisted chunk: %w", closeErr)
	}

	if err := aw.Commit(); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}

	info, err := blockPathStat(destination, finalPath)
	if err != nil {
		return 0, fmt.Errorf("stat finalized chunk: %w", err)
	}

	return info.Size(), nil
}

// fetchChunkRaw ensures partPath durably holds exactly rawLen raw bytes
// covering [startByte, endByte], resuming from partPath's TRUSTED prefix
// (see partialChunkSize — never the raw file size alone, and never anything
// larger than rawLen) and fetching only the missing suffix via a Range GET.
// A resume credit for already-persisted bytes is reported to onProgress
// before any network call, and newly-arrived bytes are credited
// incrementally as they stream in — together the two credits always sum to
// exactly rawLen.
//
// The response body is capped with io.LimitReader at the exact number of
// missing bytes, so a server (or a proxy/MITM) that over-sends for the
// requested range can never grow partPath past rawLen — bounding both the
// merged-stream corruption risk and a disk-fill DoS. After the copy, the
// resulting partPath size is asserted to equal rawLen; a server that
// under-sends (a short read) is reported as ErrShortChunkRead rather than
// silently finalizing a truncated chunk.
//
// fetchChunkRaw remains a SINGLE attempt: it never retries internally. The
// returned dataplane.Progress reports, in chunk-relative offsets, where this
// attempt resumed from (Start) and what is durable in partPath now (Durable);
// its difference is the bytes THIS attempt delivered, which is what the retry
// policy decides on. Both are a PROGRESS REPORT only — never a resume point:
// the next attempt (or the next process run) always recomputes the
// authoritative offset via partialChunkSize, which trusts only the
// fsync-proven sidecar.
//
// Start is reported even on the error paths that never reach the network, so
// an attempt that failed before delivering anything is reported as delivering
// nothing rather than as the whole durable prefix it inherited.
func fetchChunkRaw(
	ctx context.Context,
	destination *archive.RootedDestination,
	log *slog.Logger,
	fetcher *dataplane.Fetcher,
	blockURL string,
	partPath string,
	chunkIdx int,
	startByte, endByte, rawLen int64,
	onProgress func(n int),
) (dataplane.Progress, error) {
	have, err := partialChunkSize(destination, partPath, rawLen)
	if err != nil {
		return dataplane.Progress{}, fmt.Errorf("stat partial chunk %d: %w", chunkIdx, err)
	}

	// resumed is what every return below reports as Start: the durable prefix
	// this attempt inherited, and therefore the baseline its own delivery is
	// measured against.
	resumed := dataplane.Progress{Start: have, Durable: have}

	if onProgress != nil && have > 0 {
		onProgress(int(have))
	}

	if have >= rawLen {
		// The durable partial already covers the whole chunk (e.g. a crash
		// between finishing the raw download and finalizing the frame on a
		// previous run): nothing left to fetch.
		return resumed, nil
	}

	log.Debug("fetching chunk",
		slog.Int("chunk", chunkIdx),
		slog.Int64("start", startByte+have),
		slog.Int64("end", endByte),
		slog.Int64("resumed_from", have))

	body, err := fetcher.RangeGet(ctx, blockURL, startByte+have, endByte)
	if err != nil {
		return resumed, fmt.Errorf("range get chunk %d: %w", chunkIdx, err)
	}

	defer func() { _ = body.Close() }()

	f, err := blockPathOpenAppend(destination, partPath)
	if err != nil {
		return resumed, fmt.Errorf("open partial chunk %d: %w", chunkIdx, err)
	}

	sw := &syncingWriter{
		f:            f,
		destination:  destination,
		partPath:     partPath,
		syncInterval: partSyncInterval,
		durableBase:  have,
	}
	remaining := rawLen - have
	cr := &countingReader{r: io.LimitReader(body, remaining), onProgress: onProgress}

	// finish (an explicit final fsync + durable-offset record) runs
	// regardless of copyErr, exactly like the plain f.Sync() it replaces
	// always did: a GRACEFUL interrupt (a network error or ctx cancellation
	// the process survives long enough to reach this line) still gets
	// whatever it wrote durably recorded as the trusted resume point, while
	// a HARD KILL — which never runs any Go code past the point of death —
	// never reaches this call at all, so only Write's own interval
	// checkpoints (see syncingWriter) remain trusted on the next resume.
	_, copyErr := io.Copy(sw, cr)
	finishErr := sw.finish()
	closeErr := f.Close()
	durable := dataplane.Progress{Start: have, Durable: have + sw.written}

	if copyErr != nil {
		return durable, fmt.Errorf("stream chunk %d body: %w", chunkIdx, copyErr)
	}

	if finishErr != nil {
		return durable, fmt.Errorf("finalize partial chunk %d: %w", chunkIdx, finishErr)
	}

	if closeErr != nil {
		return durable, fmt.Errorf("close partial chunk %d: %w", chunkIdx, closeErr)
	}

	info, statErr := blockPathStat(destination, partPath)
	if statErr != nil {
		return durable, fmt.Errorf("stat finalized partial chunk %d: %w", chunkIdx, statErr)
	}

	if info.Size() != rawLen {
		return durable, fmt.Errorf("chunk %d: %w: partial file holds %d bytes, want %d", chunkIdx, ErrShortChunkRead, info.Size(), rawLen)
	}

	return dataplane.Progress{Start: have, Durable: rawLen}, nil
}

// ScanBlockChunkProgress computes durably-committed raw bytes and the raw
// total byte size recorded for chunkDir's on-disk geometry, purely from local
// state — no network call, and NO filesystem mutation: it is a pure
// observation used to seed a progress display before any transfer starts. It
// mirrors downloadChunk/fetchChunkRaw's own chunk-boundary formula exactly:
// each already-final chunk contributes its full raw length, and a still-open
// chunk contributes its TRUSTED ".part" prefix (the offset proven durable by
// an fsync, capped at that chunk's raw
// length; never the raw file size alone). Unlike the download path's
// partialChunkSize, an oversized ".part" is left untouched on disk here —
// the file gets treated as contributing only its trusted (safe) prefix, not
// removed or truncated; that cleanup remains the download path's job (see
// partialChunkSize, used by fetchChunkRaw), which is the only place actually
// about to act on the chunk's geometry.
//
// It returns (0, 0, nil) when chunkDir carries no trustworthy geometry yet
// (chunks.meta missing or corrupt) — the same case ensureChunkGeometry treats
// as "nothing to resume from", so there is nothing safe to seed either.
//
// The pipeline uses this to seed a volume's progress stream with its
// already-downloaded bytes as soon as the stream is created — well before the
// DataExport becomes ready or a fresh HEAD confirms totalSize — and keeps the
// seeded value in place (no reset) once DownloadBlockChunks starts:
// downloadChunk/fetchChunkRaw's own resume-skip crediting re-derives and
// re-credits the identical already-committed bytes, and the pipeline wraps
// that crediting with skipSeededBytes(seeded, ...) so the re-derived bytes
// are discarded instead of double-counted, rather than dropping the stream
// to 0 first (see pipeline.seedStreamFromDisk / pipeline.skipSeededBytes).
// Because this scan never mutates chunkDir between the two calls (no worker
// has started yet), the two
// computations always agree exactly for the normal (already-trusted) case;
// the only divergence is deliberate: because this scan is strictly read-only,
// an oversized ".part" never disappears out from under a display-only scan.
// ScanBlockChunkProgress is the non-cancellable compatibility API for callers
// that have no live context. Cancellable production paths must use
// ScanBlockChunkProgressContext.
func ScanBlockChunkProgress(chunkDir, ext string) (int64, int64, error) {
	return ScanBlockChunkProgressContext(context.Background(), chunkDir, ext)
}

// ScanBlockChunkProgressContext is ScanBlockChunkProgress with prompt cancellation.
func ScanBlockChunkProgressContext(ctx context.Context, chunkDir, ext string) (int64, int64, error) {
	return scanBlockChunkProgressContext(ctx, nil, chunkDir, ext)
}

// ScanBlockChunkProgressRootedContext scans progress through destination.
func ScanBlockChunkProgressRootedContext(
	ctx context.Context,
	destination *archive.RootedDestination,
	chunkDir, ext string,
) (int64, int64, error) {
	return scanBlockChunkProgressContext(ctx, destination, chunkDir, ext)
}

func scanBlockChunkProgressContext(
	ctx context.Context,
	destination *archive.RootedDestination,
	chunkDir, ext string,
) (int64, int64, error) {
	if destination != nil {
		directory, err := destination.OpenPinnedDirectory(chunkDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return 0, 0, nil
			}

			return 0, 0, fmt.Errorf("pin rooted chunk directory %s: %w", chunkDir, err)
		}

		defer func() { _ = directory.Close() }()

		return scanPinnedBlockChunkProgress(ctx, directory, ext)
	}

	root, err := archive.OpenRootedSource(chunkDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, nil
		}

		return 0, 0, fmt.Errorf("open chunk directory %s: %w", chunkDir, err)
	}

	defer func() { _ = root.Close() }()

	directory, err := root.OpenDirectoryPath(".")
	if err != nil {
		return 0, 0, fmt.Errorf("pin chunk directory %s: %w", chunkDir, err)
	}

	defer func() { _ = directory.Close() }()

	return scanPinnedBlockChunkProgress(ctx, directory, ext)
}

// maxProgressChunkCount still covers 16 PiB at the production 256 MiB chunk
// size while bounding corrupt one-byte geometry to a fixed amount of stat work.
const maxProgressChunkCount int64 = 1 << 16

func scanPinnedBlockChunkProgress(
	ctx context.Context,
	directory *archive.PinnedDirectory,
	ext string,
) (int64, int64, error) {
	metaFile, err := directory.OpenRegularFile(archive.ChunkMetaFileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, nil
		}

		return 0, 0, fmt.Errorf("open chunk metadata in %s: %w", directory.Path(), err)
	}

	meta, found, readErr := archive.ReadChunkMetaFrom(ctx, metaFile, filepath.Join(directory.Path(), archive.ChunkMetaFileName))
	closeErr := metaFile.Close()

	if readErr != nil {
		if errors.Is(readErr, archive.ErrCorruptChunkMeta) {
			return 0, 0, nil
		}

		return 0, 0, fmt.Errorf("read chunk metadata in %s: %w", directory.Path(), readErr)
	}

	if closeErr != nil {
		return 0, 0, fmt.Errorf("close chunk metadata in %s: %w", directory.Path(), closeErr)
	}

	if !found || meta.ChunkSize <= 0 || meta.TotalSize <= 0 {
		return 0, 0, nil
	}

	return scanPinnedBlockChunkProgressWithMeta(ctx, directory, ext, meta)
}

func scanPinnedBlockChunkProgressWithMeta(
	ctx context.Context,
	directory *archive.PinnedDirectory,
	ext string,
	meta archive.ChunkMeta,
) (int64, int64, error) {
	if meta.ChunkSize <= 0 || meta.TotalSize <= 0 {
		return 0, 0, nil
	}

	numChunks := 1 + (meta.TotalSize-1)/meta.ChunkSize
	if numChunks > maxProgressChunkCount {
		return 0, 0, nil
	}

	var committed int64

	for idx := int64(0); idx < numChunks; idx++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, fmt.Errorf("scan chunk %d in %s: %w", idx, directory.Path(), err)
		}

		startByte := idx * meta.ChunkSize
		rawLen := min(meta.ChunkSize, meta.TotalSize-startByte)
		chunkName := archive.ChunkFileName(int(idx), ext)

		final, openErr := directory.OpenRegularFile(chunkName)
		if openErr == nil {
			if err := final.Close(); err != nil {
				return 0, 0, fmt.Errorf("close chunk %d in %s: %w", idx, directory.Path(), err)
			}

			if committed > math.MaxInt64-rawLen {
				return 0, 0, fmt.Errorf("committed chunk bytes in %s overflow int64", directory.Path())
			}

			committed += rawLen

			continue
		}

		if !errors.Is(openErr, os.ErrNotExist) {
			return 0, 0, fmt.Errorf("open chunk %d in %s: %w", idx, directory.Path(), openErr)
		}

		partial, err := pinnedPartialChunkSizeReadOnly(ctx, directory, chunkName+partSuffix, rawLen)
		if err != nil {
			return 0, 0, fmt.Errorf("stat partial chunk %d in %s: %w", idx, directory.Path(), err)
		}

		if committed > math.MaxInt64-partial {
			return 0, 0, fmt.Errorf("committed partial bytes in %s overflow int64", directory.Path())
		}

		committed += partial
	}

	return committed, meta.TotalSize, nil
}

func pinnedPartialChunkSizeReadOnly(
	ctx context.Context,
	directory *archive.PinnedDirectory,
	partName string,
	rawLen int64,
) (int64, error) {
	part, err := directory.OpenRegularFile(partName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}

		return 0, fmt.Errorf("open partial chunk: %w", err)
	}

	info, statErr := part.Stat()
	closeErr := part.Close()

	if statErr != nil {
		return 0, fmt.Errorf("inspect %s: %w", partName, statErr)
	}

	if closeErr != nil {
		return 0, fmt.Errorf("close %s: %w", partName, closeErr)
	}

	offsetFile, err := directory.OpenRegularFile(partName + partOffsetSuffix)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}

		return 0, fmt.Errorf("open partial chunk: %w", err)
	}

	const maxOffsetBytes = 64

	data, readErr := io.ReadAll(io.LimitReader(&contextReader{ctx: ctx, src: offsetFile}, maxOffsetBytes+1))
	closeErr = offsetFile.Close()

	if readErr != nil {
		return 0, fmt.Errorf("read partial chunk: %w", readErr)
	}

	if closeErr != nil {
		return 0, fmt.Errorf("close durable offset for %s: %w", partName, closeErr)
	}

	if len(data) > maxOffsetBytes {
		return 0, nil
	}

	offset, parseErr := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if parseErr != nil || offset < 0 {
		return 0, nil
	}

	return min(offset, info.Size(), rawLen), nil
}

// partialChunkSize returns the number of bytes at the START of the durable
// partial file at partPath that are safe to resume from — 0 if partPath does
// not exist — truncating partPath in place to that trusted prefix whenever
// the file on disk physically holds more. It is the download path's variant
// (used by fetchChunkRaw, which is about to act on the chunk's geometry by
// appending to it): see partialChunkSizeReadOnly for the side-effect-free
// variant used by display-only progress scans.
//
// The raw file SIZE alone is not sufficient to trust. syncingWriter fsyncs
// partPath only every partSyncInterval bytes (plus once more, unconditionally,
// when the caller finishes writing — see fetchChunkRaw/syncingWriter.finish),
// and on some filesystem/mount-option combinations (e.g. ext4
// data=writeback) a file's SIZE metadata can become durable strictly AHEAD
// of its DATA. After a hard kill (SIGKILL/OOM/power loss) — which runs no Go
// code past the point of death, so a mid-interval fsync that had not yet
// happened simply never will — os.Stat can therefore report a length whose
// tail is actually zero or garbage. Trusting that stale size and appending
// after it would bake corrupt bytes into the finalized chunk frame
// undetected: block has no source digest to catch wrong BYTES within a
// correctly-SIZED chunk (the decoded-length check only catches a
// wrong TOTAL length).
//
// The trusted size is therefore capped at the offset recorded in the
// "<partPath>.offset" sidecar (see readDurablePartOffset), which is only
// ever written immediately after an fsync of partPath that itself already
// succeeded — so it can never name an offset the data has not already been
// proven durable for. A missing/corrupt sidecar trusts nothing (offset 0).
// Any physical bytes beyond the trusted offset — or beyond rawLen, which
// cannot belong to the current chunk geometry (see ensureChunkGeometry) —
// are truncated away before the caller is allowed to resume by appending.
// This bounds the worst-case re-fetch to at most partSyncInterval bytes: the
// same "at most the unsynced tail is lost" guarantee partSyncInterval
// already documents for a graceful interruption, now also holding across a
// hard kill.
func partialChunkSize(
	destination *archive.RootedDestination,
	partPath string,
	rawLen int64,
) (int64, error) {
	trusted, info, err := trustedPartPrefix(destination, partPath, rawLen)
	if err != nil || info == nil {
		return trusted, err
	}

	if info.Size() == trusted {
		return trusted, nil
	}

	if err := blockPathTruncate(destination, partPath, trusted); err != nil {
		return 0, fmt.Errorf("truncate partial %s to trusted offset %d: %w", partPath, trusted, err)
	}

	return trusted, nil
}

// trustedPartPrefix is the side-effect-free computation behind
// partialChunkSize: it stats partPath and its
// durable-offset sidecar and returns the resulting TRUSTED prefix length
// (min(durable offset, on-disk size, rawLen)), together with the os.FileInfo
// it stat'd so a mutating caller can compare it against the trusted value
// without a second stat. It returns (0, nil, nil) when partPath does not
// exist yet. It never itself truncates or removes anything — see
// partialChunkSize for the caller that does.
func trustedPartPrefix(
	destination *archive.RootedDestination,
	partPath string,
	rawLen int64,
) (int64, os.FileInfo, error) {
	info, err := blockPathStat(destination, partPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil, nil
		}

		return 0, nil, fmt.Errorf("stat %s: %w", partPath, err)
	}

	durable, err := readDurablePartOffset(destination, partPath)
	if err != nil {
		return 0, nil, fmt.Errorf("read durable offset for %s: %w", partPath, err)
	}

	return min(durable, info.Size(), rawLen), info, nil
}

// partOffsetPath returns the durable-offset sidecar path for partPath (see
// partOffsetSuffix).
func partOffsetPath(partPath string) string {
	return partPath + partOffsetSuffix
}

// readDurablePartOffset reads the durable-offset sidecar for partPath. A
// missing or unparseable sidecar returns 0 (not an error): both mean no
// offset has ever been proven durable for this ".part" file, the safe
// default that forces a re-fetch from the start of the chunk rather than
// trusting an unproven value. An unparseable sidecar can only result from a
// torn write mid-crash (writeDurablePartOffset uses archive.WriteFileAtomic,
// which makes this rare but not impossible), mirroring how
// archive.ErrCorruptChunkMeta is handled for chunks.meta elsewhere in this
// file: degrade to the safe default, never a hard error.
func readDurablePartOffset(destination *archive.RootedDestination, partPath string) (int64, error) {
	path := partOffsetPath(partPath)

	data, err := blockPathReadFile(destination, path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}

		return 0, fmt.Errorf("read durable offset %s: %w", path, err)
	}

	offset, parseErr := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if parseErr != nil || offset < 0 {
		return 0, nil
	}

	return offset, nil
}

// writeDurablePartOffset atomically and durably records offset as the
// trusted resume point for partPath. Callers MUST only invoke this
// immediately after an fsync of partPath's data has already succeeded (see
// syncingWriter.sync), so offset never claims more than what is already
// proven durable.
func writeDurablePartOffset(
	destination *archive.RootedDestination,
	partPath string,
	offset int64,
) error {
	path := partOffsetPath(partPath)

	if err := blockPathWriteAtomic(
		destination,
		path,
		strings.NewReader(strconv.FormatInt(offset, 10)),
	); err != nil {
		return fmt.Errorf("write durable offset %s: %w", path, err)
	}

	return nil
}

// syncingWriter wraps an *os.File and fsyncs it every syncInterval bytes
// written, bounding how much of a durable partial download can be lost to an
// unsynced OS page cache if the process is killed mid-chunk. Every fsync it
// performs — whether triggered by crossing syncInterval mid-write (Write) or
// by the caller's final call (finish) — is immediately followed by durably
// recording the resulting file length in partPath's offset sidecar (see
// writeDurablePartOffset), which is the only offset partialChunkSize will
// ever trust on a later resume.
type syncingWriter struct {
	f            *os.File
	destination  *archive.RootedDestination
	partPath     string
	syncInterval int64
	// durableBase is the offset (bytes already durable before this writer's
	// lifetime began, i.e. the "have" partialChunkSize returned) that every
	// offset persisted below is measured from — so the sidecar always
	// records an absolute position from the start of the chunk's raw bytes,
	// not just bytes written during this writer's lifetime.
	durableBase   int64
	written       int64
	sinceLastSync int64
}

// Write implements io.Writer.
func (w *syncingWriter) Write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	w.written += int64(n)

	if err != nil {
		return n, fmt.Errorf("write partial chunk: %w", err)
	}

	w.sinceLastSync += int64(n)
	if w.sinceLastSync < w.syncInterval {
		return n, nil
	}

	w.sinceLastSync = 0

	if err := w.sync(); err != nil {
		return n, err
	}

	return n, nil
}

// finish fsyncs the file exactly once more — covering any bytes written
// since the last interval checkpoint — and durably records the result as the
// trusted resume offset, regardless of whether the caller's copy loop that
// fed this writer succeeded or was interrupted by an error. This is what
// lets a GRACEFUL interrupt (a network error or context cancellation the
// process survives long enough to run this code) resume from the exact byte
// it reached, while a HARD KILL — which never reaches this call at all —
// still limits a resumed download to trusting only the interval checkpoints
// Write itself already persisted.
func (w *syncingWriter) finish() error {
	return w.sync()
}

// sync fsyncs the underlying file and, only if that succeeds, durably
// records durableBase+written as the trusted resume offset — never the
// other way around, so the sidecar can never claim an offset the data has
// not already been proven durable for.
func (w *syncingWriter) sync() error {
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("sync partial chunk: %w", err)
	}

	if err := writeDurablePartOffset(w.destination, w.partPath, w.durableBase+w.written); err != nil {
		return err
	}

	return nil
}

func blockPathStat(
	destination *archive.RootedDestination,
	path string,
) (os.FileInfo, error) {
	if destination == nil {
		info, err := os.Stat(path)
		return info, pkgerrors.WithMessage(err, "inspect block payload")
	}

	info, err := destination.Stat(path)

	return info, pkgerrors.WithMessage(err, "inspect block payload")
}

func blockPathRemove(destination *archive.RootedDestination, path string) error {
	if destination == nil {
		return pkgerrors.WithMessage(os.Remove(path), "remove payload file")
	}

	return pkgerrors.WithMessage(destination.Remove(path), "remove payload file")
}

func blockPathRemoveAll(destination *archive.RootedDestination, path string) error {
	if destination == nil {
		return pkgerrors.WithMessage(os.RemoveAll(path), "remove block payload files")
	}

	return pkgerrors.WithMessage(destination.RemoveAll(path), "remove block payload files")
}

func blockPathEnsureDir(destination *archive.RootedDestination, path string) error {
	if destination == nil {
		return pkgerrors.WithMessage(archive.EnsureDir(path), "create block payload directory")
	}

	return pkgerrors.WithMessage(destination.EnsureDir(path), "create block payload directory")
}

func blockPathOpen(
	destination *archive.RootedDestination,
	path string,
) (*os.File, error) {
	if destination == nil {
		file, err := os.Open(path)
		return file, pkgerrors.WithMessage(err, "open block payload")
	}

	file, err := destination.OpenRegular(path)

	return file, pkgerrors.WithMessage(err, "open block payload")
}

func blockPathOpenAppend(
	destination *archive.RootedDestination,
	path string,
) (*os.File, error) {
	if destination == nil {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		return file, pkgerrors.WithMessage(err, "open block payload for append")
	}

	file, err := destination.OpenRegularFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)

	return file, pkgerrors.WithMessage(err, "open block payload for append")
}

func blockPathAtomicWriter(
	destination *archive.RootedDestination,
	path string,
) (*archive.AtomicWriter, error) {
	if destination == nil {
		writer, err := archive.NewAtomicWriter(path)
		return writer, pkgerrors.WithMessage(err, "stage block payload")
	}

	writer, err := archive.NewRootedAtomicWriter(destination, path)

	return writer, pkgerrors.WithMessage(err, "stage block payload")
}

func blockPathTruncate(
	destination *archive.RootedDestination,
	path string,
	size int64,
) error {
	if destination == nil {
		return pkgerrors.WithMessage(os.Truncate(path, size), "truncate block payload")
	}

	file, err := destination.OpenRegularFile(path, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open block payload for truncation: %w", err)
	}

	truncateErr := file.Truncate(size)
	closeErr := file.Close()

	return errors.Join(truncateErr, closeErr)
}

func blockPathReadFile(destination *archive.RootedDestination, path string) ([]byte, error) {
	if destination == nil {
		data, err := os.ReadFile(path)
		return data, pkgerrors.WithMessage(err, "read block payload file")
	}

	data, err := destination.ReadFile(path)

	return data, pkgerrors.WithMessage(err, "read block payload file")
}

func blockPathWriteAtomic(
	destination *archive.RootedDestination,
	path string,
	reader io.Reader,
) error {
	if destination == nil {
		return pkgerrors.WithMessage(archive.WriteFileAtomic(path, reader), "write block payload file")
	}

	return pkgerrors.WithMessage(archive.WriteFileAtomicRooted(context.Background(), destination, path, reader), "write block payload file")
}

func readChunkMeta(
	ctx context.Context,
	destination *archive.RootedDestination,
	dir string,
) (archive.ChunkMeta, bool, error) {
	if destination == nil {
		meta, found, err := archive.ReadChunkMeta(dir)
		return meta, found, pkgerrors.WithMessage(err, "read block chunk metadata")
	}

	meta, found, err := destination.ReadChunkMeta(ctx, dir)

	return meta, found, pkgerrors.WithMessage(err, "read block chunk metadata")
}

func writeChunkMeta(
	ctx context.Context,
	destination *archive.RootedDestination,
	dir string,
	meta archive.ChunkMeta,
) error {
	if destination == nil {
		return pkgerrors.WithMessage(archive.WriteChunkMeta(dir, meta), "write block chunk metadata")
	}

	return pkgerrors.WithMessage(destination.WriteChunkMeta(ctx, dir, meta), "write block chunk metadata")
}
