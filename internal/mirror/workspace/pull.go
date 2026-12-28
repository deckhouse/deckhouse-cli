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

package workspace

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

const ownerFile = ".d8-owner"

type PullDir struct {
	path string
	info os.FileInfo
	lock string
}

func canonicalDir(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("make path %q absolute: %w", path, err)
	}

	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("resolve symlinks in %q: %w", abs, err)
	}

	return resolved, nil
}

func OpenPull(parent, bundle, source string, dryRun, reset bool) (*PullDir, error) {
	root, err := canonicalDir(parent)
	if err != nil {
		return nil, fmt.Errorf("resolve temporary directory: %w", err)
	}

	if dryRun {
		dir, err := os.MkdirTemp(root, ".d8-mirror-dry-run-")
		if err != nil {
			return nil, fmt.Errorf("create dry-run directory: %w", err)
		}

		return &PullDir{path: dir}, nil
	}

	dest, err := canonicalDir(bundle)
	if err != nil {
		return nil, fmt.Errorf("resolve bundle directory: %w", err)
	}

	id := fmt.Sprintf("%x", sha256.Sum256([]byte(source+"\x00"+dest)))
	dir := filepath.Join(root, ".d8-mirror-pull-"+id)

	rel, err := filepath.Rel(dir, dest)
	if err == nil && filepath.IsLocal(rel) {
		return nil, fmt.Errorf("bundle %s is inside pull directory %s", dest, dir)
	}

	w := &PullDir{path: dir, lock: dir + ".lock"}
	// A long download can outlive the resume window. Never reclaim a lock by age.
	f, err := os.OpenFile(w.lock, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("pull lock %s already exists: check for a running or interrupted pull or use another --tmp-dir", w.lock)
	}

	if err != nil {
		return nil, fmt.Errorf("lock pull directory: %w", err)
	}

	if err = f.Close(); err == nil {
		w.info, err = prepareWorkDir(dir, "d8-mirror-pull-v1 "+id+"\n", reset)
	}

	if err != nil {
		return nil, errors.Join(fmt.Errorf("prepare pull directory %s: %w", dir, err), os.Remove(w.lock))
	}

	return w, nil
}

func prepareWorkDir(dir, owner string, reset bool) (os.FileInfo, error) {
	marker := filepath.Join(dir, ownerFile)

	info, err := os.Lstat(dir)
	if err == nil {
		if !info.IsDir() {
			return nil, fmt.Errorf("%s is not a directory or is a symlink", dir)
		}

		lastAttempt, layouts, err := verifyWorkDir(dir, marker, owner)
		if err != nil {
			return nil, err
		}

		if !reset && time.Since(lastAttempt) <= 24*time.Hour {
			// NewImageLayout recreates this marker only for layouts selected
			// by this attempt. Keep the cached blobs for reuse.
			for _, layout := range layouts {
				if err := os.Remove(layout); err != nil {
					return nil, fmt.Errorf("remove stale OCI layout marker: %w", err)
				}
			}

			return info, nil
		}

		if err = os.RemoveAll(dir); err != nil {
			return nil, fmt.Errorf("reset pull directory: %w", err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("inspect existing pull directory: %w", err)
	}

	if err = os.Mkdir(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create pull directory: %w", err)
	}

	if err = os.WriteFile(marker, []byte(owner), 0o600); err != nil {
		return nil, errors.Join(err, os.Remove(dir))
	}

	info, err = os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect new pull directory: %w", err)
	}

	return info, nil
}

// Verify ownership before either resuming or discarding a previous attempt.
func verifyWorkDir(dir, marker, owner string) (time.Time, []string, error) {
	m, err := os.Lstat(marker)
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("cannot verify d8 ownership: %w", err)
	}

	if !m.Mode().IsRegular() || m.Size() != int64(len(owner)) {
		return time.Time{}, nil, fmt.Errorf("invalid d8 marker %s", marker)
	}

	data, err := os.ReadFile(marker)
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("read d8 ownership marker: %w", err)
	}

	if string(data) != owner {
		return time.Time{}, nil, fmt.Errorf("mismatched d8 marker %s", marker)
	}

	var layouts []string

	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !d.IsDir() && !d.Type().IsRegular() {
			return fmt.Errorf("unexpected file or symlink %s", path)
		}

		if !d.IsDir() && d.Name() == "oci-layout" {
			layouts = append(layouts, path)
		}

		return nil
	})
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("verify pull directory contents: %w", err)
	}

	return m.ModTime(), layouts, nil
}

func (w *PullDir) Finish(success bool) error {
	if w.lock == "" {
		if err := os.RemoveAll(w.path); err != nil {
			return fmt.Errorf("remove dry-run directory: %w", err)
		}

		return nil
	}

	err := w.finishPull(success)

	return errors.Join(err, os.Remove(w.lock))
}

func (w *PullDir) finishPull(success bool) error {
	info, err := os.Lstat(w.path)
	if err != nil {
		return fmt.Errorf("inspect pull directory before cleanup: %w", err)
	}

	if !os.SameFile(info, w.info) {
		return fmt.Errorf("pull directory %s was replaced", w.path)
	}

	if success {
		if err := os.RemoveAll(w.path); err != nil {
			return fmt.Errorf("remove completed pull directory: %w", err)
		}

		return nil
	}

	// Measure the resume window from the end of the last incomplete attempt.
	now := time.Now()
	marker := filepath.Join(w.path, ownerFile)

	m, err := os.Lstat(marker)
	if err != nil {
		return fmt.Errorf("inspect d8 ownership marker: %w", err)
	}

	if !m.Mode().IsRegular() {
		return fmt.Errorf("invalid d8 marker %s", marker)
	}

	if err := os.Chtimes(marker, now, now); err != nil {
		return fmt.Errorf("update pull resume timestamp: %w", err)
	}

	return nil
}

func (w *PullDir) Path() string { return w.path }
