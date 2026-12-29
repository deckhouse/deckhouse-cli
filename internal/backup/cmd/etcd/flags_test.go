/*
Copyright 2024 Flant JSC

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

package etcd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSnapshotFilePath(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "snapshot.db")
	now := time.Date(2026, 12, 29, 15, 30, 0, 123456789, time.FixedZone("MSK", 3*3600))
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"positional", []string{file}, file},
		{"file", []string{"--file", file}, file},
		{"directory", []string{"--directory", dir}, filepath.Join(dir, "etcd-backup-2026-12-29T12-30-00.123456789Z.db")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := NewCommand()
			if err := cmd.ParseFlags(tc.args); err != nil {
				t.Fatal(err)
			}
			got, err := snapshotFilePath(cmd, cmd.Flags().Args(), now)
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestInvalidSnapshotDestination(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "specify a snapshot file path"},
		{[]string{"a", "b"}, "at most 1"},
		{[]string{"--file", "a", "--directory", dir}, "if any flags in the group"},
		{[]string{"a", "--file", "b"}, "cannot combine"},
		{[]string{"a", "--directory", dir}, "cannot combine"},
		{[]string{dir}, "expected a snapshot file path"},
		{[]string{"--file", dir}, "expected a snapshot file path"},
		{[]string{"--file="}, "expected a snapshot file path"},
		{[]string{"missing/"}, "expected a snapshot file path"},
		{[]string{"--directory="}, "requires a directory path"},
	} {
		cmd := NewCommand()
		cmd.SetArgs(append([]string{}, tc.args...))
		if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("args %q: got %v, want error containing %q", tc.args, err, tc.want)
		}
	}
}

func TestCreateSnapshotDirectories(t *testing.T) {
	for _, flag := range []string{"--file", "--directory"} {
		t.Run(flag, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "nested", "backups")
			path := dir
			if flag == "--file" {
				path = filepath.Join(dir, "snapshot.db")
			}
			config := filepath.Join(root, "invalid-config")
			if err := os.WriteFile(config, []byte("["), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := NewCommand()
			cmd.Flags().String("kubeconfig", config, "")
			cmd.Flags().String("context", "", "")
			cmd.SetArgs([]string{flag, path})
			if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "Failed to setup Kubernetes client") {
				t.Fatalf("expected invalid kubeconfig error, got %v", err)
			}
			if info, err := os.Stat(dir); err != nil || !info.IsDir() {
				t.Fatalf("expected directory %q, got %v", dir, err)
			}
		})
	}
}
