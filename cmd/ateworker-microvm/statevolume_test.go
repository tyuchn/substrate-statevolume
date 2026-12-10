//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
)

func hostDirVolume(path string) *ateworkerpb.StateVolume {
	return &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR, Path: path}
}

func TestResolveActorStorage(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{
		RootDir:                   "/var/lib/ate/actors/a",
		DurableDirVolumeMountsDir: "/var/lib/ate/actors/a/durable-dir",
	}
	tests := []struct {
		name     string
		volume   *ateworkerpb.StateVolume
		want     actorStorage
		wantCode codes.Code
	}{{
		name: "no volume uses the actor's directories",
		want: actorStorage{upperDir: "/var/lib/ate/actors/a/rootfs-upper", durableDir: "/var/lib/ate/actors/a/durable-dir"},
	}, {
		name:   "a host directory holds both",
		volume: hostDirVolume("/var/lib/ate/state-volumes/a/mnt"),
		want: actorStorage{
			volumeRoot: "/var/lib/ate/state-volumes/a/mnt",
			upperDir:   "/var/lib/ate/state-volumes/a/mnt/rootfs-upper",
			durableDir: "/var/lib/ate/state-volumes/a/mnt/durable-dir",
			onVolume:   true,
		},
	}, {
		name:     "an unknown form is rejected",
		volume:   &ateworkerpb.StateVolume{Path: "/var/lib/ate/state-volumes/a/mnt"},
		wantCode: codes.InvalidArgument,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveActorStorage(dirs, tc.volume)
			if apierror.Code(err) != tc.wantCode {
				t.Fatalf("resolveActorStorage error = %v, want code %v", err, tc.wantCode)
			}
			if got != tc.want {
				t.Errorf("resolveActorStorage = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// The container specs and the guest share take the durable-dir volumes from
// ActorDirs, so an actor on a state volume must get the volume's directory
// there and nothing else changed.
func TestActorStorageActorDirs(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{RootDir: "/root", DurableDirVolumeMountsDir: "/root/durable-dir", OciBundleDir: "/root/bundles"}
	if got := (actorStorage{durableDir: "/root/durable-dir"}).actorDirs(dirs); got != dirs {
		t.Errorf("actorDirs without a volume returned a copy, want the request's dirs")
	}
	got := actorStorage{durableDir: "/vol/durable-dir", onVolume: true}.actorDirs(dirs)
	if got.GetDurableDirVolumeMountsDir() != "/vol/durable-dir" || got.GetOciBundleDir() != "/root/bundles" {
		t.Errorf("actorDirs on a volume = %v, want only the durable-dir volumes dir replaced", got)
	}
	if dirs.GetDurableDirVolumeMountsDir() != "/root/durable-dir" {
		t.Errorf("actorDirs changed the request's dirs")
	}
}

func TestPrepareVolumeDirs(t *testing.T) {
	newStorage := func(t *testing.T) actorStorage {
		st, err := resolveActorStorage(&ateworkerpb.ActorDirs{}, hostDirVolume(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}

	t.Run("creates the directories", func(t *testing.T) {
		st := newStorage(t)
		if err := st.prepareVolumeDirs([]string{"data"}, false); err != nil {
			t.Fatalf("prepareVolumeDirs: %v", err)
		}
		if _, err := os.Stat(st.upperDir); err != nil {
			t.Errorf("rootfs upper dir: %v", err)
		}
		info, err := os.Stat(filepath.Join(st.durableDir, "data"))
		if err != nil {
			t.Fatalf("durable-dir volume: %v", err)
		}
		if got := info.Mode().Perm(); got != 0o777 {
			t.Errorf("durable-dir volume mode = %o, want 777", got)
		}
	})

	t.Run("keeps what the volume holds", func(t *testing.T) {
		st := newStorage(t)
		file := filepath.Join(st.durableDir, "data", "kept")
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := st.prepareVolumeDirs([]string{"data"}, false); err != nil {
			t.Fatalf("prepareVolumeDirs: %v", err)
		}
		if _, err := os.Stat(file); err != nil {
			t.Errorf("file on the volume after prepare: %v", err)
		}
		if info, _ := os.Stat(filepath.Dir(file)); info.Mode().Perm() != 0o700 {
			t.Errorf("existing durable-dir volume mode = %o, want it left at 700", info.Mode().Perm())
		}
	})

	t.Run("empties the durable-dir volumes", func(t *testing.T) {
		st := newStorage(t)
		file := filepath.Join(st.durableDir, "data", "stale")
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := st.prepareVolumeDirs([]string{"data"}, true); err != nil {
			t.Fatalf("prepareVolumeDirs: %v", err)
		}
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Errorf("stale file after emptying: stat = %v, want it removed", err)
		}
		if _, err := os.Stat(filepath.Dir(file)); err != nil {
			t.Errorf("durable-dir volume after emptying: %v", err)
		}
	})

	// The guest can replace a volume directory with a symlink. Following it
	// would let the next activation serve, or chmod, a directory outside the
	// volume.
	t.Run("rejects a volume directory replaced by a symlink", func(t *testing.T) {
		for _, link := range []string{"durable-dir/data", "durable-dir", "rootfs-upper"} {
			t.Run(link, func(t *testing.T) {
				st := newStorage(t)
				victim := t.TempDir()
				target := filepath.Join(st.volumeRoot, link)
				if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(victim, target); err != nil {
					t.Fatal(err)
				}
				if err := st.prepareVolumeDirs([]string{"data"}, false); err == nil {
					t.Fatalf("prepareVolumeDirs accepted symlink %q", link)
				}
				if info, _ := os.Stat(victim); info.Mode().Perm() == 0o777 {
					t.Errorf("the symlink's target was chmodded")
				}
			})
		}
	})

	t.Run("does nothing without a volume", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "durable-dir")
		st := actorStorage{upperDir: filepath.Join(t.TempDir(), "upper"), durableDir: dir}
		if err := st.prepareVolumeDirs([]string{"data"}, true); err != nil {
			t.Fatalf("prepareVolumeDirs: %v", err)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("durable-dir volumes dir: stat = %v, want it left to atelet", err)
		}
	})
}

func TestRestoresFromVolume(t *testing.T) {
	marked := t.TempDir()
	if _, err := writeStateVolumeMarker(marked, hostDirVolume("/var/lib/ate/state-volumes/a/mnt")); err != nil {
		t.Fatal(err)
	}
	unmarked := t.TempDir()
	onVolume := actorStorage{onVolume: true}

	tests := []struct {
		name     string
		storage  actorStorage
		dir      string
		want     bool
		wantCode codes.Code
	}{
		{name: "a snapshot taken with a volume uses the volume", storage: onVolume, dir: marked, want: true},
		{name: "a snapshot with archives is extracted into the volume", storage: onVolume, dir: unmarked},
		{name: "a snapshot with archives and no volume", dir: unmarked},
		{name: "a snapshot taken with a volume cannot restore without one", dir: marked, wantCode: codes.FailedPrecondition},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.storage.restoresFromVolume(tc.dir)
			if apierror.Code(err) != tc.wantCode {
				t.Fatalf("restoresFromVolume error = %v, want code %v", err, tc.wantCode)
			}
			if got != tc.want {
				t.Errorf("restoresFromVolume = %v, want %v", got, tc.want)
			}
		})
	}
}

// A failed restore must not delete rootfs changes the state volume holds: the
// retry has no archive to restore them from.
func TestCleanupFailedRestoreKeepsUpperOnVolume(t *testing.T) {
	st, err := resolveActorStorage(&ateworkerpb.ActorDirs{}, hostDirVolume(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(st.upperDir, "app", "fs", "kept")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirs := &ateworkerpb.ActorDirs{OciBundleDir: t.TempDir()}
	(&AteWorkerService{}).cleanupFailedRestoreRootfs(t.Context(), "5b0a3c2e-6f0d-4f1c-9a55-2f1f6f2d9c11", dirs, st)
	if _, err := os.Stat(file); err != nil {
		t.Errorf("rootfs upper on the volume after cleanup: %v", err)
	}
}
