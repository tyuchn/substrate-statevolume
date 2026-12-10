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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
)

func hostDirVolume(path string) *ateworkerpb.StateVolume {
	return &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR, Path: path}
}

func imageVolume(path string) *ateworkerpb.StateVolume {
	return &ateworkerpb.StateVolume{
		Form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE,
		Path:         path,
		Fstype:       "ext4",
		MountOptions: []string{"dax", "noatime"},
	}
}

func vhostVolume(path string) *ateworkerpb.StateVolume {
	return &ateworkerpb.StateVolume{
		Form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK,
		Path:         path,
		Fstype:       "btrfs",
		MountOptions: []string{"subvol=live"},
	}
}

var cmpStorage = cmp.AllowUnexported(actorStorage{}, guestVolume{})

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
			upperDir:        "/var/lib/ate/state-volumes/a/mnt/rootfs-upper",
			durableDir:      "/var/lib/ate/state-volumes/a/mnt/durable-dir",
			upperOnVolume:   true,
			durableOnVolume: true,
		},
	}, {
		name:   "an image holds the durable-dir volumes, in the guest",
		volume: imageVolume("/var/lib/ate/state-volumes/a/data.img"),
		want: actorStorage{
			upperDir:        "/var/lib/ate/actors/a/rootfs-upper",
			durableOnVolume: true,
			guest: &guestVolume{
				form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE,
				path:         "/var/lib/ate/state-volumes/a/data.img",
				fstype:       "ext4",
				mountOptions: []string{"dax", "noatime"},
			},
		},
	}, {
		name:   "a vhost-user-blk socket holds both, in the guest",
		volume: vhostVolume("/var/lib/ate/state-volumes/a/vhost.sock"),
		want: actorStorage{
			upperOnVolume:   true,
			durableOnVolume: true,
			guest: &guestVolume{
				form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK,
				path:         "/var/lib/ate/state-volumes/a/vhost.sock",
				fstype:       "btrfs",
				mountOptions: []string{"subvol=live"},
			},
		},
	}, {
		name:     "an image without a filesystem type is rejected",
		volume:   &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE, Path: "/var/lib/ate/state-volumes/a/data.img"},
		wantCode: codes.InvalidArgument,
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
			if diff := cmp.Diff(tc.want, got, cmpStorage); diff != "" {
				t.Errorf("resolveActorStorage (-want +got):\n%s", diff)
			}
		})
	}
}

// The container specs and the guest share take the durable-dir volumes from
// ActorDirs, so an actor on a state volume the host mounts must get the
// volume's directory there and nothing else changed.
func TestActorStorageActorDirs(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{RootDir: "/root", DurableDirVolumeMountsDir: "/root/durable-dir", OciBundleDir: "/root/bundles"}
	if got := (actorStorage{durableDir: "/root/durable-dir"}).actorDirs(dirs); got != dirs {
		t.Errorf("actorDirs without a volume returned a copy, want the request's dirs")
	}
	if got := (actorStorage{durableOnVolume: true, guest: &guestVolume{}}).actorDirs(dirs); got != dirs {
		t.Errorf("actorDirs for a volume the guest mounts returned a copy, want the request's dirs")
	}
	got := actorStorage{durableDir: "/vol/durable-dir", durableOnVolume: true}.actorDirs(dirs)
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
		st := newStorage(t)
		victim := t.TempDir()
		if err := os.MkdirAll(st.durableDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(victim, filepath.Join(st.durableDir, "data")); err != nil {
			t.Fatal(err)
		}
		if err := st.prepareVolumeDirs([]string{"data"}, false); err == nil {
			t.Fatal("prepareVolumeDirs accepted a symlink as a durable-dir volume")
		}
		if info, _ := os.Stat(victim); info.Mode().Perm() == 0o777 {
			t.Errorf("the symlink's target was chmodded")
		}
	})

	// The host never mounts a volume the guest mounts, so it has nothing to
	// create there, and the actor's own rootfs upper directory is staged later.
	t.Run("does nothing for a volume the guest mounts", func(t *testing.T) {
		root := t.TempDir()
		st, err := resolveActorStorage(&ateworkerpb.ActorDirs{RootDir: root}, imageVolume(filepath.Join(root, "data.img")))
		if err != nil {
			t.Fatal(err)
		}
		if err := st.prepareVolumeDirs([]string{"data"}, true); err != nil {
			t.Fatalf("prepareVolumeDirs: %v", err)
		}
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
			t.Errorf("actor root after prepare = %v, %v; want it untouched", entries, err)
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

// The marker lists what the volume holds, so a restore knows which archives
// the snapshot left out.
func TestStateVolumeMarker(t *testing.T) {
	tests := []struct {
		name    string
		storage actorStorage
		want    volumeContents
	}{
		{name: "a host directory holds both", storage: actorStorage{upperOnVolume: true, durableOnVolume: true}, want: volumeContents{upper: true, durable: true}},
		{name: "an image holds the durable-dir volumes", storage: actorStorage{durableOnVolume: true, guest: &guestVolume{}}, want: volumeContents{durable: true}},
		{
			name:    "a disk holds both, and the marker names the directory of the uppers",
			storage: actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}, upperLineage: "activation-1"},
			want:    volumeContents{upper: true, durable: true, upperLineage: "activation-1"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			name, err := writeStateVolumeMarker(dir, tc.storage)
			if err != nil {
				t.Fatalf("writeStateVolumeMarker: %v", err)
			}
			if name != stateVolumeMarkerFile {
				t.Errorf("marker file = %q, want %q", name, stateVolumeMarkerFile)
			}
			got, err := readStateVolumeMarker(dir)
			if err != nil {
				t.Fatalf("readStateVolumeMarker: %v", err)
			}
			if got != tc.want {
				t.Errorf("readStateVolumeMarker = %+v, want %+v", got, tc.want)
			}
		})
	}

	// A restore could not find the uppers of a snapshot that does not name
	// their directory.
	t.Run("a disk whose directory of uppers is unknown", func(t *testing.T) {
		st := actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}}
		if _, err := writeStateVolumeMarker(t.TempDir(), st); err == nil {
			t.Error("writeStateVolumeMarker wrote a marker without the directory of the uppers")
		}
	})

	t.Run("a snapshot without the marker left nothing on a volume", func(t *testing.T) {
		got, err := readStateVolumeMarker(t.TempDir())
		if err != nil || got != (volumeContents{}) {
			t.Errorf("readStateVolumeMarker = %+v, %v; want nothing", got, err)
		}
	})

	// A newer worker may leave something else on the volume. Restoring
	// without it would silently drop that state.
	t.Run("an unknown entry is an error", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, stateVolumeMarkerFile), []byte("durable-dir\nmemory\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readStateVolumeMarker(dir); err == nil {
			t.Error("readStateVolumeMarker accepted an entry it does not know")
		}
	})
}

func TestRestoresFromVolume(t *testing.T) {
	markerDir := func(st actorStorage) string {
		dir := t.TempDir()
		if _, err := writeStateVolumeMarker(dir, st); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	hostDir := actorStorage{upperOnVolume: true, durableOnVolume: true}
	image := actorStorage{durableOnVolume: true, guest: &guestVolume{}}
	disk := actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}, upperLineage: "activation-1"}
	both, durableOnly, archives := markerDir(hostDir), markerDir(image), t.TempDir()
	onDisk := markerDir(disk)
	memory, volumes := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES

	tests := []struct {
		name    string
		storage actorStorage
		dir     string
		// fidelity is the restore's. MEMORY when unset.
		fidelity ateworkerpb.SnapshotFidelity
		want     volumeContents
		wantCode codes.Code
	}{
		{name: "a host directory keeps what the snapshot left on it", storage: hostDir, dir: both, want: volumeContents{upper: true, durable: true}},
		{name: "archives are extracted into a host directory", storage: hostDir, dir: archives},
		{name: "a host directory takes the rootfs changes an image snapshot archived", storage: hostDir, dir: durableOnly, want: volumeContents{durable: true}},
		{name: "an image keeps the durable-dir volumes", storage: image, dir: durableOnly, want: volumeContents{durable: true}},
		{name: "archives cannot be extracted into an image", storage: image, dir: archives, wantCode: codes.FailedPrecondition},
		{name: "an image does not hold the rootfs changes a snapshot left on a volume", storage: image, dir: both, wantCode: codes.FailedPrecondition},
		{name: "a disk keeps both", storage: disk, dir: onDisk, want: volumeContents{upper: true, durable: true, upperLineage: "activation-1"}},
		{name: "archived rootfs changes cannot be extracted into a disk", storage: disk, dir: durableOnly, wantCode: codes.FailedPrecondition},
		{name: "a disk needs no rootfs changes below ROOTFS fidelity", storage: disk, dir: durableOnly, fidelity: volumes, want: volumeContents{durable: true}},
		{name: "archives cannot be extracted into a disk", storage: disk, dir: archives, fidelity: volumes, wantCode: codes.FailedPrecondition},
		{name: "archives and no volume", dir: archives},
		{name: "a snapshot taken with a volume cannot restore without one", dir: both, wantCode: codes.FailedPrecondition},
		{name: "a snapshot taken with an image cannot restore without one", dir: durableOnly, wantCode: codes.FailedPrecondition},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fidelity := tc.fidelity
			if fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
				fidelity = memory
			}
			got, err := tc.storage.restoresFromVolume(tc.dir, fidelity)
			if apierror.Code(err) != tc.wantCode {
				t.Fatalf("restoresFromVolume error = %v, want code %v", err, tc.wantCode)
			}
			if got != tc.want {
				t.Errorf("restoresFromVolume = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// The guest mounts the volume at a fixed path and creates one directory per
// durable-dir volume on it, where the container specs then bind from.
func TestGuestStateVolume(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{RootDir: "/var/lib/ate/actors/a", DurableDirVolumeMountsDir: "/var/lib/ate/actors/a/durable-dir"}
	durableDirs := []kata.GuestDir{
		{Path: "durable-dir/cache", Mode: 0o777},
		{Path: "durable-dir/data", Mode: 0o777},
	}
	wantDirs := append([]kata.GuestDir{{Path: "durable-dir", Mode: 0o755}}, durableDirs...)
	// A disk also holds the rootfs uppers, which only root may read.
	wantDiskDirs := append([]kata.GuestDir{{Path: "durable-dir", Mode: 0o755}, {Path: "rootfs-upper", Mode: 0o700}}, durableDirs...)
	tests := []struct {
		name   string
		volume *ateworkerpb.StateVolume
		want   *kata.GuestStateVolume
		// wantVM holds the devices the volume adds to the VM, and wantJSON
		// is how cloud-hypervisor reads them.
		wantVM   ch.VmConfig
		wantJSON string
	}{{
		name:     "image",
		volume:   imageVolume("/var/lib/ate/state-volumes/a/data.img"),
		want:     &kata.GuestStateVolume{Device: "/dev/pmem1", Pmem: true, Fstype: "ext4", Options: []string{"dax", "noatime"}, Dirs: wantDirs},
		wantVM:   ch.VmConfig{Pmem: []ch.PmemConfig{{ID: stateVolumeDeviceID, File: "/var/lib/ate/state-volumes/a/data.img"}}},
		wantJSON: `"pmem":[{"id":"state-volume","file":"/var/lib/ate/state-volumes/a/data.img"}]`,
	}, {
		name:     "vhost-user-blk",
		volume:   vhostVolume("/var/lib/ate/state-volumes/a/vhost.sock"),
		want:     &kata.GuestStateVolume{Device: "/dev/vda", Fstype: "btrfs", Options: []string{"subvol=live"}, Dirs: wantDiskDirs},
		wantVM:   ch.VmConfig{Disks: []ch.DiskConfig{{ID: stateVolumeDeviceID, VhostUser: true, VhostSocket: "/var/lib/ate/state-volumes/a/vhost.sock", NumQueues: 1, QueueSize: 128}}},
		wantJSON: `"disks":[{"id":"state-volume","vhost_user":true,"vhost_socket":"/var/lib/ate/state-volumes/a/vhost.sock","num_queues":1,"queue_size":128}]`,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := resolveActorStorage(dirs, tc.volume)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.want, st.guestStateVolume([]string{"cache", "data"})); diff != "" {
				t.Errorf("guestStateVolume (-want +got):\n%s", diff)
			}
			if got, want := st.guestDurableDir(), "/run/kata-containers/sandbox/state-volume/durable-dir"; got != want {
				t.Errorf("guestDurableDir = %q, want %q", got, want)
			}
			var cfg ch.VmConfig
			st.guest.addDevice(&cfg)
			if diff := cmp.Diff(tc.wantVM, cfg); diff != "" {
				t.Errorf("VM devices (-want +got):\n%s", diff)
			}
			if b, err := json.Marshal(cfg); err != nil || !strings.Contains(string(b), tc.wantJSON) {
				t.Errorf("VmConfig JSON = %s, %v; want it to contain %s", b, err, tc.wantJSON)
			}
		})
	}

	t.Run("host directory", func(t *testing.T) {
		st, err := resolveActorStorage(dirs, hostDirVolume("/var/lib/ate/state-volumes/a/mnt"))
		if err != nil {
			t.Fatal(err)
		}
		if v := st.guestStateVolume([]string{"data"}); v != nil {
			t.Errorf("guestStateVolume = %+v, want none", v)
		}
		if got := st.guestDurableDir(); got != "" {
			t.Errorf("guestDurableDir = %q, want the share", got)
		}
	})
}

// The guest overlays each rootfs on a disk it mounts, in a directory of
// uppers per run of pristine boots: the host cannot empty the old one.
func TestGuestUpper(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{RootDir: t.TempDir()}
	disk, err := resolveActorStorage(dirs, vhostVolume("/var/lib/ate/state-volumes/a/vhost.sock"))
	if err != nil {
		t.Fatal(err)
	}
	kept := volumeContents{upper: true, durable: true, upperLineage: "activation-1"}
	tests := []struct {
		name          string
		activationUID string
		kept          volumeContents
		keep          bool
		wantLineage   string
		wantCode      codes.Code
	}{
		{name: "a pristine boot starts a directory named after the activation", activationUID: "activation-2", kept: kept, wantLineage: "activation-2"},
		{name: "a restore that keeps the uppers continues the snapshot's", activationUID: "activation-2", kept: kept, keep: true, wantLineage: "activation-1"},
		{name: "a snapshot that names no directory", activationUID: "activation-2", kept: volumeContents{upper: true}, keep: true, wantCode: codes.InvalidArgument},
		{name: "a snapshot that names a path", activationUID: "activation-2", kept: volumeContents{upper: true, upperLineage: "../durable-dir"}, keep: true, wantCode: codes.InvalidArgument},
		{name: "a pristine boot without an activation", wantCode: codes.InvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := disk.withUpperLineage(tc.activationUID, tc.kept, tc.keep)
			if apierror.Code(err) != tc.wantCode {
				t.Fatalf("withUpperLineage = %v, want code %v", err, tc.wantCode)
			}
			if tc.wantCode != codes.OK {
				return
			}
			base := "/run/kata-containers/sandbox/state-volume/rootfs-upper/" + tc.wantLineage + "/app"
			want := &kata.GuestOverlay{UpperDir: base + "/fs", WorkDir: base + "/work"}
			if diff := cmp.Diff(want, st.guestOverlay("app")); diff != "" {
				t.Errorf("guestOverlay (-want +got):\n%s", diff)
			}
		})
	}

	// The host has nothing to stage for uppers the guest holds.
	t.Run("nothing is staged on the host", func(t *testing.T) {
		if err := disk.stageUpper("", false, []string{"app"}); err != nil {
			t.Fatalf("stageUpper: %v", err)
		}
		if entries, err := os.ReadDir(dirs.GetRootDir()); err != nil || len(entries) != 0 {
			t.Errorf("actor root after staging = %v, %v; want it untouched", entries, err)
		}
	})

	// The host overlays the rootfs for the other forms, whatever the
	// activation.
	for name, volume := range map[string]*ateworkerpb.StateVolume{
		"host directory": hostDirVolume("/var/lib/ate/state-volumes/a/mnt"),
		"image":          imageVolume("/var/lib/ate/state-volumes/a/data.img"),
		"no volume":      nil,
	} {
		t.Run(name, func(t *testing.T) {
			st, err := resolveActorStorage(dirs, volume)
			if err != nil {
				t.Fatal(err)
			}
			st, err = st.withUpperLineage("", volumeContents{}, false)
			if err != nil {
				t.Fatalf("withUpperLineage: %v", err)
			}
			if o := st.guestOverlay("app"); o != nil {
				t.Errorf("guestOverlay = %+v, want none", o)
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
