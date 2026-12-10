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
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/child"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
)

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
	dirs := &ateworkerpb.ActorDirs{RootDir: "/var/lib/ate/actors/a"}
	tests := []struct {
		name     string
		volume   *ateworkerpb.StateVolume
		want     actorStorage
		wantCode codes.Code
	}{{
		name: "no volume uses the actor's directories",
		want: actorStorage{upperDir: "/var/lib/ate/actors/a/rootfs-upper"},
	}, {
		name:   "a vhost-user-blk socket holds both, in the guest",
		volume: vhostVolume("/var/lib/ate/state-volumes/a/vhost.sock"),
		want: actorStorage{
			upperOnVolume:   true,
			durableOnVolume: true,
			guest: &guestVolume{
				path:         "/var/lib/ate/state-volumes/a/vhost.sock",
				fstype:       "btrfs",
				mountOptions: []string{"subvol=live"},
			},
		},
	}, {
		name:     "a disk without a filesystem type is rejected",
		volume:   &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK, Path: "/var/lib/ate/state-volumes/a/vhost.sock"},
		wantCode: codes.InvalidArgument,
	}, {
		name:     "a non-disk form is rejected",
		volume:   &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR, Path: "/var/lib/ate/state-volumes/a/mnt"},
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

func TestStateVolumeMarker(t *testing.T) {
	memory := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	rootfs := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	tests := []struct {
		name     string
		storage  actorStorage
		fidelity ateworkerpb.SnapshotFidelity
		want     volumeContents
	}{
		{
			name:     "a disk at ROOTFS holds both, and names the directory of the uppers",
			storage:  actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}, upperLineage: "activation-1"},
			fidelity: rootfs,
			want:     volumeContents{upper: true, durable: true, upperLineage: "activation-1"},
		},
		{
			name:     "a disk at MEMORY is unsynced",
			storage:  actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}, upperLineage: "activation-1"},
			fidelity: memory,
			want:     volumeContents{upper: true, durable: true, unsynced: true, upperLineage: "activation-1"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if name, err := writeStateVolumeMarker(dir, tc.storage, tc.fidelity); err != nil {
				t.Fatalf("writeStateVolumeMarker: %v", err)
			} else if name != stateVolumeMarkerFile {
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

	t.Run("a disk whose directory of uppers is unknown", func(t *testing.T) {
		st := actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}}
		if _, err := writeStateVolumeMarker(t.TempDir(), st, rootfs); err == nil {
			t.Error("writeStateVolumeMarker wrote a marker without the directory of the uppers")
		}
	})

	t.Run("a snapshot without the marker left nothing on a volume", func(t *testing.T) {
		got, err := readStateVolumeMarker(t.TempDir())
		if err != nil || got != (volumeContents{}) {
			t.Errorf("readStateVolumeMarker = %+v, %v; want nothing", got, err)
		}
	})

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
	memory, rootfs, volumes := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	markerDir := func(st actorStorage, f ateworkerpb.SnapshotFidelity) string {
		dir := t.TempDir()
		if _, err := writeStateVolumeMarker(dir, st, f); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	disk := actorStorage{upperOnVolume: true, durableOnVolume: true, guest: &guestVolume{}, upperLineage: "activation-1"}
	onDisk := markerDir(disk, rootfs)
	unsyncedDisk := markerDir(disk, memory)
	durableOnly := markerDir(actorStorage{durableOnVolume: true, guest: &guestVolume{}}, rootfs)
	archives := t.TempDir()

	tests := []struct {
		name     string
		storage  actorStorage
		dir      string
		fidelity ateworkerpb.SnapshotFidelity
		want     volumeContents
		wantCode codes.Code
	}{
		{name: "a disk keeps both", storage: disk, dir: onDisk, want: volumeContents{upper: true, durable: true, upperLineage: "activation-1"}},
		{name: "an unsynced disk snapshot restores at MEMORY", storage: disk, dir: unsyncedDisk, want: volumeContents{upper: true, durable: true, unsynced: true, upperLineage: "activation-1"}},
		{name: "an unsynced disk snapshot cannot restore below MEMORY", storage: disk, dir: unsyncedDisk, fidelity: volumes, wantCode: codes.FailedPrecondition},
		{name: "archived rootfs changes cannot be extracted into a disk", storage: disk, dir: durableOnly, wantCode: codes.FailedPrecondition},
		{name: "a disk needs no rootfs changes below ROOTFS fidelity", storage: disk, dir: durableOnly, fidelity: volumes, want: volumeContents{durable: true}},
		{name: "archives cannot be extracted into a disk", storage: disk, dir: archives, fidelity: volumes, wantCode: codes.FailedPrecondition},
		{name: "archives and no volume", dir: archives},
		{name: "a snapshot taken with a disk cannot restore without one", dir: onDisk, wantCode: codes.FailedPrecondition},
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

func TestGuestStateVolume(t *testing.T) {
	dirs := &ateworkerpb.ActorDirs{RootDir: "/var/lib/ate/actors/a"}
	durableDirs := []kata.GuestDir{
		{Path: "durable-dir/cache", Mode: 0o777},
		{Path: "durable-dir/data", Mode: 0o777},
	}
	wantDiskDirs := append([]kata.GuestDir{{Path: "durable-dir", Mode: 0o755}, {Path: "rootfs-upper", Mode: 0o700}}, durableDirs...)
	keepDirs := []kata.GuestDir{{Path: "durable-dir"}, {Path: "rootfs-upper", Mode: 0o700}, {Path: "durable-dir/cache"}, {Path: "durable-dir/data"}}
	tests := []struct {
		name     string
		fresh    bool
		want     *kata.GuestStateVolume
		wantVM   ch.VmConfig
		wantJSON string
	}{{
		name:     "vhost-user-blk on cold boot",
		fresh:    true,
		want:     &kata.GuestStateVolume{Device: "/dev/vda", Fstype: "btrfs", Options: []string{"subvol=live"}, Dirs: wantDiskDirs},
		wantVM:   ch.VmConfig{Disks: []ch.DiskConfig{{ID: stateVolumeDeviceID, VhostUser: true, VhostSocket: "/var/lib/ate/state-volumes/a/vhost.sock", NumQueues: 1, QueueSize: 128}}},
		wantJSON: `"disks":[{"id":"state-volume","vhost_user":true,"vhost_socket":"/var/lib/ate/state-volumes/a/vhost.sock","num_queues":1,"queue_size":128}]`,
	}, {
		name:     "vhost-user-blk on warm restore preserves modes",
		want:     &kata.GuestStateVolume{Device: "/dev/vda", Fstype: "btrfs", Options: []string{"subvol=live"}, Dirs: keepDirs},
		wantVM:   ch.VmConfig{Disks: []ch.DiskConfig{{ID: stateVolumeDeviceID, VhostUser: true, VhostSocket: "/var/lib/ate/state-volumes/a/vhost.sock", NumQueues: 1, QueueSize: 128}}},
		wantJSON: `"disks":[{"id":"state-volume","vhost_user":true,"vhost_socket":"/var/lib/ate/state-volumes/a/vhost.sock","num_queues":1,"queue_size":128}]`,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := resolveActorStorage(dirs, vhostVolume("/var/lib/ate/state-volumes/a/vhost.sock"))
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.want, st.guestStateVolume([]string{"cache", "data"}, tc.fresh)); diff != "" {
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
}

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

	t.Run("nothing is staged on the host", func(t *testing.T) {
		if err := disk.stageUpper("", false, []string{"app"}); err != nil {
			t.Fatalf("stageUpper: %v", err)
		}
		if entries, err := os.ReadDir(dirs.GetRootDir()); err != nil || len(entries) != 0 {
			t.Errorf("actor root after staging = %v, %v; want it untouched", entries, err)
		}
	})
}

func serveFakePauseVMM(t *testing.T) string {
	t.Helper()
	sock := shortSocketPath(t)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/vmm.ping":
			_, _ = io.WriteString(w, `{"version":"53.0.0"}`)
		case "/api/v1/vm.pause":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { srv.Close() })
	return sock
}

func TestCheckpointWorkload_StateVolumes(t *testing.T) {
	const vhostSock = "/var/lib/ate/state-volumes/test/vhost.sock"
	base := t.TempDir()
	actorRoot := filepath.Join(base, strings.ReplaceAll(t.Name(), "/", "_"))
	dirs := &ateworkerpb.ActorDirs{
		RootDir:                   actorRoot,
		OciBundleDir:              filepath.Join(actorRoot, "bundle"),
		CheckpointDir:             filepath.Join(actorRoot, "checkpoint"),
		RestoreDir:                filepath.Join(actorRoot, "restore"),
		DurableDirVolumeMountsDir: filepath.Join(actorRoot, "durable"),
		SystemInfoVolumeRootsDir:  filepath.Join(actorRoot, "sysinfo"),
		ExternalVolumeMountsDir:   filepath.Join(actorRoot, "volumes"),
		SandboxAssetsDir:          filepath.Join(actorRoot, "assets"),
	}
	if err := os.MkdirAll(filepath.Join(dirs.DurableDirVolumeMountsDir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}

	pipeR, pipeW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", "cat >/dev/null")
	cmd.Stdin = pipeR
	chProc, err := child.Start(cmd)
	_ = pipeR.Close()
	if err != nil {
		_ = pipeW.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pipeW.Close()
		chProc.Stop()
	})
	vol := vhostVolume(vhostSock)
	storage, err := resolveActorStorage(dirs, vol)
	if err != nil {
		t.Fatal(err)
	}
	storage, err = storage.withUpperLineage("act-42", volumeContents{}, false)
	if err != nil {
		t.Fatal(err)
	}
	agent, _ := agentRecordingDestroy(t, func() { _ = pipeW.Close() })
	s := &AteWorkerService{
		locks:       actorlock.New(),
		inFlight:    actorlock.NewInFlight(),
		actors:      map[string]*hostedActor{testActor.UID: {attribution: testActor, usage: testActivation()}},
		tunnel:      testTunnel(t),
		actorLogger: actorlog.NewActorLogger(io.Discard, false),
		bootID:      "boot-1",
	}
	s.setRunningVM(testActor.UID, &runningActor{chProc: chProc, guestAgent: agent, storage: storage, apiSocket: serveFakePauseVMM(t)})

	spec := &ateworkerpb.WorkloadSpec{Containers: []*ateworkerpb.Container{{
		Name:                   "app",
		DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{{Name: "data", MountPath: "/data"}},
	}}}
	resp, err := s.CheckpointWorkload(t.Context(), &ateworkerpb.CheckpointWorkloadRequest{
		Atespace:    testActor.Ref.Atespace,
		ActorName:   testActor.Ref.Name,
		ActorUid:    testActor.UID,
		Spec:        spec,
		ActorDirs:   dirs,
		Fidelity:    ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		StateVolume: vol,
	})
	if err != nil {
		t.Fatalf("CheckpointWorkload: %v", err)
	}
	if !resp.GetOnStateVolume() {
		t.Error("OnStateVolume = false, want true")
	}
	if diff := cmp.Diff([]string{stateVolumeMarkerFile}, resp.GetSnapshotFiles()); diff != "" {
		t.Errorf("SnapshotFiles (-want +got):\n%s", diff)
	}
	gotContents, err := readStateVolumeMarker(dirs.CheckpointDir)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(volumeContents{upper: true, durable: true, upperLineage: "act-42"}, gotContents, cmp.AllowUnexported(volumeContents{})); diff != "" {
		t.Errorf("marker contents (-want +got):\n%s", diff)
	}
}
