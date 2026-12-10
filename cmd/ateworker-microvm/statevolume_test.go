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
	"slices"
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

func imageVolume(path string) *ateworkerpb.StateVolume {
	return &ateworkerpb.StateVolume{
		Form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE,
		Path:         path,
		Fstype:       "ext4",
		MountOptions: []string{"dax", "noatime"},
	}
}

var cmpStorage = cmp.AllowUnexported(actorStorage{}, guestVolume{})

func TestResolveActorStorage(t *testing.T) {
	tests := []struct {
		name     string
		volume   *ateworkerpb.StateVolume
		want     actorStorage
		wantCode codes.Code
	}{{
		name: "no volume uses the actor's directories",
	}, {
		name:   "an image holds the durable-dir volumes, in the guest",
		volume: imageVolume("/var/lib/ate/state-volumes/a/data.img"),
		want: actorStorage{
			durableOnVolume: true,
			guest: &guestVolume{
				path:         "/var/lib/ate/state-volumes/a/data.img",
				fstype:       "ext4",
				mountOptions: []string{"dax", "noatime"},
			},
		},
	}, {
		name:     "an image without a filesystem type is rejected",
		volume:   &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE, Path: "/var/lib/ate/state-volumes/a/data.img"},
		wantCode: codes.InvalidArgument,
	}, {
		name:     "a non-image form is rejected",
		volume:   &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR, Path: "/var/lib/ate/state-volumes/a/mnt"},
		wantCode: codes.InvalidArgument,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveActorStorage(tc.volume)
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
		{name: "an image at ROOTFS is synced", storage: actorStorage{durableOnVolume: true, guest: &guestVolume{}}, fidelity: rootfs, want: volumeContents{durable: true}},
		{name: "an image at MEMORY is unsynced", storage: actorStorage{durableOnVolume: true, guest: &guestVolume{}}, fidelity: memory, want: volumeContents{durable: true, unsynced: true}},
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
	memory, rootfs := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	markerDir := func(st actorStorage, f ateworkerpb.SnapshotFidelity) string {
		dir := t.TempDir()
		if _, err := writeStateVolumeMarker(dir, st, f); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	image := actorStorage{durableOnVolume: true, guest: &guestVolume{}}
	durableOnly := markerDir(image, rootfs)
	unsyncedImage := markerDir(image, memory)
	archives := t.TempDir()

	tests := []struct {
		name     string
		storage  actorStorage
		dir      string
		fidelity ateworkerpb.SnapshotFidelity
		want     volumeContents
		wantCode codes.Code
	}{
		{name: "an image keeps the durable-dir volumes", storage: image, dir: durableOnly, want: volumeContents{durable: true}},
		{name: "an unsynced image snapshot restores at MEMORY", storage: image, dir: unsyncedImage, want: volumeContents{durable: true, unsynced: true}},
		{name: "an unsynced image snapshot cannot restore below MEMORY", storage: image, dir: unsyncedImage, fidelity: rootfs, wantCode: codes.FailedPrecondition},
		{name: "archives cannot be extracted into an image", storage: image, dir: archives, wantCode: codes.FailedPrecondition},
		{name: "archives and no volume", dir: archives},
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

func TestGuestStateVolume(t *testing.T) {
	durableDirs := []kata.GuestDir{
		{Path: "durable-dir/cache", Mode: 0o777},
		{Path: "durable-dir/data", Mode: 0o777},
	}
	wantDirs := append([]kata.GuestDir{{Path: "durable-dir", Mode: 0o755}}, durableDirs...)
	keepDirs := []kata.GuestDir{{Path: "durable-dir"}, {Path: "durable-dir/cache"}, {Path: "durable-dir/data"}}
	tests := []struct {
		name     string
		fresh    bool
		want     *kata.GuestStateVolume
		wantVM   ch.VmConfig
		wantJSON string
	}{{
		name:     "image on cold boot",
		fresh:    true,
		want:     &kata.GuestStateVolume{Device: "/dev/pmem1", Fstype: "ext4", Options: []string{"dax", "noatime"}, Dirs: wantDirs},
		wantVM:   ch.VmConfig{Pmem: []ch.PmemConfig{{ID: stateVolumeDeviceID, File: "/var/lib/ate/state-volumes/a/data.img"}}},
		wantJSON: `"pmem":[{"id":"state-volume","file":"/var/lib/ate/state-volumes/a/data.img"}]`,
	}, {
		name:     "image on warm restore preserves modes",
		want:     &kata.GuestStateVolume{Device: "/dev/pmem1", Fstype: "ext4", Options: []string{"dax", "noatime"}, Dirs: keepDirs},
		wantVM:   ch.VmConfig{Pmem: []ch.PmemConfig{{ID: stateVolumeDeviceID, File: "/var/lib/ate/state-volumes/a/data.img"}}},
		wantJSON: `"pmem":[{"id":"state-volume","file":"/var/lib/ate/state-volumes/a/data.img"}]`,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := resolveActorStorage(imageVolume("/var/lib/ate/state-volumes/a/data.img"))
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
	const imagePath = "/var/lib/ate/state-volumes/test/data.img"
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
	upperFS, _ := kata.UpperWorkDirs(rootfsUpperDir(dirs), "app")
	if err := os.MkdirAll(upperFS, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upperFS, "upper.txt"), []byte("u"), 0o600); err != nil {
		t.Fatal(err)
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
	vol := imageVolume(imagePath)
	storage, err := resolveActorStorage(vol)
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
	if !slices.Contains(resp.GetSnapshotFiles(), "rootfs-upper-app.tar") {
		t.Errorf("SnapshotFiles = %v, want rootfs-upper-app.tar", resp.GetSnapshotFiles())
	}
	if slices.Contains(resp.GetSnapshotFiles(), "durable-dir-data.tar") {
		t.Errorf("SnapshotFiles = %v, unexpected durable-dir-data.tar", resp.GetSnapshotFiles())
	}
	if _, err := os.Stat(rootfsUpperDir(dirs)); !os.IsNotExist(err) {
		t.Errorf("host rootfs upper = %v, want removed after teardown", err)
	}
	gotContents, err := readStateVolumeMarker(dirs.CheckpointDir)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(volumeContents{durable: true}, gotContents, cmp.AllowUnexported(volumeContents{})); diff != "" {
		t.Errorf("marker contents (-want +got):\n%s", diff)
	}
}
