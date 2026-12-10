// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/utils/clock"
)

const (
	testVolumeHandle = "vol-1"
	testVolumePath   = "/var/lib/ate/state-volumes/" + pluginActorUID + "/mnt"
)

// fakeStateVolumePlugin is a node state volume plugin that records its calls
// and returns a host directory.
type fakeStateVolumePlugin struct {
	statevolume.NodeProviderClient

	mu sync.Mutex
	// calls lists the RPCs received, in order.
	calls    []string
	prepares []*statevolume.PrepareVolumeRequest
	flushes  []*statevolume.FlushVolumeRequest
	releases []*statevolume.ReleaseVolumeRequest
	forms    []statevolume.VolumeForm
	// attachment, if set, replaces the host directory PrepareVolume returns.
	attachment *statevolume.VolumeAttachment
	// prepareErr, if set, fails every PrepareVolume.
	prepareErr error
	// restorePoints is whether FlushVolume records the restore point it is
	// asked for.
	restorePoints bool
	// flushErr, if set, fails every FlushVolume.
	flushErr error
	// releaseErr, if set, fails every ReleaseVolume.
	releaseErr error
}

func (f *fakeStateVolumePlugin) GetCapabilities(_ context.Context, _ *statevolume.GetCapabilitiesRequest, _ ...grpc.CallOption) (*statevolume.GetCapabilitiesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &statevolume.GetCapabilitiesResponse{SupportedForms: slices.Clone(f.forms)}, nil
}

func (f *fakeStateVolumePlugin) PrepareVolume(_ context.Context, req *statevolume.PrepareVolumeRequest, _ ...grpc.CallOption) (*statevolume.PrepareVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Prepare")
	f.prepares = append(f.prepares, req)
	if f.prepareErr != nil {
		return nil, f.prepareErr
	}
	att := f.attachment
	if att == nil {
		att = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_HOST_DIR, Path: testVolumePath}
	}
	return &statevolume.PrepareVolumeResponse{Attachment: att}, nil
}

func (f *fakeStateVolumePlugin) FlushVolume(_ context.Context, req *statevolume.FlushVolumeRequest, _ ...grpc.CallOption) (*statevolume.FlushVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Flush")
	f.flushes = append(f.flushes, req)
	return &statevolume.FlushVolumeResponse{RestorePointRecorded: f.restorePoints}, f.flushErr
}

func (f *fakeStateVolumePlugin) ReleaseVolume(_ context.Context, req *statevolume.ReleaseVolumeRequest, _ ...grpc.CallOption) (*statevolume.ReleaseVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Release")
	f.releases = append(f.releases, req)
	return &statevolume.ReleaseVolumeResponse{}, f.releaseErr
}

func (f *fakeStateVolumePlugin) callNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeStateVolumePlugin) lastPrepare(t *testing.T) *statevolume.PrepareVolumeRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.prepares) == 0 {
		t.Fatal("the plugin received no PrepareVolume")
	}
	return f.prepares[len(f.prepares)-1]
}

// stateVolumeActor is a micro-VM actor with a state volume, running on a fake
// worker, on an atelet whose state volume plugin is plugin.
type stateVolumeActor struct {
	*pluginActor
	plugin *fakeStateVolumePlugin
}

func testStateVolume() *ateletpb.StateVolume {
	return &ateletpb.StateVolume{VolumeHandle: testVolumeHandle, VolumeContext: map[string]string{"bucket": "b"}}
}

// newStateVolumeActor is runStateVolumeActor before the actor runs.
func newStateVolumeActor(t *testing.T, restorePoints bool) *stateVolumeActor {
	t.Helper()
	a := &stateVolumeActor{
		pluginActor: newPluginActor(t),
		plugin: &fakeStateVolumePlugin{
			restorePoints: restorePoints,
			forms: []statevolume.VolumeForm{
				statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK,
				statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE,
				statevolume.VolumeForm_VOLUME_FORM_HOST_DIR,
				statevolume.VolumeForm_VOLUME_FORM_HOST_BLOCK_DEV,
			},
		},
	}
	a.rec.SandboxClass = "microvm"
	advertiseRuntime(t, a.s, a.rec)
	a.s.stateVolumes = &stateVolumeNode{
		client: a.plugin,
		jwts:   testWorkerActorJWTs(),
	}
	store := &trackerStore{s: a.s}
	a.s.snapshots = snapshottracker.New(t.Context(), store, clock.RealClock{}, snapshottracker.WithRelease(store.ReleaseStateVolume))
	return a
}

func runStateVolumeActor(t *testing.T, restorePoints bool) *stateVolumeActor {
	t.Helper()
	a := newStateVolumeActor(t, restorePoints)
	req := a.runRequest(t)
	req.StateVolume = testStateVolume()
	if _, err := a.s.Run(t.Context(), req); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return a
}

func (a *stateVolumeActor) restoreRequest(t *testing.T, name string, generation int32) *ateletpb.RestoreRequest {
	t.Helper()
	return &ateletpb.RestoreRequest{
		Atespace:              "ate-demo",
		ActorName:             "counter",
		ActorUid:              pluginActorUID,
		ActorTemplateAtespace: "default",
		ActorTemplateName:     "counter",
		WorkerPodUid:          pluginWorkerPodUID,
		SandboxRuntime:        runtimeFor(t, a.rec),
		Spec:                  a.spec,
		Snapshot:              a.snapshot(name, generation),
		StateVolume:           testStateVolume(),
	}
}

var wantWorkerVolume = &ateworkerpb.StateVolume{Form: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR, Path: testVolumePath}

// Run has the driver prepare the volume empty, in a form that the actor's
// sandbox class accepts and the driver has, and hands the worker what the
// driver returned.
func TestRunPreparesStateVolume(t *testing.T) {
	a := runStateVolumeActor(t, true)

	got := a.plugin.lastPrepare(t)
	want := &statevolume.PrepareVolumeRequest{
		VolumeHandle:    testVolumeHandle,
		ActorUid:        pluginActorUID,
		ActorJwt:        "test-actor-jwt",
		TargetDir:       ateletpath.StateVolumeTargetDir(pluginActorUID),
		VolumeContext:   map[string]string{"bucket": "b"},
		SupportedForms:  []statevolume.VolumeForm{statevolume.VolumeForm_VOLUME_FORM_HOST_DIR, statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE, statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK},
		DiscardContents: true,
	}
	if !proto.Equal(got, want) {
		t.Errorf("PrepareVolume request = %v, want %v", got, want)
	}
	if info, err := os.Stat(got.GetTargetDir()); err != nil || !info.IsDir() {
		t.Errorf("target dir: stat = %v, want a directory created before the call", err)
	}
	if got := a.worker.stateVolume("RunWorkload"); !proto.Equal(got, wantWorkerVolume) {
		t.Errorf("RunWorkload state volume = %v, want %v", got, wantWorkerVolume)
	}
}

// An image reaches the worker with the filesystem type and mount options the
// guest mounts it with.
func TestRunPassesImageToWorker(t *testing.T) {
	a := newStateVolumeActor(t, true)
	image := "/var/lib/ate/state-volumes/" + pluginActorUID + "/data.img"
	a.plugin.attachment = &statevolume.VolumeAttachment{
		Form:         statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE,
		Path:         image,
		Fstype:       "ext4",
		MountOptions: []string{"dax", "noatime"},
	}
	req := a.runRequest(t)
	req.StateVolume = testStateVolume()
	if _, err := a.s.Run(t.Context(), req); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := &ateworkerpb.StateVolume{
		Form:         ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE,
		Path:         image,
		Fstype:       "ext4",
		MountOptions: []string{"dax", "noatime"},
	}
	if got := a.worker.stateVolume("RunWorkload"); !proto.Equal(got, want) {
		t.Errorf("RunWorkload state volume = %v, want %v", got, want)
	}
}

// A Run cannot go on without the volume: the worker would start the actor on
// its own directories, and the next checkpoint would lose them.
func TestRunWithStateVolumeFailsWhenItCannotPrepare(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(a *stateVolumeActor)
		want   codes.Code
	}{{
		name:   "atelet has no plugin",
		mutate: func(a *stateVolumeActor) { a.s.stateVolumes = nil },
		want:   codes.FailedPrecondition,
	}, {
		name: "the sandbox class accepts no form",
		mutate: func(a *stateVolumeActor) {
			a.rec.SandboxClass = "gvisor"
			advertiseRuntime(t, a.s, a.rec)
		},
		want: codes.FailedPrecondition,
	}, {
		name: "the driver has none of the forms the sandbox class accepts",
		mutate: func(a *stateVolumeActor) {
			a.plugin.forms = []statevolume.VolumeForm{statevolume.VolumeForm_VOLUME_FORM_HOST_BLOCK_DEV}
		},
		want: codes.FailedPrecondition,
	}, {
		name: "the driver returns a form atelet did not offer",
		mutate: func(a *stateVolumeActor) {
			a.plugin.attachment = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_HOST_BLOCK_DEV, Path: testVolumePath}
		},
		want: codes.Internal,
	}, {
		name: "the driver returns an image without its filesystem type",
		mutate: func(a *stateVolumeActor) {
			a.plugin.attachment = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE, Path: testVolumePath}
		},
		want: codes.Internal,
	}, {
		name: "the driver returns a path workers cannot reach",
		mutate: func(a *stateVolumeActor) {
			a.plugin.attachment = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_HOST_DIR, Path: "/mnt/elsewhere"}
		},
		want: codes.Internal,
	}, {
		name: "the driver returns an uncleaned path",
		mutate: func(a *stateVolumeActor) {
			a.plugin.attachment = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_HOST_DIR, Path: testVolumePath + "/../mnt"}
		},
		want: codes.Internal,
	}, {
		name: "the driver returns a path with a comma",
		mutate: func(a *stateVolumeActor) {
			a.plugin.attachment = &statevolume.VolumeAttachment{Form: statevolume.VolumeForm_VOLUME_FORM_HOST_DIR, Path: testVolumePath + ",dirty"}
		},
		want: codes.Internal,
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := newStateVolumeActor(t, true)
			tc.mutate(a)
			req := a.runRequest(t)
			req.StateVolume = testStateVolume()
			if _, err := a.s.Run(t.Context(), req); apierror.Code(err) != tc.want {
				t.Fatalf("Run = %v, want %v", err, tc.want)
			}
			if got := a.worker.stateVolume("RunWorkload"); got != nil {
				t.Errorf("the worker was asked to run the actor with %v", got)
			}
		})
	}
}

// A checkpoint tells the worker about the volume, then flushes it under the
// snapshot's name before the snapshot commits. The manifest records that the
// snapshot needs the volume, and the restore point if the driver recorded one.
func TestCheckpointFlushesStateVolume(t *testing.T) {
	tests := []struct {
		name             string
		restorePoints    bool
		wantRestorePoint string
	}{
		{name: "a driver that records the restore point", restorePoints: true, wantRestorePoint: "pause-snap-1"},
		{name: "a driver that only flushes"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := runStateVolumeActor(t, tc.restorePoints)
			a.worker.onCheckpoint = func() {
				if slices.Contains(a.plugin.callNames(), "Flush") {
					t.Error("the volume was flushed before the worker stopped the workload")
				}
			}
			if _, err := a.checkpoint(t, a.snapshot("pause-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if got := a.worker.stateVolume("CheckpointWorkload"); !proto.Equal(got, wantWorkerVolume) {
				t.Errorf("CheckpointWorkload state volume = %v, want %v", got, wantWorkerVolume)
			}
			want := &statevolume.FlushVolumeRequest{
				VolumeHandle: testVolumeHandle,
				ActorUid:     pluginActorUID,
				TargetDir:    ateletpath.StateVolumeTargetDir(pluginActorUID),
				RestorePoint: "pause-snap-1",
			}
			if len(a.plugin.flushes) != 1 || !proto.Equal(a.plugin.flushes[0], want) {
				t.Errorf("FlushVolume requests = %v, want one %v", a.plugin.flushes, want)
			}
			rec, err := readLocalSnapshot(ateletpath.LocalSnapshotDir(pluginActorUID, "pause-snap-1"), a.s.bootID)
			if err != nil {
				t.Fatalf("reading the local snapshot's manifest: %v", err)
			}
			if !rec.OnStateVolume {
				t.Errorf("manifest does not record that the snapshot was taken with the state volume")
			}
			if rec.HasStateVolumeRestorePoint != (tc.wantRestorePoint != "") {
				t.Errorf("manifest has restore point = %t, want %t", rec.HasStateVolumeRestorePoint, tc.wantRestorePoint != "")
			}
			// The actor stays on this node with its local snapshot, so its
			// volume stays prepared.
			if got := a.plugin.callNames(); slices.Contains(got, "Release") {
				t.Errorf("plugin calls = %v, want the volume left prepared", got)
			}
		})
	}
}

// A snapshot whose volume is not durable must not commit: restoring it would
// pair it with whatever the volume holds by then. Because the worker has already
// stopped the workload, even an Unavailable flush fails as Internal, and a
// retried Checkpoint reuses the stopped worker's files and flushes again.
func TestCheckpointFailsWhenFlushFails(t *testing.T) {
	a := runStateVolumeActor(t, true)
	a.plugin.flushErr = status.Error(codes.Unavailable, "plugin restarted")
	if _, err := a.checkpoint(t, a.snapshot("pause-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); apierror.Code(err) != codes.Internal {
		t.Fatalf("Checkpoint = %v (code %v), want Internal", err, apierror.Code(err))
	}
	if st := a.s.snapshots.State(pluginActorUID); st.GetLatestLocal() != nil {
		t.Errorf("latest_local = %v, want no snapshot committed", st.GetLatestLocal())
	}

	checkpointDir := ateletpath.CheckpointStateDir(pluginActorUID)
	if err := os.WriteFile(filepath.Join(checkpointDir, "state-volume"), []byte("rootfs-upper\ndurable-dir\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reused := &ateworkerpb.CheckpointWorkloadResponse{
		SnapshotFiles:     []string{"state-volume"},
		DataSnapshotFiles: []string{"state-volume"},
		OnStateVolume:     true,
	}
	a.worker.setStoppedBy(reused)
	a.plugin.flushErr = nil
	snap := a.snapshot("pause-snap-1", 1)
	snap.Fidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	if _, err := a.checkpoint(t, snap, ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
		t.Fatalf("Checkpoint retry: %v", err)
	}
	rec, err := readLocalSnapshot(ateletpath.LocalSnapshotDir(pluginActorUID, "pause-snap-1"), a.s.bootID)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.OnStateVolume || !rec.HasStateVolumeRestorePoint {
		t.Errorf("manifest = %+v, want OnStateVolume and HasStateVolumeRestorePoint", rec)
	}
}

// A retried Run stops the previous attempt's worker before asking the plugin to
// discard the volume, and a failed re-prepare keeps the prior attachment.
func TestRetriedRunStopsWorkerAndPreservesRecord(t *testing.T) {
	a := runStateVolumeActor(t, true)
	var terminatedBeforePrepare bool
	a.worker.onTerminate = func() error {
		terminatedBeforePrepare = len(a.plugin.prepares) == 1
		return nil
	}
	a.plugin.prepareErr = status.Error(codes.Unavailable, "busy")
	req := a.runRequest(t)
	req.StateVolume = testStateVolume()
	if _, err := a.s.Run(t.Context(), req); err == nil {
		t.Fatal("Run succeeded although PrepareVolume failed")
	}
	if a.worker.terminations.Load() == 0 {
		t.Error("the previous worker was not terminated before PrepareVolume")
	}
	if !terminatedBeforePrepare {
		t.Errorf("TerminateWorkload did not run before PrepareVolume(discard)")
	}
	rec, err := readStateVolumeRecord(pluginActorUID)
	if err != nil || rec == nil || rec.Attachment == nil {
		t.Fatalf("state volume record after failed re-prepare = %+v, %v; want prior attachment kept", rec, err)
	}

	a.plugin.prepareErr = nil
	if _, err := a.s.Run(t.Context(), req); err != nil {
		t.Fatalf("retried Run: %v", err)
	}
}

// A restore of a snapshot taken with the volume has the driver reset the
// volume to the restore point it recorded for that snapshot, and keeps what
// the volume holds.
func TestRestorePreparesStateVolumeAtRestorePoint(t *testing.T) {
	tests := []struct {
		name             string
		restorePoints    bool
		wantRestorePoint string
	}{
		{name: "a recorded restore point resets the volume", restorePoints: true, wantRestorePoint: "pause-snap-1"},
		{name: "without one the volume is prepared as it is"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := runStateVolumeActor(t, tc.restorePoints)
			if _, err := a.checkpoint(t, a.snapshot("pause-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if _, err := a.s.Restore(t.Context(), a.restoreRequest(t, "pause-snap-1", 1)); err != nil {
				t.Fatalf("Restore: %v", err)
			}
			prepare := a.plugin.lastPrepare(t)
			if got := prepare.GetRestorePoint(); got != tc.wantRestorePoint {
				t.Errorf("PrepareVolume restore point = %q, want %q", got, tc.wantRestorePoint)
			}
			if prepare.GetDiscardContents() {
				t.Errorf("PrepareVolume for a restore discards the volume's contents")
			}
			if got := a.worker.stateVolume("RestoreWorkload"); !proto.Equal(got, wantWorkerVolume) {
				t.Errorf("RestoreWorkload state volume = %v, want %v", got, wantWorkerVolume)
			}
		})
	}
}

// A snapshot that carries its own archives replaces what the volume holds,
// so the volume has no restore point for it.
func TestRestoreOfSnapshotWithArchivesPreparesStateVolumeAsItIs(t *testing.T) {
	a := newStateVolumeActor(t, true)
	// The actor checkpoints without a volume, as before its template had one.
	if _, err := a.s.Run(t.Context(), a.runRequest(t)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := a.checkpoint(t, a.snapshot("pause-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := a.s.Restore(t.Context(), a.restoreRequest(t, "pause-snap-1", 1)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got := a.plugin.lastPrepare(t).GetRestorePoint(); got != "" {
		t.Errorf("PrepareVolume restore point = %q, want none", got)
	}
}

// Once nothing keeps the actor on the node, another node may prepare its
// volume, so every path that removes the actor's files releases it first.
func TestStateVolumeReleasedWhenActorLeavesNode(t *testing.T) {
	tests := []struct {
		name  string
		leave func(t *testing.T, a *stateVolumeActor)
	}{{
		name: "Terminate",
		leave: func(t *testing.T, a *stateVolumeActor) {
			if _, err := a.s.Terminate(t.Context(), &ateletpb.TerminateRequest{
				Atespace: "ate-demo", ActorName: "counter", ActorUid: pluginActorUID,
				WorkerPodUid: pluginWorkerPodUID, Spec: a.spec,
			}); err != nil {
				t.Fatalf("Terminate: %v", err)
			}
			if got := a.worker.stateVolume("TerminateWorkload"); !proto.Equal(got, wantWorkerVolume) {
				t.Errorf("TerminateWorkload state volume = %v, want %v", got, wantWorkerVolume)
			}
		},
	}, {
		name: "DetachActor",
		leave: func(t *testing.T, a *stateVolumeActor) {
			if _, err := a.checkpoint(t, a.snapshot("pause-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if _, err := a.s.DetachActor(t.Context(), detachActorRequest()); err != nil {
				t.Fatalf("DetachActor: %v", err)
			}
		},
	}, {
		name: "a checkpoint that keeps no local snapshot",
		leave: func(t *testing.T, a *stateVolumeActor) {
			// A file where the local checkpoint directory belongs fails the move.
			if err := os.WriteFile(ateletpath.LocalCheckpointsDir(pluginActorUID), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := a.checkpoint(t, a.snapshot("suspend-snap-1", 1), ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := runStateVolumeActor(t, true)
			tc.leave(t, a)

			want := &statevolume.ReleaseVolumeRequest{
				VolumeHandle: testVolumeHandle,
				ActorUid:     pluginActorUID,
				TargetDir:    ateletpath.StateVolumeTargetDir(pluginActorUID),
			}
			if len(a.plugin.releases) != 1 || !proto.Equal(a.plugin.releases[0], want) {
				t.Fatalf("ReleaseVolume requests = %v, want one %v", a.plugin.releases, want)
			}
			if calls := a.plugin.callNames(); calls[len(calls)-1] != "Release" {
				t.Errorf("plugin calls = %v, want the release last", calls)
			}
			if _, err := os.Stat(ateletpath.StateVolumeTargetDir(pluginActorUID)); !os.IsNotExist(err) {
				t.Errorf("target dir after release: stat = %v, want it removed", err)
			}
			if rec, err := readStateVolumeRecord(pluginActorUID); err != nil || rec != nil {
				t.Errorf("state volume record after release = %v, %v; want none", rec, err)
			}
		})
	}
}

// A volume the driver could not release may still be mounted, so atelet keeps
// its directory and its record, and the actor's files, for the retry.
func TestFailedReleaseKeepsStateVolume(t *testing.T) {
	a := runStateVolumeActor(t, true)
	a.plugin.releaseErr = status.Error(codes.Internal, "device busy")
	if _, err := a.s.Terminate(t.Context(), &ateletpb.TerminateRequest{
		Atespace: "ate-demo", ActorName: "counter", ActorUid: pluginActorUID,
		WorkerPodUid: pluginWorkerPodUID, Spec: a.spec,
	}); err == nil {
		t.Fatal("Terminate succeeded although the release failed")
	}
	if _, err := os.Stat(ateletpath.StateVolumeTargetDir(pluginActorUID)); err != nil {
		t.Errorf("target dir after a failed release: %v, want it kept", err)
	}
	if rec, err := readStateVolumeRecord(pluginActorUID); err != nil || rec == nil {
		t.Errorf("state volume record after a failed release = %v, %v; want it kept", rec, err)
	}
	if _, err := os.Stat(ateletpath.ActorPath(pluginActorUID)); err != nil {
		t.Errorf("actor dir after a failed release: %v, want it kept", err)
	}
}

// The volume's directory is removed only when the driver left it empty: a
// volume still mounted there must not be deleted through.
func TestReleaseKeepsPopulatedTargetDir(t *testing.T) {
	a := runStateVolumeActor(t, true)
	left := ateletpath.StateVolumeTargetDir(pluginActorUID) + "/still-mounted"
	if err := os.WriteFile(left, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := a.s.releaseStateVolume(t.Context(), pluginActorUID); err == nil {
		t.Fatal("releaseStateVolume succeeded with a populated target dir")
	}
	if _, err := os.Stat(left); err != nil {
		t.Errorf("file in the target dir after release: %v, want it kept", err)
	}
}

type fakeNodeProviderServer struct {
	statevolume.UnimplementedNodeProviderServer
	form statevolume.VolumeForm
}

func (f *fakeNodeProviderServer) GetCapabilities(_ context.Context, _ *statevolume.GetCapabilitiesRequest) (*statevolume.GetCapabilitiesResponse, error) {
	return &statevolume.GetCapabilitiesResponse{SupportedForms: []statevolume.VolumeForm{f.form}}, nil
}

func startNodeProviderUnixServer(t *testing.T, sockPath string, form statevolume.VolumeForm) func() {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(sockPath)
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("Listen(%s): %v", sockPath, err)
	}
	srv := grpc.NewServer()
	statevolume.RegisterNodeProviderServer(srv, &fakeNodeProviderServer{form: form})
	go func() {
		_ = srv.Serve(lis)
	}()
	stop := func() {
		srv.Stop()
		_ = lis.Close()
	}
	t.Cleanup(stop)
	return stop
}

// A node plugin deployed after atelet boots is discovered lazily under
// pluginRoot, and a restarted plugin binding a fresh socket inode re-dials.
func TestDynamicStateVolumeNodeDiscoveryAndRotation(t *testing.T) {
	pluginRoot := t.TempDir()
	node := newDynamicStateVolumeNode(nil, "", pluginRoot)
	t.Cleanup(node.close)

	if _, err := node.getClient(); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("before plugin exists: err = %v (code %v), want FailedPrecondition", err, apierror.Code(err))
	}

	// Unrelated CSI sockets do not match state volume discovery.
	unrelated := filepath.Join(pluginRoot, "pd.csi.storage.gke.io", "csi.sock")
	startNodeProviderUnixServer(t, unrelated, statevolume.VolumeForm_VOLUME_FORM_HOST_DIR)
	if _, err := node.getClient(); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("with only unrelated CSI socket: err = %v, want FailedPrecondition", err)
	}

	// Installing a statevolume plugin socket makes Capabilities succeed.
	sock1 := filepath.Join(pluginRoot, "statevolume-glovebox", "node.sock")
	stop1 := startNodeProviderUnixServer(t, sock1, statevolume.VolumeForm_VOLUME_FORM_HOST_DIR)
	c1, err := node.getClient()
	if err != nil {
		t.Fatalf("getClient after plugin starts: %v", err)
	}
	caps, err := c1.GetCapabilities(t.Context(), &statevolume.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetCapabilities: %v", err)
	}
	if !slices.Equal(caps.GetSupportedForms(), []statevolume.VolumeForm{statevolume.VolumeForm_VOLUME_FORM_HOST_DIR}) {
		t.Fatalf("forms = %v, want HOST_DIR", caps.GetSupportedForms())
	}

	// Replacing the socket with a new inode re-dials the new server.
	stop1()
	startNodeProviderUnixServer(t, sock1, statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK)
	c2, err := node.getClient()
	if err != nil {
		t.Fatalf("getClient after socket recreation: %v", err)
	}
	caps, err = c2.GetCapabilities(t.Context(), &statevolume.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetCapabilities after recreation: %v", err)
	}
	if !slices.Equal(caps.GetSupportedForms(), []statevolume.VolumeForm{statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK}) {
		t.Fatalf("forms after restart = %v, want VHOST_USER_BLK", caps.GetSupportedForms())
	}

	// A second matching statevolume plugin socket fails loudly as ambiguous.
	sock2 := filepath.Join(pluginRoot, "statevolume-other", "node.sock")
	startNodeProviderUnixServer(t, sock2, statevolume.VolumeForm_VOLUME_FORM_HOST_DIR)
	if _, err := node.getClient(); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("with two matching sockets: err = %v (code %v), want FailedPrecondition", err, apierror.Code(err))
	}
}
