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

package controlapi

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
)

// fakeStateVolumeControl is a state volume plugin that records the requests
// it receives.
type fakeStateVolumeControl struct {
	statevolume.ControlProviderClient

	creates []*statevolume.CreateVolumeRequest
	deletes []*statevolume.DeleteVolumeRequest
	// createResp is what CreateVolume returns.
	createResp *statevolume.CreateVolumeResponse
	// createErr and deleteErr, when set, fail the call after it is recorded.
	createErr error
	deleteErr error
}

func (f *fakeStateVolumeControl) CreateVolume(_ context.Context, req *statevolume.CreateVolumeRequest, _ ...grpc.CallOption) (*statevolume.CreateVolumeResponse, error) {
	f.creates = append(f.creates, req)
	if f.createErr != nil {
		return nil, f.createErr
	}
	return f.createResp, nil
}

func (f *fakeStateVolumeControl) DeleteVolume(_ context.Context, req *statevolume.DeleteVolumeRequest, _ ...grpc.CallOption) (*statevolume.DeleteVolumeResponse, error) {
	f.deletes = append(f.deletes, req)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &statevolume.DeleteVolumeResponse{}, nil
}

// stateVolumeGates are testGates with state volumes enabled.
func stateVolumeGates(t *testing.T) *preview.Gates {
	t.Helper()
	return preview.NewForTest(t, string(preview.GatePerTemplateSnapshotLocation), string(preview.GateStateVolumes))
}

// A resume creates the state volume the actor's template asks for, once, and
// records it on the actor.
func TestEnsureStateVolumeCreated(t *testing.T) {
	config := &ateapi.StateVolumeConfig{CapacityBytes: 1 << 30, Parameters: map[string]string{"tier": "rapid"}}
	created := &statevolume.CreateVolumeResponse{VolumeHandle: "vol-1", VolumeContext: map[string]string{"bucket": "b"}}
	recorded := &ateapi.ActorStateVolume{VolumeHandle: "vol-1", VolumeContext: map[string]string{"bucket": "b"}}
	existing := &ateapi.ActorStateVolume{VolumeHandle: "vol-0"}

	tests := []struct {
		name  string
		state ateapi.ActorState
		// config is the template's state volume config.
		config *ateapi.StateVolumeConfig
		// existing is the state volume the actor starts with.
		existing *ateapi.ActorStateVolume
		gateOff  bool
		noPlugin bool
		// createResp replaces the plugin's CreateVolume response.
		createResp  *statevolume.CreateVolumeResponse
		createErr   error
		wantCode    codes.Code
		wantCreates int
		// wantStored is the state volume on the stored actor afterwards.
		wantStored *ateapi.ActorStateVolume
	}{
		{name: "template asks for a volume", config: config, wantCreates: 1, wantStored: recorded},
		{name: "template asks for none"},
		{name: "actor keeps the volume it has", config: config, existing: existing, wantStored: existing},
		{name: "actor keeps its volume after the template drops it", existing: existing, wantStored: existing},
		{name: "gate disabled", config: config, gateOff: true, wantCode: codes.Internal},
		{name: "no plugin", config: config, noPlugin: true, wantCode: codes.FailedPrecondition},
		{name: "deleting actor gets no volume", config: config, state: ateapi.ActorState_ACTOR_STATE_DELETING, wantCode: codes.FailedPrecondition},
		{name: "plugin unreachable", config: config, createErr: status.Error(codes.Unavailable, "down"), wantCode: codes.Unavailable, wantCreates: 1},
		{name: "plugin returns no handle", config: config, createResp: &statevolume.CreateVolumeResponse{}, wantCode: codes.Internal, wantCreates: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			state := tt.state
			if state == ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
				state = ateapi.ActorState_ACTOR_STATE_SUSPENDED
			}
			actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
				Status:   &ateapi.ActorStatus{State: state, StateVolume: tt.existing},
			})
			actorRef := resources.ActorRefFromActor(actor)
			tmpl := &ateapi.ActorTemplate{SnapshotConfig: &ateapi.SnapshotConfig{StateVolume: tt.config}}

			gates := stateVolumeGates(t)
			if tt.gateOff {
				gates = testGates
			}
			plugin := &fakeStateVolumeControl{createResp: created, createErr: tt.createErr}
			if tt.createResp != nil {
				plugin.createResp = tt.createResp
			}
			w := &ActorWorkflow{gates: gates, store: newServiceImpl(persistence, gates)}
			if !tt.noPlugin {
				w.stateVolumePlugin = plugin
			}

			got, err := w.ensureStateVolumeCreated(ctx, actorRef, actor, tmpl)
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("ensureStateVolumeCreated code = %v, want %v; error = %v", code, tt.wantCode, err)
			}
			if len(plugin.creates) != tt.wantCreates {
				t.Fatalf("CreateVolume calls = %d, want %d", len(plugin.creates), tt.wantCreates)
			}
			if tt.wantCreates == 1 {
				want := &statevolume.CreateVolumeRequest{
					Name:          "substrate-" + actor.GetMetadata().GetUid(),
					CapacityBytes: config.GetCapacityBytes(),
					Parameters:    config.GetParameters(),
				}
				if diff := cmp.Diff(want, plugin.creates[0], protocmp.Transform()); diff != "" {
					t.Errorf("CreateVolume request (-want +got):\n%s", diff)
				}
			}
			stored, err := persistence.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if diff := cmp.Diff(tt.wantStored, stored.GetStatus().GetStateVolume(), protocmp.Transform()); diff != "" {
				t.Errorf("stored state volume (-want +got):\n%s", diff)
			}
			if tt.wantCode == codes.OK {
				if diff := cmp.Diff(tt.wantStored, got.GetStatus().GetStateVolume(), protocmp.Transform()); diff != "" {
					t.Errorf("returned state volume (-want +got):\n%s", diff)
				}
			}
		})
	}
}

// Deleting an actor deletes the state volume recorded on it.
func TestEnsureStateVolumeDeleted(t *testing.T) {
	volume := &ateapi.ActorStateVolume{VolumeHandle: "vol-1"}
	tests := []struct {
		name        string
		volume      *ateapi.ActorStateVolume
		noPlugin    bool
		deleteErr   error
		wantCode    codes.Code
		wantDeletes []string
	}{
		{name: "volume is deleted", volume: volume, wantDeletes: []string{"vol-1"}},
		{name: "actor without a volume"},
		{name: "actor without a volume and no plugin", noPlugin: true},
		{name: "no plugin", volume: volume, noPlugin: true, wantCode: codes.FailedPrecondition},
		{name: "volume already gone", volume: volume, deleteErr: status.Error(codes.NotFound, "gone"), wantDeletes: []string{"vol-1"}},
		{name: "plugin unreachable", volume: volume, deleteErr: status.Error(codes.Unavailable, "down"), wantCode: codes.Unavailable, wantDeletes: []string{"vol-1"}},
		{name: "plugin fails", volume: volume, deleteErr: status.Error(codes.FailedPrecondition, "held by a node"), wantCode: codes.Internal, wantDeletes: []string{"vol-1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin := &fakeStateVolumeControl{deleteErr: tt.deleteErr}
			w := &ActorWorkflow{gates: stateVolumeGates(t)}
			if !tt.noPlugin {
				w.stateVolumePlugin = plugin
			}
			actor := &ateapi.Actor{Status: &ateapi.ActorStatus{StateVolume: tt.volume}}

			err := w.ensureStateVolumeDeleted(context.Background(), actor)
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("ensureStateVolumeDeleted code = %v, want %v; error = %v", code, tt.wantCode, err)
			}
			var deletes []string
			for _, req := range plugin.deletes {
				deletes = append(deletes, req.GetVolumeHandle())
			}
			if diff := cmp.Diff(tt.wantDeletes, deletes); diff != "" {
				t.Errorf("DeleteVolume handles (-want +got):\n%s", diff)
			}
		})
	}
}

// A delete that cannot delete the state volume keeps the actor, so a retry
// can delete the volume.
func TestDeleteActor_DeletesStateVolume(t *testing.T) {
	ctx := context.Background()
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	w := newTestActorWorkflow(t, st, "ns", "tmpl1")
	plugin := &fakeStateVolumeControl{deleteErr: status.Error(codes.Unavailable, "down")}
	w.stateVolumePlugin = plugin

	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
		a.Status.StateVolume = &ateapi.ActorStateVolume{VolumeHandle: "vol-1"}
	})

	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); apierror.Code(err) != codes.Unavailable {
		t.Fatalf("DeleteActor with the plugin down = %v, want code %v", err, codes.Unavailable)
	}
	if _, err := st.GetActor(ctx, actorRef); err != nil {
		t.Fatalf("GetActor after the failed delete = %v, want the actor kept", err)
	}

	plugin.deleteErr = nil
	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
		t.Fatalf("DeleteActor retry: %v", err)
	}
	if len(plugin.deletes) != 2 || plugin.deletes[1].GetVolumeHandle() != "vol-1" {
		t.Errorf("DeleteVolume requests = %v, want two for vol-1", plugin.deletes)
	}
}

// atelet gets the actor's state volume on a cold boot and on a restore.
func TestResumeActor_SendsStateVolumeToAtelet(t *testing.T) {
	volume := &ateapi.ActorStateVolume{VolumeHandle: "vol-1", VolumeContext: map[string]string{"bucket": "b"}}
	want := &ateletpb.StateVolume{VolumeHandle: "vol-1", VolumeContext: map[string]string{"bucket": "b"}}
	tests := []struct {
		name string
		// snapshot gives the actor a durable snapshot, so the resume restores
		// instead of booting.
		snapshot bool
		volume   *ateapi.ActorStateVolume
		want     *ateletpb.StateVolume
	}{
		{name: "cold boot", volume: volume, want: want},
		{name: "restore", snapshot: true, volume: volume, want: want},
		{name: "cold boot without a state volume"},
		{name: "restore without a state volume", snapshot: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			w, atelet := newWireCaptureWorkflow(t, persistence)
			if _, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
				Metadata:       &ateapi.ResourceMetadata{Atespace: "team-a", Name: "tmpl1"},
				SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
			}); err != nil {
				t.Fatalf("CreateActorTemplate: %v", err)
			}
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			seedWorkflowActor(t, ctx, persistence, actorRef, "team-a", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.Status.WorkerAssignment = wireTestAssignment()
				a.Status.WorkerAssignment.SandboxRuntime = testSandboxRuntime()
				a.Status.StateVolume = tt.volume
				if tt.snapshot {
					uri := someActorSnapshotURI(t, testStorageLocation, "team-a", "snap-1")
					a.Status.Snapshots = []*ateapi.Snapshot{
						newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, "", "snap-1", uri, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
					}
					a.Status.LastAssignedGeneration = 1
				}
			})

			actor, tmpl, err := w.loadActorForResume(ctx, actorRef, store.Precondition{})
			if err != nil {
				t.Fatalf("loadActorForResume: %v", err)
			}
			if _, _, _, err := w.ensureAteletRestored(ctx, actorRef, actor, tmpl, nil, nil); err != nil {
				t.Fatalf("ensureAteletRestored: %v", err)
			}

			restore, run := atelet.requests()
			var got *ateletpb.StateVolume
			switch {
			case tt.snapshot && restore != nil && run == nil:
				got = restore.GetStateVolume()
			case !tt.snapshot && run != nil && restore == nil:
				got = run.GetStateVolume()
			default:
				t.Fatalf("atelet requests = (restore=%v, run=%v), want one Restore with a snapshot and one Run without", restore, run)
			}
			if diff := cmp.Diff(tt.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("state volume sent to atelet (-want +got):\n%s", diff)
			}
		})
	}
}

// A tag cannot capture a state volume, so tagging an actor that has one fails
// before anything is copied.
func TestTagActorSnapshot_RejectsStateVolume(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	template := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
	w, objects := newFinalizeWorkflow(persistence)
	actor, _ := seedTagSource(t, ctx, persistence, objects, template, "actor-1", "manifest.json")
	mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.StateVolume = &ateapi.ActorStateVolume{VolumeHandle: "vol-1"}
	})

	_, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v1"))
	if code := apierror.Code(err); code != codes.FailedPrecondition {
		t.Fatalf("TagActorSnapshot error = %v (code %v), want code %v", err, code, codes.FailedPrecondition)
	}
}

// Revert cannot reset an actor's state volume to an earlier durable snapshot
// yet, so reverting an actor with a state volume fails before discarding it.
func TestRevertActor_RejectsStateVolume(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
	w, _ := newWireCaptureWorkflow(t, persistence)
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "actor-1"}
	seedWorkflowActor(t, ctx, persistence, actorRef, "team-a", "sub-tmpl", ateapi.ActorState_ACTOR_STATE_CRASHED, func(a *ateapi.Actor) {
		a.Status.StateVolume = &ateapi.ActorStateVolume{VolumeHandle: "vol-1"}
	})

	if _, err := w.RevertActor(ctx, actorRef, store.Precondition{}); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RevertActor error = %v (code %v), want code %v", err, apierror.Code(err), codes.FailedPrecondition)
	}
}

// Cloning an actor from a tag is rejected when the template asks for a state
// volume.
func TestCreateActor_RejectsSourceTagWithStateVolume(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	storetest.MustCreateAtespace(t, ctx, persistence, "team-a")
	gates := stateVolumeGates(t)
	svc := &RPCService{gates: gates, impl: newServiceImpl(persistence, gates)}
	if _, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "sv-tmpl"},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation:      testStorageLocation,
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
			StateVolume:          &ateapi.StateVolumeConfig{CapacityBytes: 1 << 30},
		},
	}); err != nil {
		t.Fatalf("CreateActorTemplate: %v", err)
	}
	if _, err := persistence.CreateTag(ctx, &ateapi.Tag{
		Metadata:    &ateapi.ResourceMetadata{Atespace: "team-a", Name: "v1"},
		SourceActor: &ateapi.ObjectRef{Atespace: "team-a", Name: "other"},
		Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
	}); err != nil {
		t.Fatalf("CreateTag: %v", err)
	}

	_, err := svc.impl.CreateActor(ctx, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "cloned"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sv-tmpl"},
		SourceTag:     &ateapi.ObjectRef{Atespace: "team-a", Name: "v1"},
	})
	if code := apierror.Code(err); code != codes.FailedPrecondition {
		t.Fatalf("CreateActor error = %v (code %v), want code %v", err, code, codes.FailedPrecondition)
	}
}
