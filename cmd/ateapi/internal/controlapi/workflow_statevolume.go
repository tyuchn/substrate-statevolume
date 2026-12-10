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
	"fmt"
	"log/slog"

	"go.ate.dev/substrate/api/ateapi/v1"
	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/pluginsocket"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errNoStateVolumePlugin is returned for an actor that needs its state volume
// created or deleted when ate-api-server has no state volume plugin.
var errNoStateVolumePlugin = apierror.FailedPrecondition("the actor has a state volume, and ate-api-server has no state volume plugin")

// stateVolumeName is the name an actor's state volume is created under. The
// plugin returns the existing volume for a name it has seen, so a create
// retried after its result was not recorded gets the same volume.
func stateVolumeName(actorUID string) string {
	return "substrate-" + actorUID
}

// ensureStateVolumeCreated creates the actor's state volume and records it on
// the actor, if the actor's template asks for one and the actor has none. An
// actor keeps the volume it has whatever its template says later.
func (w *ActorWorkflow) ensureStateVolumeCreated(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate) (_ *ateapi.Actor, err error) {
	ctx, done := stepSpan(ctx, "CreateStateVolume")
	defer func() { err = done(err) }()

	cfg := actorTemplate.GetSnapshotConfig().GetStateVolume()
	if cfg == nil || actor.GetStatus().GetStateVolume() != nil {
		markSkipped(ctx, "no state volume to create")
		return actor, nil
	}
	if !w.gates.IsEnabled(preview.GateStateVolumes) {
		return nil, fmt.Errorf("state volumes are not supported unless the StateVolumes preview gate is enabled")
	}
	if st := actor.GetStatus().GetState(); st == ateapi.ActorState_ACTOR_STATE_DELETING {
		return nil, apierror.FailedPrecondition("cannot create a state volume for Actor %s in state %s", actorRef, st)
	}
	if w.stateVolumePlugin == nil {
		return nil, errNoStateVolumePlugin
	}
	volName := stateVolumeName(actor.GetMetadata().GetUid())
	slog.InfoContext(ctx, "Calling state volume controller CreateVolume",
		slog.String("actor", actorRef.String()),
		slog.String("name", volName),
		slog.Int64("capacity_bytes", cfg.GetCapacityBytes()),
		slog.String("form", cfg.GetParameters()["form"]))
	resp, err := w.stateVolumePlugin.CreateVolume(ctx, &statevolume.CreateVolumeRequest{
		Name:          volName,
		CapacityBytes: cfg.GetCapacityBytes(),
		Parameters:    cfg.GetParameters(),
	})
	if err != nil {
		return nil, pluginsocket.CallError(fmt.Errorf("while creating the state volume: %w", err))
	}
	if resp.GetVolumeHandle() == "" {
		return nil, apierror.Internal("the state volume plugin returned no volume handle")
	}
	slog.InfoContext(ctx, "State volume controller CreateVolume succeeded",
		slog.String("actor", actorRef.String()),
		slog.String("volume_handle", resp.GetVolumeHandle()))
	stored, err := w.store.UpdateActor(ctx, actorRef, store.PreconditionFrom(actor), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.StateVolume = &ateapi.ActorStateVolume{
			VolumeHandle:  resp.GetVolumeHandle(),
			VolumeContext: resp.GetVolumeContext(),
		}
		return nil
	})
	if err != nil {
		return nil, actorWriteError(actorRef, actor.GetMetadata().GetUid(), err)
	}
	return stored, nil
}

// ensureStateVolumeDeleted deletes the actor's state volume. atelet must have
// released it. Deleting a volume the plugin no longer has succeeds.
//
// TODO: delete a volume that was created and never recorded on the actor. Its
// handle is unknown here. Its name is stateVolumeName.
func (w *ActorWorkflow) ensureStateVolumeDeleted(ctx context.Context, actor *ateapi.Actor) (err error) {
	ctx, done := stepSpan(ctx, "DeleteStateVolume")
	defer func() { err = done(err) }()

	vol := actor.GetStatus().GetStateVolume()
	if vol == nil {
		markSkipped(ctx, "no state volume to delete")
		return nil
	}
	if w.stateVolumePlugin == nil {
		return errNoStateVolumePlugin
	}
	slog.InfoContext(ctx, "Calling state volume controller DeleteVolume",
		slog.String("actor_uid", actor.GetMetadata().GetUid()),
		slog.String("volume_handle", vol.GetVolumeHandle()))
	_, err = w.stateVolumePlugin.DeleteVolume(ctx, &statevolume.DeleteVolumeRequest{VolumeHandle: vol.GetVolumeHandle()})
	if err != nil && status.Code(err) != codes.NotFound {
		return pluginsocket.CallError(fmt.Errorf("while deleting the state volume: %w", err))
	}
	return nil
}

// toAteletStateVolume is the actor's state volume as atelet's Run and Restore
// take it, or nil for an actor without one.
func toAteletStateVolume(vol *ateapi.ActorStateVolume) *ateletpb.StateVolume {
	if vol == nil {
		return nil
	}
	return &ateletpb.StateVolume{
		VolumeHandle:  vol.GetVolumeHandle(),
		VolumeContext: vol.GetVolumeContext(),
	}
}
