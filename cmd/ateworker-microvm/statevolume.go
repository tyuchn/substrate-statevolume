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

// State volumes for the microVM runtime using virtio-pmem DAX images.
//
// An actor with a state volume keeps its durable-dir volumes in a raw image on
// the volume, mapped into the guest as /dev/pmem1 and mounted in the guest at
// kata.GuestStateVolumeDir. Rootfs uppers remain on the host overlay and are
// archived as usual. The durable-dir volumes are not archived; checkpoints write
// stateVolumeMarkerFile instead.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	// stateVolumeMarkerFile is the snapshot file a checkpoint writes in place
	// of the durable-dir archives when the actor uses a state volume.
	stateVolumeMarkerFile = "state-volume"

	// volumeDurableDir is the directory at the root of a state volume that
	// holds the durable-dir volumes.
	volumeDurableDir = "durable-dir"

	// stateVolumeDeviceID names the virtio-pmem device that carries the state
	// volume image.
	stateVolumeDeviceID = "state-volume"

	// volumeGuestUnsynced marks a snapshot taken on a paused guest that holds
	// the state volume image mounted: dirty writes live only in guest memory.
	volumeGuestUnsynced = "unsynced"
)

// actorStorage is whether the actor's durable-dir volumes live on a guest pmem
// state volume image instead of in the host share.
type actorStorage struct {
	durableOnVolume bool
	guest           *guestVolume
}

// guestVolume is a raw image state volume attached to the guest via virtio-pmem.
type guestVolume struct {
	path         string
	fstype       string
	mountOptions []string
}

func (st actorStorage) onVolume() bool {
	return st.durableOnVolume
}

// resolveActorStorage returns how the actor stores its durable-dir volumes.
func resolveActorStorage(volume *ateworkerpb.StateVolume) (actorStorage, error) {
	if volume == nil {
		return actorStorage{}, nil
	}
	if volume.GetForm() != ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE {
		return actorStorage{}, apierror.InvalidArgument("state volume form %v is not supported", volume.GetForm())
	}
	if volume.GetFstype() == "" {
		return actorStorage{}, apierror.InvalidArgument("state volume form %v needs a filesystem type", volume.GetForm())
	}
	return actorStorage{
		durableOnVolume: true,
		guest: &guestVolume{
			path:         volume.GetPath(),
			fstype:       volume.GetFstype(),
			mountOptions: volume.GetMountOptions(),
		},
	}, nil
}

// guestDurableDir is the guest directory that holds the durable-dir volumes
// when the guest mounts the state volume image.
func (st actorStorage) guestDurableDir() string {
	if st.guest == nil {
		return ""
	}
	return path.Join(kata.GuestStateVolumeDir, volumeDurableDir)
}

// guestStateVolume returns the state volume as the kata agent mounts it. With
// fresh set, new volume directories get mode 0777; existing directories keep
// their permissions when fresh is false.
func (st actorStorage) guestStateVolume(volumes []string, fresh bool) *kata.GuestStateVolume {
	if st.guest == nil {
		return nil
	}
	var rootMode, volMode fs.FileMode
	if fresh {
		rootMode, volMode = 0o755, 0o777
	}
	v := &kata.GuestStateVolume{
		Device:  "/dev/pmem1",
		Fstype:  st.guest.fstype,
		Options: st.guest.mountOptions,
		Dirs:    []kata.GuestDir{{Path: volumeDurableDir, Mode: rootMode}},
	}
	for _, vol := range volumes {
		v.Dirs = append(v.Dirs, kata.GuestDir{Path: path.Join(volumeDurableDir, vol), Mode: volMode})
	}
	return v
}

// addDevice adds the virtio-pmem device for the state volume image to cfg.
func (v *guestVolume) addDevice(cfg *ch.VmConfig) {
	cfg.Pmem = append(cfg.Pmem, ch.PmemConfig{ID: stateVolumeDeviceID, File: v.path})
}

// shutDownGuest stops the actor's containers and waits for the guest to power
// off. The kata agent syncs the guest's filesystems before it powers the guest
// off, so the state volume image is consistent once the VMM exits cleanly.
func (s *AteWorkerService) shutDownGuest(ctx context.Context, ra *runningActor) error {
	if ra == nil {
		return apierror.FailedPrecondition("the actor has no guest to shut down")
	}
	s.actorsMu.RLock()
	agent := ra.guestAgent
	s.actorsMu.RUnlock()
	if agent == nil {
		return apierror.FailedPrecondition("the actor's guest agent is gone")
	}
	agent.suppressExit.Store(true)
	ra.stopping.Store(true)
	destroyErr := agent.DestroySandbox(ctx)
	select {
	case <-ra.chProc.Done():
		if ra.memory.Killed() {
			return errors.New("the VMM was killed for memory before the guest finished syncing")
		}
		if !ra.chProc.Succeeded() {
			return fmt.Errorf("the VMM exited abnormally (%s) while shutting down the guest (DestroySandbox: %v)", ra.chProc.Exit(), destroyErr)
		}
		return nil
	case <-ctx.Done():
		ra.stopping.Store(false)
		agent.suppressExit.Store(false)
		return fmt.Errorf("the guest did not power off: %w (DestroySandbox: %v)", ctx.Err(), destroyErr)
	}
}

type volumeContents struct {
	durable  bool
	unsynced bool
}

func writeStateVolumeMarker(checkpointDir string, st actorStorage, fidelity ateworkerpb.SnapshotFidelity) (string, error) {
	var lines []string
	if st.durableOnVolume {
		lines = append(lines, volumeDurableDir)
	}
	if st.guest != nil && fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		lines = append(lines, volumeGuestUnsynced)
	}
	file := filepath.Join(checkpointDir, stateVolumeMarkerFile)
	if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("while writing %s: %w", stateVolumeMarkerFile, err)
	}
	return stateVolumeMarkerFile, nil
}

func readStateVolumeMarker(dir string) (volumeContents, error) {
	data, err := os.ReadFile(filepath.Join(dir, stateVolumeMarkerFile))
	if errors.Is(err, fs.ErrNotExist) {
		return volumeContents{}, nil
	}
	if err != nil {
		return volumeContents{}, fmt.Errorf("while reading %s: %w", stateVolumeMarkerFile, err)
	}
	var c volumeContents
	for line := range strings.Lines(string(data)) {
		switch strings.TrimSpace(line) {
		case volumeDurableDir:
			c.durable = true
		case volumeGuestUnsynced:
			c.unsynced = true
		case "":
		default:
			return volumeContents{}, fmt.Errorf("%s names %q, which this worker does not know", stateVolumeMarkerFile, strings.TrimSpace(line))
		}
	}
	return c, nil
}

func (st actorStorage) restoresFromVolume(restoreDir string, fidelity ateworkerpb.SnapshotFidelity) (volumeContents, error) {
	c, err := readStateVolumeMarker(restoreDir)
	if err != nil {
		return volumeContents{}, err
	}
	if c.unsynced && fidelity != ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot left dirty guest writes in memory and cannot restore the state volume without guest memory")
	}
	if c.durable && !st.durableOnVolume {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot left the durable-dir volumes on a state volume, and the actor has none that holds them")
	}
	if st.guest != nil && !c.durable {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot archived the durable-dir volumes, and the guest mounts the actor's state volume")
	}
	return c, nil
}
