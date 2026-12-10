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

// State volumes for the microVM runtime using vhost-user-blk.
//
// An actor with a state volume attaches a vhost-user-blk socket as /dev/vda,
// and the guest mounts the volume's filesystem at kata.GuestStateVolumeDir and
// overlays each container's rootfs upper directly on it. The volume outlives
// the activation, so checkpoints archive neither durable-dir volumes nor
// rootfs uppers, and write stateVolumeMarkerFile naming the active upper
// directory lineage instead.
//
// TODO: delete the uppers earlier activations left on the guest-mounted volume.
// The kata agent has no call that removes a directory.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	stateVolumeMarkerFile = "state-volume"
	volumeRootfsUpper     = "rootfs-upper"
	volumeDurableDir      = "durable-dir"
	stateVolumeDeviceID   = "state-volume"
	volumeGuestUnsynced   = "unsynced"
)

// actorStorage is where an actor's rootfs uppers and durable-dir volumes are.
type actorStorage struct {
	upperDir        string
	upperLineage    string
	upperOnVolume   bool
	durableOnVolume bool
	guest           *guestVolume
}

// guestVolume is a vhost-user-blk socket attached to the guest as /dev/vda.
type guestVolume struct {
	path         string
	fstype       string
	mountOptions []string
}

func (st actorStorage) onVolume() bool {
	return st.upperOnVolume || st.durableOnVolume
}

func resolveActorStorage(actorDirs *ateworkerpb.ActorDirs, volume *ateworkerpb.StateVolume) (actorStorage, error) {
	if volume == nil {
		return actorStorage{
			upperDir: rootfsUpperDir(actorDirs),
		}, nil
	}
	if volume.GetForm() != ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK {
		return actorStorage{}, apierror.InvalidArgument("state volume form %v is not supported", volume.GetForm())
	}
	if volume.GetFstype() == "" {
		return actorStorage{}, apierror.InvalidArgument("state volume form %v needs a filesystem type", volume.GetForm())
	}
	return actorStorage{
		upperOnVolume:   true,
		durableOnVolume: true,
		guest: &guestVolume{
			path:         volume.GetPath(),
			fstype:       volume.GetFstype(),
			mountOptions: volume.GetMountOptions(),
		},
	}, nil
}

func (st actorStorage) guestDurableDir() string {
	if st.guest == nil {
		return ""
	}
	return path.Join(kata.GuestStateVolumeDir, volumeDurableDir)
}

func (st actorStorage) guestUpper() bool {
	return st.guest != nil && st.upperOnVolume
}

func (st actorStorage) guestOverlay(container string) *kata.GuestOverlay {
	if !st.guestUpper() {
		return nil
	}
	dir := path.Join(kata.GuestStateVolumeDir, volumeRootfsUpper, st.upperLineage, container)
	return &kata.GuestOverlay{UpperDir: path.Join(dir, "fs"), WorkDir: path.Join(dir, "work")}
}

func (st actorStorage) stageUpper(snapshotDir string, keep bool, containers []string) error {
	if st.guestUpper() {
		return nil
	}
	return stageRootfsUpper(st.upperDir, snapshotDir, keep, containers)
}

var lineageRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func (st actorStorage) withUpperLineage(activationUID string, kept volumeContents, keep bool) (actorStorage, error) {
	if !st.guestUpper() {
		return st, nil
	}
	st.upperLineage = activationUID
	if keep {
		st.upperLineage = kept.upperLineage
	}
	if !lineageRE.MatchString(st.upperLineage) {
		return st, apierror.InvalidArgument("%q does not name a directory of rootfs uppers on the state volume", st.upperLineage)
	}
	return st, nil
}

func (st actorStorage) guestStateVolume(volumes []string, fresh bool) *kata.GuestStateVolume {
	if st.guest == nil {
		return nil
	}
	var rootMode, volMode fs.FileMode
	if fresh {
		rootMode, volMode = 0o755, 0o777
	}
	v := &kata.GuestStateVolume{
		Device:  "/dev/vda",
		Fstype:  st.guest.fstype,
		Options: st.guest.mountOptions,
		Dirs: []kata.GuestDir{
			{Path: volumeDurableDir, Mode: rootMode},
			{Path: volumeRootfsUpper, Mode: 0o700},
		},
	}
	for _, vol := range volumes {
		v.Dirs = append(v.Dirs, kata.GuestDir{Path: path.Join(volumeDurableDir, vol), Mode: volMode})
	}
	return v
}

func (v *guestVolume) addDevice(cfg *ch.VmConfig) {
	cfg.Disks = append(cfg.Disks, ch.DiskConfig{
		ID:          stateVolumeDeviceID,
		VhostUser:   true,
		VhostSocket: v.path,
		NumQueues:   1,
		QueueSize:   128,
	})
}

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
	upper        bool
	durable      bool
	unsynced     bool
	upperLineage string
}

func writeStateVolumeMarker(checkpointDir string, st actorStorage, fidelity ateworkerpb.SnapshotFidelity) (string, error) {
	var lines []string
	if st.guestUpper() {
		if st.upperLineage == "" {
			return "", errors.New("the directory of the guest's rootfs uppers is not known")
		}
		lines = append(lines, volumeRootfsUpper+"="+st.upperLineage)
	}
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
		name, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		switch name {
		case volumeRootfsUpper:
			c.upper, c.upperLineage = true, value
		case volumeDurableDir:
			c.durable = true
		case volumeGuestUnsynced:
			c.unsynced = true
		case "":
		default:
			return volumeContents{}, fmt.Errorf("%s names %q, which this worker does not know", stateVolumeMarkerFile, name)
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
	if st.guestUpper() && includesRootfs(fidelity) && !c.upper {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot archived the rootfs changes, and the guest overlays the rootfs on the actor's state volume")
	}
	if c.upper && !st.upperOnVolume {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot left the rootfs changes on a state volume, and the actor has none that holds them")
	}
	if c.durable && !st.durableOnVolume {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot left the durable-dir volumes on a state volume, and the actor has none that holds them")
	}
	if st.guest != nil && !c.durable {
		return volumeContents{}, apierror.FailedPrecondition("the snapshot archived the durable-dir volumes, and the guest mounts the actor's state volume")
	}
	return c, nil
}
