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

// State volumes for the microVM runtime.
//
// An actor with a state volume keeps its durable-dir volumes on the volume
// instead of in its own directories on the node, and its rootfs uppers too
// when the host mounts the volume. The volume outlives the activation, so a
// checkpoint does not archive what the volume holds. It writes
// stateVolumeMarkerFile instead, listing what that is. A restore takes what
// the marker lists from the volume, and the rest from the snapshot's
// archives.
//
// A volume reaches the worker in one of two ways. As a host directory, the
// guest sees it through the share like the actor's own directories. As an
// image file or a vhost-user-blk socket, the worker attaches it to the guest
// as a device and the guest mounts it at kata.GuestStateVolumeDir. The host
// never mounts that filesystem, so the worker cannot archive it, extract into
// it or empty it.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/protobuf/proto"
)

const (
	// stateVolumeMarkerFile is the snapshot file a checkpoint writes in place
	// of the archives of what the actor's state volume holds. Each line names
	// one thing the volume holds: volumeRootfsUpper or volumeDurableDir.
	stateVolumeMarkerFile = "state-volume"

	// volumeRootfsUpper and volumeDurableDir are the directories at the root
	// of a state volume that hold the rootfs uppers and the durable-dir
	// volumes.
	volumeRootfsUpper = "rootfs-upper"
	volumeDurableDir  = "durable-dir"

	// stateVolumeDeviceID names the VM device that carries a state volume
	// the guest mounts.
	stateVolumeDeviceID = "state-volume"
)

// actorStorage is where an actor's rootfs uppers and durable-dir volumes are.
type actorStorage struct {
	// upperDir is the host directory that holds one rootfs upper per
	// container (see kata.UpperWorkDirs).
	upperDir string
	// durableDir is the host directory that holds one directory per
	// durable-dir volume. Empty when the guest mounts them from guest.
	durableDir string
	// upperOnVolume and durableOnVolume are whether the actor's state volume
	// holds the rootfs uppers and the durable-dir volumes.
	upperOnVolume   bool
	durableOnVolume bool
	// guest is the state volume the guest mounts, or nil.
	guest *guestVolume
}

// guestVolume is a state volume the worker attaches to the guest as a device.
type guestVolume struct {
	form ateworkerpb.StateVolumeForm
	// path is the image file or the vhost-user-blk socket on the host.
	path         string
	fstype       string
	mountOptions []string
}

// onVolume reports whether the actor's state volume holds any of its storage.
func (st actorStorage) onVolume() bool {
	return st.upperOnVolume || st.durableOnVolume
}

// resolveActorStorage returns where the actor's rootfs uppers and durable-dir
// volumes are: under the actor's own directories, or on volume if it is set.
func resolveActorStorage(actorDirs *ateworkerpb.ActorDirs, volume *ateworkerpb.StateVolume) (actorStorage, error) {
	if volume == nil {
		return actorStorage{
			upperDir:   rootfsUpperDir(actorDirs),
			durableDir: actorDirs.GetDurableDirVolumeMountsDir(),
		}, nil
	}
	switch volume.GetForm() {
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR:
		return actorStorage{
			upperDir:        filepath.Join(volume.GetPath(), volumeRootfsUpper),
			durableDir:      filepath.Join(volume.GetPath(), volumeDurableDir),
			upperOnVolume:   true,
			durableOnVolume: true,
		}, nil
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE, ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK:
		if volume.GetFstype() == "" {
			return actorStorage{}, apierror.InvalidArgument("state volume form %v needs a filesystem type", volume.GetForm())
		}
		// The rootfs uppers stay in the actor's own directory. The host
		// overlays them on the image, so they cannot be in the guest.
		return actorStorage{
			upperDir:        rootfsUpperDir(actorDirs),
			durableOnVolume: true,
			guest: &guestVolume{
				form:         volume.GetForm(),
				path:         volume.GetPath(),
				fstype:       volume.GetFstype(),
				mountOptions: volume.GetMountOptions(),
			},
		}, nil
	default:
		return actorStorage{}, apierror.InvalidArgument("state volume form %v is not supported", volume.GetForm())
	}
}

// actorDirs returns dirs with the durable-dir volumes directory replaced by
// the state volume's, when the host mounts the volume. Container specs and
// the guest share take the volumes' location from there.
func (st actorStorage) actorDirs(dirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
	if !st.durableOnVolume || st.guest != nil {
		return dirs
	}
	out := proto.CloneOf(dirs)
	out.DurableDirVolumeMountsDir = st.durableDir
	return out
}

// guestDurableDir is the guest directory that holds the durable-dir volumes
// when the guest mounts the state volume. Empty when they come through the
// share.
func (st actorStorage) guestDurableDir() string {
	if st.guest == nil {
		return ""
	}
	return path.Join(kata.GuestStateVolumeDir, volumeDurableDir)
}

// guestStateVolume returns the state volume as the kata agent mounts it, with
// a directory for each durable-dir volume. It returns nil when the guest
// mounts no state volume.
func (st actorStorage) guestStateVolume(volumes []string) *kata.GuestStateVolume {
	if st.guest == nil {
		return nil
	}
	v := &kata.GuestStateVolume{
		Fstype:  st.guest.fstype,
		Options: st.guest.mountOptions,
		Dirs:    []kata.GuestDir{{Path: volumeDurableDir, Mode: 0o755}},
	}
	switch st.guest.form {
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE:
		// The guest image is the VM's first pmem device, /dev/pmem0.
		v.Device, v.Pmem = "/dev/pmem1", true
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK:
		// The VM's only virtio-blk disk.
		v.Device = "/dev/vda"
	}
	for _, vol := range volumes {
		// 0777 as atelet creates one on the host.
		v.Dirs = append(v.Dirs, kata.GuestDir{Path: path.Join(volumeDurableDir, vol), Mode: 0o777})
	}
	return v
}

// addDevice adds the device that carries the volume to a VM's config.
func (v *guestVolume) addDevice(cfg *ch.VmConfig) {
	switch v.form {
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE:
		cfg.Pmem = append(cfg.Pmem, ch.PmemConfig{ID: stateVolumeDeviceID, File: v.path})
	case ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK:
		// One queue of cloud-hypervisor's default size.
		cfg.Disks = append(cfg.Disks, ch.DiskConfig{ID: stateVolumeDeviceID, VhostUser: true, VhostSocket: v.path, NumQueues: 1, QueueSize: 128})
	}
}

// prepareVolumeDirs creates the directories the actor uses on a state volume
// the host mounts: the rootfs upper directory and one directory per
// durable-dir volume. With empty set it first removes the durable-dir
// volumes, for an actor that starts with none. It does nothing for an actor
// without a state volume, whose directories atelet prepares, or for a volume
// the guest mounts, whose directories the guest creates.
func (st actorStorage) prepareVolumeDirs(volumes []string, empty bool) error {
	if !st.onVolume() || st.guest != nil {
		return nil
	}
	if err := os.MkdirAll(st.upperDir, 0o700); err != nil {
		return fmt.Errorf("while creating rootfs upper dir on the state volume: %w", err)
	}
	if empty {
		if err := os.RemoveAll(st.durableDir); err != nil {
			return fmt.Errorf("while emptying durable-dir volumes on the state volume: %w", err)
		}
	}
	if err := os.MkdirAll(st.durableDir, 0o755); err != nil {
		return fmt.Errorf("while creating durable-dir volumes dir on the state volume: %w", err)
	}
	// The guest can replace an entry of durableDir, so each volume directory
	// is checked and created through os.Root, which does not follow a symlink
	// out of it.
	root, err := os.OpenRoot(st.durableDir)
	if err != nil {
		return fmt.Errorf("while opening durable-dir volumes dir on the state volume: %w", err)
	}
	defer root.Close()
	for _, vol := range volumes {
		info, err := root.Lstat(vol)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// 0777 as atelet creates one. Chmod, because Mkdir applies the umask.
			if err := root.Mkdir(vol, 0o777); err != nil {
				return fmt.Errorf("while creating durable-dir volume %q on the state volume: %w", vol, err)
			}
			if err := root.Chmod(vol, 0o777); err != nil {
				return fmt.Errorf("while setting mode of durable-dir volume %q on the state volume: %w", vol, err)
			}
		case err != nil:
			return fmt.Errorf("while checking durable-dir volume %q on the state volume: %w", vol, err)
		case !info.IsDir():
			return fmt.Errorf("durable-dir volume %q on the state volume is not a directory", vol)
		}
	}
	return nil
}

// guestShutdownTimeout bounds how long a guest takes to sync its filesystems
// and power off once its agent is told to stop.
const guestShutdownTimeout = time.Minute

// shutDownGuest stops the actor's containers and waits for the guest to power
// off. The kata agent syncs the guest's filesystems before it powers the
// guest off, so a state volume the guest mounts is complete once the VMM has
// exited.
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
	// The VMM exits when the guest powers off, which watchVM would otherwise
	// report as a crash.
	ra.stopping.Store(true)
	ctx, cancel := context.WithTimeout(ctx, guestShutdownTimeout)
	defer cancel()
	// The agent can exit before it answers, so the VMM's exit is what counts.
	destroyErr := agent.DestroySandbox(ctx)
	select {
	case <-ra.chProc.Done():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("the guest did not power off: %w (DestroySandbox: %v)", ctx.Err(), destroyErr)
	}
}

// volumeContents is what a snapshot left on the actor's state volume instead
// of archiving it.
type volumeContents struct {
	upper   bool
	durable bool
}

// writeStateVolumeMarker writes stateVolumeMarkerFile into checkpointDir,
// listing what the state volume holds, and returns its name.
func writeStateVolumeMarker(checkpointDir string, st actorStorage) (string, error) {
	var lines []string
	if st.upperOnVolume {
		lines = append(lines, volumeRootfsUpper)
	}
	if st.durableOnVolume {
		lines = append(lines, volumeDurableDir)
	}
	file := filepath.Join(checkpointDir, stateVolumeMarkerFile)
	if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("while writing %s: %w", stateVolumeMarkerFile, err)
	}
	return stateVolumeMarkerFile, nil
}

// readStateVolumeMarker returns what the snapshot in dir left on a state
// volume. A snapshot without the marker left nothing there.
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
		switch name := strings.TrimSpace(line); name {
		case volumeRootfsUpper:
			c.upper = true
		case volumeDurableDir:
			c.durable = true
		case "":
		default:
			return volumeContents{}, fmt.Errorf("%s names %q, which this worker does not know", stateVolumeMarkerFile, name)
		}
	}
	return c, nil
}

// restoresFromVolume returns what a restore of the snapshot in restoreDir
// takes from the actor's state volume instead of the snapshot's archives. It
// fails when the snapshot left something on a state volume that the actor's
// storage does not hold there, and when the snapshot archived the durable-dir
// volumes and the guest mounts them: the host cannot extract into those.
func (st actorStorage) restoresFromVolume(restoreDir string) (volumeContents, error) {
	c, err := readStateVolumeMarker(restoreDir)
	if err != nil {
		return volumeContents{}, err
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
