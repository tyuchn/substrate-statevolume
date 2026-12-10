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

// State volumes for the micro-VM runtime.
//
// An actor with a state volume keeps its rootfs uppers and durable-dir
// volumes on the volume instead of in its own directories on the node. The
// volume outlives the activation, so a checkpoint archives neither and writes
// stateVolumeMarkerFile instead. A restore of a snapshot that has the marker
// uses what the volume holds. A restore of one without it extracts the
// snapshot's archives into the volume, as it would into the actor's
// directories.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/protobuf/proto"
)

// stateVolumeMarkerFile is the snapshot file a checkpoint writes in place of
// the archives of what the actor's state volume holds.
const stateVolumeMarkerFile = "state-volume"

// actorStorage is where an actor's rootfs uppers and durable-dir volumes are
// on the host.
type actorStorage struct {
	// volumeRoot is the host directory PrepareVolume returned, opened with
	// os.Root so symlinks at top level cannot redirect host ops.
	volumeRoot string
	// upperDir holds one rootfs upper per container (see kata.UpperWorkDirs).
	upperDir string
	// durableDir holds one directory per durable-dir volume.
	durableDir string
	// onVolume is whether both are on the actor's state volume.
	onVolume bool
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
			volumeRoot: volume.GetPath(),
			upperDir:   filepath.Join(volume.GetPath(), "rootfs-upper"),
			durableDir: filepath.Join(volume.GetPath(), "durable-dir"),
			onVolume:   true,
		}, nil
	default:
		return actorStorage{}, apierror.InvalidArgument("state volume form %v is not supported", volume.GetForm())
	}
}

// actorDirs returns dirs with the durable-dir volumes directory replaced by
// the storage's. Container specs and the guest share take the volumes'
// location from there.
func (st actorStorage) actorDirs(dirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
	if !st.onVolume {
		return dirs
	}
	out := proto.CloneOf(dirs)
	out.DurableDirVolumeMountsDir = st.durableDir
	return out
}

// prepareVolumeDirs creates the directories the actor uses on its state
// volume: the rootfs upper directory and one directory per durable-dir
// volume. With empty set it first removes the durable-dir volumes, for an
// actor that starts with none. It does nothing for an actor without a state
// volume, whose directories atelet prepares.
func (st actorStorage) prepareVolumeDirs(volumes []string, empty bool) error {
	if !st.onVolume {
		return nil
	}
	volRoot, err := os.OpenRoot(st.volumeRoot)
	if err != nil {
		return fmt.Errorf("while opening state volume directory %q: %w", st.volumeRoot, err)
	}
	defer volRoot.Close()
	if err := ensureRootSubdir(volRoot, "rootfs-upper", 0o700); err != nil {
		return fmt.Errorf("while preparing rootfs upper dir on the state volume: %w", err)
	}
	if empty {
		if info, err := volRoot.Lstat("durable-dir"); err == nil {
			if !info.IsDir() {
				return fmt.Errorf("durable-dir volumes dir on the state volume is not a directory")
			}
			if err := os.RemoveAll(st.durableDir); err != nil {
				return fmt.Errorf("while emptying durable-dir volumes on the state volume: %w", err)
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("while checking durable-dir volumes dir on the state volume: %w", err)
		}
	}
	if err := ensureRootSubdir(volRoot, "durable-dir", 0o755); err != nil {
		return fmt.Errorf("while preparing durable-dir volumes dir on the state volume: %w", err)
	}
	// The guest can replace an entry of durableDir, so each volume directory
	// is checked and created through os.Root, which does not follow a symlink
	// out of it.
	root, err := volRoot.OpenRoot("durable-dir")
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

func ensureRootSubdir(root *os.Root, name string, mode fs.FileMode) error {
	info, err := root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return root.Mkdir(name, mode)
	case err != nil:
		return err
	case !info.IsDir():
		return fmt.Errorf("%q is not a directory", name)
	default:
		return nil
	}
}

// writeStateVolumeMarker writes stateVolumeMarkerFile into checkpointDir and
// returns its name.
func writeStateVolumeMarker(checkpointDir string, volume *ateworkerpb.StateVolume) (string, error) {
	path := filepath.Join(checkpointDir, stateVolumeMarkerFile)
	if err := os.WriteFile(path, []byte(volume.GetForm().String()+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("while writing %s: %w", stateVolumeMarkerFile, err)
	}
	return stateVolumeMarkerFile, nil
}

// snapshotOnStateVolume reports whether the snapshot in dir was taken with a
// state volume, which then holds what the snapshot's archives would.
func snapshotOnStateVolume(dir string) (bool, error) {
	_, err := os.Lstat(filepath.Join(dir, stateVolumeMarkerFile))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("while checking %s: %w", stateVolumeMarkerFile, err)
	}
	return true, nil
}

// restoresFromVolume reports whether a restore of the snapshot in restoreDir
// uses what the actor's state volume holds instead of the snapshot's
// archives. It fails for a snapshot taken with a state volume when the actor
// has none: the snapshot has no archives to restore.
func (st actorStorage) restoresFromVolume(restoreDir string) (bool, error) {
	marked, err := snapshotOnStateVolume(restoreDir)
	if err != nil {
		return false, err
	}
	if marked && !st.onVolume {
		return false, apierror.FailedPrecondition("the snapshot was taken with a state volume, and the actor has none")
	}
	return marked, nil
}
