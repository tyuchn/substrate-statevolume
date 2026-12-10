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

// State volumes.
//
// An actor's state volume holds its rootfs changes and durable-dir volumes
// between activations. atelet has the node plugin prepare the volume before a
// Run or Restore reaches the worker, flush it once a Checkpoint has stopped
// the workload, and release it when the actor's files leave the node: at a
// detach, reboot cleanup, Terminate, or a Checkpoint that keeps no local
// snapshot. In between, a suspended actor's volume stays prepared, so
// resuming it here does not wait for the driver.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"go.ate.dev/substrate/api/ateapi/v1"
	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/atomicfile"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/pluginsocket"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/pkg/sandboxclass"
	"google.golang.org/grpc"
)

// defaultStateVolumePluginDir is where atelet discovers a state volume node
// plugin socket when --statevolume-plugin-socket is empty and StateVolumes is enabled.
const defaultStateVolumePluginDir = "/var/lib/kubelet/plugins"

// stateVolumeAudience is the audience of the worker-for-actor JWT that
// PrepareVolume carries.
const stateVolumeAudience = "statevolume-plugin.ate.dev"

// stateVolumeForms lists the state volume forms each sandbox class accepts,
// most preferred first.
//
// TODO: have workers advertise the forms they accept when they register.
var stateVolumeForms = map[string][]statevolume.VolumeForm{
	sandboxclass.MicroVM: {
		statevolume.VolumeForm_VOLUME_FORM_HOST_DIR,
		statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE,
		statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK,
	},
}

// workerStateVolumeForms maps a plugin API form to the worker's.
var workerStateVolumeForms = map[statevolume.VolumeForm]ateworkerpb.StateVolumeForm{
	statevolume.VolumeForm_VOLUME_FORM_VHOST_USER_BLK: ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_VHOST_USER_BLK,
	statevolume.VolumeForm_VOLUME_FORM_HOST_DIR:       ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_HOST_DIR,
	statevolume.VolumeForm_VOLUME_FORM_RAW_IMAGE:      ateworkerpb.StateVolumeForm_STATE_VOLUME_FORM_RAW_IMAGE,
}

// stateVolumeNode is the node plugin atelet prepares state volumes through.
type stateVolumeNode struct {
	client         statevolume.NodeProviderClient
	jwts           *workerActorJWTs
	explicitSocket string
	pluginRoot     string

	mu         sync.Mutex
	socketPath string
	socketDev  uint64
	socketIno  uint64
	conn       *grpc.ClientConn
	dynClient  statevolume.NodeProviderClient
	closed     bool
}

// newDynamicStateVolumeNode constructs a stateVolumeNode that connects lazily
// on demand, either to explicitSocket or by scanning pluginRoot.
func newDynamicStateVolumeNode(workers ateapi.WorkerServiceClient, explicitSocket, pluginRoot string) *stateVolumeNode {
	jwts := newWorkerActorJWTs(workers)
	jwts.audience = stateVolumeAudience
	return &stateVolumeNode{
		explicitSocket: explicitSocket,
		pluginRoot:     pluginRoot,
		jwts:           jwts,
	}
}

func (n *stateVolumeNode) close() {
	n.mu.Lock()
	conn := n.conn
	n.conn = nil
	n.dynClient = nil
	n.socketPath = ""
	n.closed = true
	n.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (n *stateVolumeNode) getClient() (statevolume.NodeProviderClient, error) {
	if n.client != nil {
		return n.client, nil
	}
	sockPath, dev, ino, err := n.resolveSocketPath()
	if err != nil {
		return nil, err
	}

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, apierror.Unavailable("state volume node client is closed")
	}
	if n.dynClient != nil && n.socketPath == sockPath && n.socketDev == dev && n.socketIno == ino {
		client := n.dynClient
		n.mu.Unlock()
		return client, nil
	}
	n.mu.Unlock()

	conn, err := pluginsocket.Dial(sockPath, pluginsocket.ReadyWait)
	if err != nil {
		return nil, apierror.Unavailable("state volume node plugin dial failed").WithCause(err)
	}
	newClient := statevolume.NewNodeProviderClient(conn)

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = conn.Close()
		return nil, apierror.Unavailable("state volume node client is closed")
	}
	if n.dynClient != nil && n.socketPath == sockPath && n.socketDev == dev && n.socketIno == ino {
		existing := n.dynClient
		n.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	oldConn := n.conn
	n.socketPath = sockPath
	n.socketDev = dev
	n.socketIno = ino
	n.conn = conn
	n.dynClient = newClient
	n.mu.Unlock()

	if oldConn != nil {
		_ = oldConn.Close()
	}
	return newClient, nil
}

func (n *stateVolumeNode) resolveSocketPath() (string, uint64, uint64, error) {
	if n.explicitSocket != "" {
		return statPluginSocket(n.explicitSocket)
	}
	if n.pluginRoot == "" {
		return "", 0, 0, apierror.FailedPrecondition("the actor has a state volume, and atelet has no state volume plugin")
	}
	patterns := []string{
		filepath.Join(n.pluginRoot, "statevolume*", "node.sock"),
		filepath.Join(n.pluginRoot, "*", "statevolume.sock"),
	}
	seen := map[string]struct{}{}
	var matches []string
	for _, pat := range patterns {
		found, err := filepath.Glob(pat)
		if err != nil {
			return "", 0, 0, fmt.Errorf("searching %q for state volume plugin sockets: %w", pat, err)
		}
		for _, p := range found {
			if _, ok := seen[p]; ok {
				continue
			}
			info, err := os.Stat(p)
			if err != nil || info.Mode()&os.ModeSocket == 0 {
				continue
			}
			seen[p] = struct{}{}
			matches = append(matches, p)
		}
	}
	slices.Sort(matches)
	if len(matches) == 0 {
		return "", 0, 0, apierror.FailedPrecondition("the actor has a state volume, and atelet found no state volume plugin socket under %s", n.pluginRoot)
	}
	if len(matches) > 1 {
		return "", 0, 0, apierror.FailedPrecondition("multiple state volume plugin sockets found under %s: %s", n.pluginRoot, strings.Join(matches, ", "))
	}
	return statPluginSocket(matches[0])
}

func statPluginSocket(path string) (string, uint64, uint64, error) {
	if nodepath.UnderBasePath(path) {
		return "", 0, 0, apierror.FailedPrecondition("state volume plugin socket %s is under %s", path, nodepath.BasePath)
	}
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", 0, 0, apierror.FailedPrecondition("the actor has a state volume, and state volume plugin socket %s is not present", path)
		}
		return "", 0, 0, fmt.Errorf("stating state volume plugin socket %s: %w", path, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return "", 0, 0, apierror.FailedPrecondition("state volume plugin path %s is not a Unix socket", path)
	}
	var dev, ino uint64
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		dev = uint64(st.Dev)
		ino = st.Ino
	}
	return path, dev, ino, nil
}

// stateVolumeRecord is the state volume atelet prepared for an actor on this
// node. Checkpoint, Terminate and detach read it, since the control plane
// names the volume only on Run and Restore.
type stateVolumeRecord struct {
	VolumeHandle string `json:"volumeHandle"`
	// Unset until PrepareVolume has returned.
	Attachment *stateVolumeAttachment `json:"attachment,omitempty"`
	// WorkerPodUID is the worker pod the volume was last handed to for a Run
	// or Restore, cleared once CheckpointWorkload finishes. A retried Run or
	// Restore terminates it before resetting or discarding the volume.
	WorkerPodUID string `json:"workerPodUid,omitempty"`
}

// stateVolumeAttachment is the worker's view of a prepared volume.
type stateVolumeAttachment struct {
	Form         string   `json:"form"`
	Path         string   `json:"path"`
	Fstype       string   `json:"fstype,omitempty"`
	MountOptions []string `json:"mountOptions,omitempty"`
}

func (a *stateVolumeAttachment) toWorker() (*ateworkerpb.StateVolume, error) {
	form, ok := ateworkerpb.StateVolumeForm_value[a.Form]
	if !ok {
		return nil, fmt.Errorf("unknown state volume form %q", a.Form)
	}
	return &ateworkerpb.StateVolume{
		Form:         ateworkerpb.StateVolumeForm(form),
		Path:         a.Path,
		Fstype:       a.Fstype,
		MountOptions: a.MountOptions,
	}, nil
}

func writeStateVolumeRecord(actorUID string, rec *stateVolumeRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("while marshaling the state volume record: %w", err)
	}
	path := ateletpath.StateVolumeRecordFile(actorUID)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return wrapFileSystemErr("while creating the state volume record directory", err)
	}
	if err := atomicfile.Write(path, data, 0o600); err != nil {
		return wrapFileSystemErr("while writing the state volume record", err)
	}
	return nil
}

// readStateVolumeRecord returns nil when atelet holds no state volume for the
// actor.
func readStateVolumeRecord(actorUID string) (*stateVolumeRecord, error) {
	data, err := os.ReadFile(ateletpath.StateVolumeRecordFile(actorUID))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, wrapFileSystemErr("while reading the state volume record", err)
	}
	rec := &stateVolumeRecord{}
	if err := json.Unmarshal(data, rec); err != nil {
		return nil, fmt.Errorf("while parsing the state volume record: %w", err)
	}
	return rec, nil
}

// recordStateVolumeWorker records workerPodUID as holding the actor's
// prepared state volume, or clears it when workerPodUID is empty. No-op when
// the actor has no prepared volume.
func recordStateVolumeWorker(actorUID, workerPodUID string) error {
	rec, err := readStateVolumeRecord(actorUID)
	if err != nil || rec == nil || rec.WorkerPodUID == workerPodUID {
		return err
	}
	rec.WorkerPodUID = workerPodUID
	return writeStateVolumeRecord(actorUID, rec)
}

// stateVolumeContents says what PrepareVolume leaves an actor's state volume
// holding. The zero value keeps what the volume holds.
type stateVolumeContents struct {
	// restorePoint, when set, has the driver reset the volume to that
	// restore point.
	restorePoint string
	// discard has the driver empty the volume.
	discard bool
}

// prepareStateVolume has the driver make the actor's state volume usable on
// this node, holding contents, and returns it as the worker takes it. It
// returns nil for an actor without one.
func (s *Atelet) prepareStateVolume(ctx context.Context, actor actorRef, vol *ateletpb.StateVolume, sandboxClass string, contents stateVolumeContents) (*ateworkerpb.StateVolume, error) {
	if vol == nil {
		return nil, nil
	}
	if s.stateVolumes == nil {
		return nil, apierror.FailedPrecondition("the actor has a state volume, and atelet has no state volume plugin")
	}
	client, err := s.stateVolumes.getClient()
	if err != nil {
		return nil, err
	}
	accepted := stateVolumeForms[sandboxClass]
	if len(accepted) == 0 {
		return nil, apierror.FailedPrecondition("sandbox class %q does not support state volumes", sandboxClass)
	}
	caps, err := client.GetCapabilities(ctx, &statevolume.GetCapabilitiesRequest{})
	if err != nil {
		return nil, pluginsocket.CallError(fmt.Errorf("while getting the state volume plugin's capabilities: %w", err))
	}
	// Offer the forms the class accepts that the driver has on this node, in
	// the class's order of preference.
	var forms []statevolume.VolumeForm
	for _, form := range accepted {
		if slices.Contains(caps.GetSupportedForms(), form) {
			forms = append(forms, form)
		}
	}
	if len(forms) == 0 {
		return nil, apierror.FailedPrecondition("the state volume plugin offers %v on this node, and sandbox class %q accepts %v", caps.GetSupportedForms(), sandboxClass, accepted)
	}
	targetDir := ateletpath.StateVolumeTargetDir(actor.uid)
	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating the state volume directory", err)
	}
	// Recorded before the call when absent, so the volume is released even if
	// atelet stops before the driver answers. Keep any prior attachment until
	// PrepareVolume replaces it.
	rec, err := readStateVolumeRecord(actor.uid)
	if err != nil {
		return nil, err
	}
	if rec == nil || rec.VolumeHandle != vol.GetVolumeHandle() {
		rec = &stateVolumeRecord{VolumeHandle: vol.GetVolumeHandle()}
		if err := writeStateVolumeRecord(actor.uid, rec); err != nil {
			return nil, err
		}
	}
	jwt, err := s.stateVolumes.jwts.get(ctx, actor)
	if err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "Calling state volume node plugin PrepareVolume",
		slog.String("actor_uid", actor.uid),
		slog.String("volume_handle", vol.GetVolumeHandle()),
		slog.String("target_dir", targetDir),
		slog.Any("offered_forms", forms),
		slog.String("restore_point", contents.restorePoint),
		slog.Bool("discard_contents", contents.discard))
	resp, err := client.PrepareVolume(ctx, &statevolume.PrepareVolumeRequest{
		VolumeHandle:    vol.GetVolumeHandle(),
		ActorUid:        actor.uid,
		ActorJwt:        jwt,
		TargetDir:       targetDir,
		VolumeContext:   vol.GetVolumeContext(),
		SupportedForms:  forms,
		RestorePoint:    contents.restorePoint,
		DiscardContents: contents.discard,
	})
	if err != nil {
		return nil, pluginsocket.CallError(fmt.Errorf("while preparing the state volume: %w", err))
	}
	attachment, err := checkStateVolumeAttachment(resp.GetAttachment(), forms)
	if err != nil {
		return nil, apierror.Internal("the state volume plugin returned an unusable attachment: %v", err)
	}
	slog.InfoContext(ctx, "State volume node plugin PrepareVolume succeeded",
		slog.String("actor_uid", actor.uid),
		slog.String("volume_handle", vol.GetVolumeHandle()),
		slog.String("form", attachment.Form),
		slog.String("path", attachment.Path))
	rec.Attachment = attachment
	if err := writeStateVolumeRecord(actor.uid, rec); err != nil {
		return nil, err
	}
	return attachment.toWorker()
}

// checkStateVolumeAttachment checks what the driver returned: one of the
// forms atelet offered, at an absolute, clean path under nodepath.BasePath,
// which is the only part of the node a worker reaches. A form the guest
// mounts needs its filesystem type.
func checkStateVolumeAttachment(a *statevolume.VolumeAttachment, offered []statevolume.VolumeForm) (*stateVolumeAttachment, error) {
	if !slices.Contains(offered, a.GetForm()) {
		return nil, fmt.Errorf("form %v was not offered", a.GetForm())
	}
	if a.GetForm() != statevolume.VolumeForm_VOLUME_FORM_HOST_DIR && a.GetFstype() == "" {
		return nil, fmt.Errorf("form %v has no filesystem type", a.GetForm())
	}
	p := a.GetPath()
	// Host paths reach overlayfs mount options, which separate options on ",".
	if !filepath.IsAbs(p) || filepath.Clean(p) != p || !nodepath.UnderBasePath(p) || strings.ContainsAny(p, ",:") {
		return nil, fmt.Errorf("path %q is not a usable path under %s", p, nodepath.BasePath)
	}
	return &stateVolumeAttachment{
		Form:         workerStateVolumeForms[a.GetForm()].String(),
		Path:         p,
		Fstype:       a.GetFstype(),
		MountOptions: a.GetMountOptions(),
	}, nil
}

// preparedStateVolume returns the state volume atelet prepared for the actor,
// as the worker takes it, or nil if it prepared none.
func preparedStateVolume(actorUID string) (*ateworkerpb.StateVolume, error) {
	rec, err := readStateVolumeRecord(actorUID)
	if err != nil || rec == nil || rec.Attachment == nil {
		return nil, err
	}
	return rec.Attachment.toWorker()
}

// flushStateVolume has the driver make the actor's state volume durable, and
// asks it to record a restore point named after the snapshot. It returns
// whether the driver recorded one. The worker has already stopped the
// workload, so an error fails as Internal rather than Unavailable.
func (s *Atelet) flushStateVolume(ctx context.Context, actorUID, snapshotUUID string) (recorded bool, err error) {
	rec, err := readStateVolumeRecord(actorUID)
	if err != nil || rec == nil {
		return false, err
	}
	if s.stateVolumes == nil {
		return false, apierror.FailedPrecondition("the actor has a state volume, and atelet has no state volume plugin")
	}
	client, err := s.stateVolumes.getClient()
	if err != nil {
		return false, err
	}
	targetDir := ateletpath.StateVolumeTargetDir(actorUID)
	slog.InfoContext(ctx, "Calling state volume node plugin FlushVolume",
		slog.String("actor_uid", actorUID),
		slog.String("volume_handle", rec.VolumeHandle),
		slog.String("target_dir", targetDir),
		slog.String("restore_point", snapshotUUID))
	resp, err := client.FlushVolume(ctx, &statevolume.FlushVolumeRequest{
		VolumeHandle: rec.VolumeHandle,
		ActorUid:     actorUID,
		TargetDir:    targetDir,
		RestorePoint: snapshotUUID,
	})
	if err != nil {
		return false, fmt.Errorf("while flushing the state volume: %w", err)
	}
	slog.InfoContext(ctx, "State volume node plugin FlushVolume succeeded",
		slog.String("actor_uid", actorUID),
		slog.String("volume_handle", rec.VolumeHandle),
		slog.Bool("restore_point_recorded", resp.GetRestorePointRecorded()))
	return resp.GetRestorePointRecorded(), nil
}

// releaseStateVolume has the driver release the actor's state volume, then
// forgets it. It does nothing for an actor without a prepared volume. The
// volume's directory is removed only if the driver left it empty, so a failed
// unmount never becomes a deletion of the volume's contents.
func (s *Atelet) releaseStateVolume(ctx context.Context, actorUID string) error {
	rec, err := readStateVolumeRecord(actorUID)
	if err != nil || rec == nil {
		return err
	}
	if s.stateVolumes == nil {
		return apierror.FailedPrecondition("the actor has a state volume, and atelet has no state volume plugin")
	}
	client, err := s.stateVolumes.getClient()
	if err != nil {
		return err
	}
	targetDir := ateletpath.StateVolumeTargetDir(actorUID)
	slog.InfoContext(ctx, "Calling state volume node plugin ReleaseVolume",
		slog.String("actor_uid", actorUID),
		slog.String("volume_handle", rec.VolumeHandle),
		slog.String("target_dir", targetDir))
	if _, err := client.ReleaseVolume(ctx, &statevolume.ReleaseVolumeRequest{
		VolumeHandle: rec.VolumeHandle,
		ActorUid:     actorUID,
		TargetDir:    targetDir,
	}); err != nil {
		return pluginsocket.CallError(fmt.Errorf("while releasing the state volume: %w", err))
	}
	slog.InfoContext(ctx, "State volume node plugin ReleaseVolume succeeded",
		slog.String("actor_uid", actorUID),
		slog.String("volume_handle", rec.VolumeHandle))
	if err := os.Remove(targetDir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return wrapFileSystemErr("while removing the state volume directory", err)
	}
	if err := os.Remove(ateletpath.StateVolumeRecordFile(actorUID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return wrapFileSystemErr("while removing the state volume record", err)
	}
	return nil
}

// stopStaleStateVolumeWorker terminates the worker pod that last received this
// actor's prepared state volume, if a Run or Restore reached the worker without
// a subsequent Checkpoint or Terminate clearing it.
func (s *Atelet) stopStaleStateVolumeWorker(ctx context.Context, target workerStopTarget) error {
	rec, err := readStateVolumeRecord(target.actorUID)
	if err != nil || rec == nil || rec.WorkerPodUID == "" {
		return err
	}
	target.workerPodUID = rec.WorkerPodUID
	if err := s.terminateWorkloadOnWorkerPod(ctx, target); err != nil {
		return err
	}
	return recordStateVolumeWorker(target.actorUID, "")
}
