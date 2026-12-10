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

package kata

import (
	"context"
	"testing"
	"time"

	"github.com/containerd/ttrpc"
	"github.com/google/go-cmp/cmp"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/third_party/kata/agentpb"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The sandbox mounts the share first, then the actor's state volume, then
// creates the volume's directories on it.
func TestCreateSandboxForActor_Storages(t *testing.T) {
	share := &agentpb.Storage{Driver: "virtio-fs", Source: "kataShared", Fstype: "virtiofs", Options: []string{"nodev"}, MountPoint: "/run/kata-containers/shared/containers/"}
	dirs := []GuestDir{{Path: "durable-dir", Mode: 0o755}, {Path: "durable-dir/data", Mode: 0o777}}
	wantDirs := []*agentpb.Storage{
		{Driver: "local", Options: []string{"mode=0755"}, MountPoint: "/run/kata-containers/sandbox/state-volume/durable-dir"},
		{Driver: "local", Options: []string{"mode=0777"}, MountPoint: "/run/kata-containers/sandbox/state-volume/durable-dir/data"},
	}
	tests := []struct {
		name   string
		volume *GuestStateVolume
		want   []*agentpb.Storage
	}{{
		name: "no state volume",
		want: []*agentpb.Storage{share},
	}, {
		name:   "pmem image",
		volume: &GuestStateVolume{Device: "/dev/pmem1", Pmem: true, Fstype: "ext4", Options: []string{"dax", "noatime"}, Dirs: dirs},
		want: append([]*agentpb.Storage{share,
			{Driver: "virtio-fs", Source: "/dev/pmem1", Fstype: "ext4", Options: []string{"dax", "noatime", "nodev"}, MountPoint: "/run/kata-containers/sandbox/state-volume"},
		}, wantDirs...),
	}, {
		name:   "disk on cold boot",
		volume: &GuestStateVolume{Device: "/dev/vda", Fstype: "btrfs", Options: []string{"noatime"}, Dirs: dirs},
		want: append([]*agentpb.Storage{share,
			{Driver: "blk", Source: "/dev/vda", Fstype: "btrfs", Options: []string{"noatime", "nodev"}, MountPoint: "/run/kata-containers/sandbox/state-volume"},
		}, wantDirs...),
	}, {
		name:   "disk on restore keeps directory modes",
		volume: &GuestStateVolume{Device: "/dev/vda", Fstype: "btrfs", Options: []string{"noatime"}, Dirs: []GuestDir{{Path: "durable-dir"}, {Path: "durable-dir/data"}}},
		want: []*agentpb.Storage{share,
			{Driver: "blk", Source: "/dev/vda", Fstype: "btrfs", Options: []string{"noatime", "nodev"}, MountPoint: "/run/kata-containers/sandbox/state-volume"},
			{Driver: "local", MountPoint: "/run/kata-containers/sandbox/state-volume/durable-dir"},
			{Driver: "local", MountPoint: "/run/kata-containers/sandbox/state-volume/durable-dir/data"},
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got *agentpb.CreateSandboxRequest
			ac := serveFakeAgent(t, map[string]ttrpc.Method{
				"CreateSandbox": func(_ context.Context, unmarshal func(interface{}) error) (interface{}, error) {
					got = &agentpb.CreateSandboxRequest{}
					return &emptypb.Empty{}, unmarshal(got)
				},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := ac.CreateSandboxForActor(ctx, CreateSandboxOpts{SandboxID: "sb", Hostname: "host", StateVolume: tc.volume}); err != nil {
				t.Fatalf("CreateSandboxForActor: %v", err)
			}
			if diff := cmp.Diff(tc.want, got.GetStorages(), protocmp.Transform()); diff != "" {
				t.Errorf("CreateSandbox storages (-want +got):\n%s", diff)
			}
		})
	}
}

// With an overlay, the agent mounts the container's rootfs itself: the image
// from the share below, the guest's own directories above, at the place it
// runs the container from.
func TestStartRootfsContainer_Overlay(t *testing.T) {
	overlay := &GuestOverlay{UpperDir: "/run/vol/rootfs-upper/a/app/fs", WorkDir: "/run/vol/rootfs-upper/a/app/work"}
	tests := []struct {
		name         string
		overlay      *GuestOverlay
		wantRoot     string
		wantStorages []*agentpb.Storage
	}{{
		name:     "the host overlays the rootfs",
		wantRoot: "/run/kata-containers/shared/containers/c_app/rootfs",
	}, {
		name:     "the guest overlays the rootfs",
		overlay:  overlay,
		wantRoot: "/run/kata-containers/c_app/rootfs",
		wantStorages: []*agentpb.Storage{{
			Driver: "overlayfs",
			Source: "overlay",
			Fstype: "overlay",
			Options: []string{
				"lowerdir=/run/kata-containers/shared/containers/c_app/rootfs/.",
				"upperdir=/run/vol/rootfs-upper/a/app/fs",
				"workdir=/run/vol/rootfs-upper/a/app/work",
				"metacopy=off",
				"index=off",
			},
			DriverOptions: []string{
				"io.katacontainers.volume.overlayfs.create_directory=/run/vol/rootfs-upper/a/app/fs",
				"io.katacontainers.volume.overlayfs.create_directory=/run/vol/rootfs-upper/a/app/work",
			},
			MountPoint: "/run/kata-containers/c_app/rootfs",
		}},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got *agentpb.CreateContainerRequest
			empty := func(_ context.Context, unmarshal func(interface{}) error) (interface{}, error) {
				return &emptypb.Empty{}, unmarshal(&emptypb.Empty{})
			}
			ac := serveFakeAgent(t, map[string]ttrpc.Method{
				"CreateContainer": func(_ context.Context, unmarshal func(interface{}) error) (interface{}, error) {
					got = &agentpb.CreateContainerRequest{}
					return &emptypb.Empty{}, unmarshal(got)
				},
				"CloseStdin":     empty,
				"StartContainer": empty,
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := ac.StartRootfsContainer(ctx, "c_app", &specs.Spec{}, tc.overlay); err != nil {
				t.Fatalf("StartRootfsContainer: %v", err)
			}
			if gotRoot := got.GetOCI().GetRoot().GetPath(); gotRoot != tc.wantRoot {
				t.Errorf("container root = %q, want %q", gotRoot, tc.wantRoot)
			}
			if diff := cmp.Diff(tc.wantStorages, got.GetStorages(), protocmp.Transform()); diff != "" {
				t.Errorf("CreateContainer storages (-want +got):\n%s", diff)
			}
		})
	}
}

// A wrong service or method name here would leave a guest-mounted state
// volume unsynced at every checkpoint that discards the guest.
func TestDestroySandboxReachesAgent(t *testing.T) {
	called := false
	ac := serveFakeAgent(t, map[string]ttrpc.Method{
		"DestroySandbox": func(_ context.Context, unmarshal func(interface{}) error) (interface{}, error) {
			called = true
			return &emptypb.Empty{}, unmarshal(&agentpb.DestroySandboxRequest{})
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ac.DestroySandbox(ctx); err != nil {
		t.Fatalf("DestroySandbox: %v", err)
	}
	if !called {
		t.Error("the agent never received DestroySandbox")
	}
}
