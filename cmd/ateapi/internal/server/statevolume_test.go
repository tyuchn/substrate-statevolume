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

package server

import (
	"context"
	"net"
	"sync"
	"testing"

	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/internal/apierror"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type fakeStateVolumeControlServer struct {
	statevolume.UnimplementedControlProviderServer
	handle string
}

func (f *fakeStateVolumeControlServer) CreateVolume(_ context.Context, _ *statevolume.CreateVolumeRequest) (*statevolume.CreateVolumeResponse, error) {
	return &statevolume.CreateVolumeResponse{VolumeHandle: f.handle}, nil
}

func startControlProviderUnixServer(t *testing.T, handle string) string {
	t.Helper()
	sock := t.TempDir() + "/ctrl.sock"
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer()
	statevolume.RegisterControlProviderServer(srv, &fakeStateVolumeControlServer{handle: handle})
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return sock
}

func TestDynamicStateVolumeClientResolveTarget(t *testing.T) {
	tests := []struct {
		name     string
		explicit string
		services []corev1.Service
		want     string
		wantCode codes.Code
	}{
		{
			name:     "explicit address bypasses service lookup",
			explicit: "dns:///custom.ns.svc:9000",
			want:     "dns:///custom.ns.svc:9000",
		},
		{
			name:     "no matching service",
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "single service with named grpc port",
			services: []corev1.Service{{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "statevolume-glovebox-controller",
					Namespace: "statevolume-glovebox",
					Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{
						{Name: "metrics", Port: 9090},
						{Name: "grpc", Port: 8447},
					},
				},
			}},
			want: "dns:///statevolume-glovebox-controller.statevolume-glovebox.svc:8447",
		},
		{
			name: "single service with one unnamed port",
			services: []corev1.Service{{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "sv-ctrl",
					Namespace: "ate-system",
					Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{{Port: 50051}},
				},
			}},
			want: "dns:///sv-ctrl.ate-system.svc:50051",
		},
		{
			name: "single service with ambiguous unnamed ports",
			services: []corev1.Service{{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "sv-ctrl",
					Namespace: "ate-system",
					Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{{Name: "a", Port: 8447}, {Name: "b", Port: 8448}},
				},
			}},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "multiple matching services fail loudly",
			services: []corev1.Service{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "ctrl-a",
						Namespace: "ns-a",
						Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
					},
					Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "grpc", Port: 8447}}},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "ctrl-b",
						Namespace: "ns-b",
						Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
					},
					Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "grpc", Port: 8447}}},
				},
			},
			wantCode: codes.FailedPrecondition,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kc := fake.NewSimpleClientset()
			for i := range tc.services {
				if _, err := kc.CoreV1().Services(tc.services[i].Namespace).Create(t.Context(), &tc.services[i], metav1.CreateOptions{}); err != nil {
					t.Fatalf("create Service: %v", err)
				}
			}
			c := newDynamicStateVolumeClient(kc, tc.explicit)
			t.Cleanup(c.close)

			got, err := c.resolveTarget(t.Context())
			if tc.wantCode != codes.OK {
				if apierror.Code(err) != tc.wantCode {
					t.Fatalf("resolveTarget err = %v (code %v), want code %v", err, apierror.Code(err), tc.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveTarget: %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolveTarget = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDynamicStateVolumeClientDiscoversAfterStartupAndRebinds(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := newDynamicStateVolumeClient(kc, "")
	t.Cleanup(c.close)

	sock1 := startControlProviderUnixServer(t, "sv-handle-1")
	sock2 := startControlProviderUnixServer(t, "sv-handle-2")

	var mu sync.Mutex
	var dialed []string
	c.dialFn = func(target string) (*grpc.ClientConn, error) {
		mu.Lock()
		dialed = append(dialed, target)
		mu.Unlock()
		switch target {
		case "dns:///ctrl-1.ns1.svc:8447":
			return grpc.NewClient("unix://"+sock1, grpc.WithTransportCredentials(insecure.NewCredentials()))
		case "dns:///ctrl-2.ns2.svc:8447":
			return grpc.NewClient("unix://"+sock2, grpc.WithTransportCredentials(insecure.NewCredentials()))
		default:
			return nil, apierror.Unavailable("unknown target %s", target)
		}
	}

	// Before any plugin Service exists, calls fail with FailedPrecondition.
	_, err := c.CreateVolume(t.Context(), &statevolume.CreateVolumeRequest{Name: "v1"})
	if apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("before plugin exists: got %v (code %v), want FailedPrecondition", err, apierror.Code(err))
	}

	// Installing the Service enables subsequent calls with zero server restart.
	svc1 := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ctrl-1",
			Namespace: "ns1",
			Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
		},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "grpc", Port: 8447}}},
	}
	if _, err := kc.CoreV1().Services("ns1").Create(t.Context(), svc1, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create svc1: %v", err)
	}
	resp, err := c.CreateVolume(t.Context(), &statevolume.CreateVolumeRequest{Name: "v1"})
	if err != nil {
		t.Fatalf("after svc1 created: %v", err)
	}
	if resp.GetVolumeHandle() != "sv-handle-1" {
		t.Fatalf("VolumeHandle = %q, want sv-handle-1", resp.GetVolumeHandle())
	}

	// Replacing the Service re-dials to the new target; identical target hits cache.
	resp, err = c.CreateVolume(t.Context(), &statevolume.CreateVolumeRequest{Name: "v1"})
	if err != nil || resp.GetVolumeHandle() != "sv-handle-1" {
		t.Fatalf("cached call: resp=%v err=%v", resp, err)
	}
	if err := kc.CoreV1().Services("ns1").Delete(t.Context(), "ctrl-1", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete svc1: %v", err)
	}
	svc2 := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ctrl-2",
			Namespace: "ns2",
			Labels:    map[string]string{"ate.dev/statevolume-controller": "true"},
		},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "grpc", Port: 8447}}},
	}
	if _, err := kc.CoreV1().Services("ns2").Create(t.Context(), svc2, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create svc2: %v", err)
	}
	resp, err = c.CreateVolume(t.Context(), &statevolume.CreateVolumeRequest{Name: "v2"})
	if err != nil {
		t.Fatalf("after svc2 created: %v", err)
	}
	if resp.GetVolumeHandle() != "sv-handle-2" {
		t.Fatalf("VolumeHandle = %q, want sv-handle-2", resp.GetVolumeHandle())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(dialed) != 2 {
		t.Fatalf("dialed = %v, want 2 dials (one per target change)", dialed)
	}
}
