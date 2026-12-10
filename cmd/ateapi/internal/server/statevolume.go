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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	statevolume "go.ate.dev/substrate/api/statevolume/v1"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/grpclb"
	"go.ate.dev/substrate/internal/pluginsocket"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// stateVolumeControllerServiceLabel identifies the Kubernetes Service fronting
// an installed state volume controller plugin when --statevolume-controller-address
// is empty.
const stateVolumeControllerServiceLabel = "ate.dev/statevolume-controller=true"

// dynamicStateVolumeClient resolves and caches a ControlProvider connection
// lazily, either to an explicit address or by discovering a labeled Kubernetes
// Service after ate-api-server has already started.
type dynamicStateVolumeClient struct {
	kubeClient      kubernetes.Interface
	explicitAddress string
	dialFn          func(target string) (*grpc.ClientConn, error)

	mu     sync.Mutex
	target string
	conn   *grpc.ClientConn
	client statevolume.ControlProviderClient
	closed bool
}

var _ statevolume.ControlProviderClient = (*dynamicStateVolumeClient)(nil)

func newDynamicStateVolumeClient(kubeClient kubernetes.Interface, explicitAddress string) *dynamicStateVolumeClient {
	return &dynamicStateVolumeClient{
		kubeClient:      kubeClient,
		explicitAddress: explicitAddress,
		dialFn:          dialStateVolumeController,
	}
}

func (c *dynamicStateVolumeClient) CreateVolume(ctx context.Context, in *statevolume.CreateVolumeRequest, opts ...grpc.CallOption) (*statevolume.CreateVolumeResponse, error) {
	client, err := c.getClient(ctx)
	if err != nil {
		return nil, err
	}
	return client.CreateVolume(ctx, in, opts...)
}

func (c *dynamicStateVolumeClient) CloneVolume(ctx context.Context, in *statevolume.CloneVolumeRequest, opts ...grpc.CallOption) (*statevolume.CloneVolumeResponse, error) {
	client, err := c.getClient(ctx)
	if err != nil {
		return nil, err
	}
	return client.CloneVolume(ctx, in, opts...)
}

func (c *dynamicStateVolumeClient) DeleteVolume(ctx context.Context, in *statevolume.DeleteVolumeRequest, opts ...grpc.CallOption) (*statevolume.DeleteVolumeResponse, error) {
	client, err := c.getClient(ctx)
	if err != nil {
		return nil, err
	}
	return client.DeleteVolume(ctx, in, opts...)
}

func (c *dynamicStateVolumeClient) close() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.client = nil
	c.target = ""
	c.closed = true
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *dynamicStateVolumeClient) getClient(ctx context.Context) (statevolume.ControlProviderClient, error) {
	target, err := c.resolveTarget(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, apierror.Unavailable("state volume plugin client is closed")
	}
	if c.client != nil && c.target == target {
		client := c.client
		c.mu.Unlock()
		return client, nil
	}
	c.mu.Unlock()

	dial := c.dialFn
	if dial == nil {
		dial = dialStateVolumeController
	}
	conn, err := dial(target)
	if err != nil {
		return nil, err
	}
	newClient := statevolume.NewControlProviderClient(conn)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, apierror.Unavailable("state volume plugin client is closed")
	}
	if c.client != nil && c.target == target {
		existing := c.client
		c.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	oldConn := c.conn
	c.target = target
	c.conn = conn
	c.client = newClient
	c.mu.Unlock()

	if oldConn != nil {
		_ = oldConn.Close()
	}
	return newClient, nil
}

func (c *dynamicStateVolumeClient) resolveTarget(ctx context.Context) (string, error) {
	if c.explicitAddress != "" {
		return c.explicitAddress, nil
	}
	if c.kubeClient == nil {
		return "", apierror.FailedPrecondition("the actor has a state volume, and ate-api-server has no state volume plugin")
	}
	svcs, err := c.kubeClient.CoreV1().Services("").List(ctx, metav1.ListOptions{
		LabelSelector: stateVolumeControllerServiceLabel,
	})
	if err != nil {
		return "", fmt.Errorf("listing state volume controller Services: %w", err)
	}
	items := slices.Clone(svcs.Items)
	slices.SortFunc(items, func(a, b corev1.Service) int {
		if n := cmp.Compare(a.Namespace, b.Namespace); n != 0 {
			return n
		}
		return cmp.Compare(a.Name, b.Name)
	})
	if len(items) == 0 {
		return "", apierror.FailedPrecondition("the actor has a state volume, and ate-api-server has no state volume plugin")
	}
	if len(items) > 1 {
		names := make([]string, len(items))
		for i, svc := range items {
			names[i] = svc.Namespace + "/" + svc.Name
		}
		return "", apierror.FailedPrecondition("multiple state volume controller Services match %s: %s", stateVolumeControllerServiceLabel, strings.Join(names, ", "))
	}
	return controllerServiceTarget(&items[0])
}

func controllerServiceTarget(svc *corev1.Service) (string, error) {
	port, err := pickControllerPort(svc)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("dns:///%s.%s.svc:%d", svc.Name, svc.Namespace, port), nil
}

func pickControllerPort(svc *corev1.Service) (int32, error) {
	for _, p := range svc.Spec.Ports {
		if p.Name == "grpc" {
			return p.Port, nil
		}
	}
	if len(svc.Spec.Ports) == 1 {
		return svc.Spec.Ports[0].Port, nil
	}
	return 0, apierror.FailedPrecondition("state volume controller Service %s/%s must expose a single port or a port named grpc", svc.Namespace, svc.Name)
}

// dialStateVolumeController connects to a state volume controller at target: a
// Unix socket path, or a gRPC target such as dns:///svc.ns.svc:8447.
//
// TODO(security): gRPC network targets are dialed in plaintext and
// unauthenticated. Give them pod-identity mTLS like CSI controllers.
func dialStateVolumeController(target string) (*grpc.ClientConn, error) {
	if strings.HasPrefix(target, "/") {
		return pluginsocket.Dial(target, pluginsocket.ReadyWait)
	}
	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithDefaultServiceConfig(grpclb.RoundRobinServiceConfig),
	}, pluginsocket.ReadyWaitOptions(pluginsocket.ReadyWait)...)
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("while dialing the state volume plugin at %s: %w", target, err)
	}
	return conn, nil
}
