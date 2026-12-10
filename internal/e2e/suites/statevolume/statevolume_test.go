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

// Package statevolume exercises actor state volumes across microVM suspend,
// resume, cold rootfs restore, and cross-node relocation against a live cluster.
package statevolume

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
)

const (
	atespace          = "statevolume"
	durableMountPath  = "/mnt/ate-data"
	stateVolumeBytes  = 2 << 30
	detachWaitTimeout = 2 * time.Minute
	poolRollTimeout   = 3 * time.Minute
	maxSnapshotDelay  = 30 * time.Second
	deletedImageFile  = "/usr/share/doc/ca-certificates/copyright"
)

var fsCapabilities = []string{"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "SETUID", "SETGID"}

func TestStateVolume(t *testing.T) {
	e2e.RequirePreview(t, preview.GateStateVolumes)
	if !e2e.IsMicroVM() {
		t.Skip("state volumes require E2E_SANDBOX_CLASS=microvm")
	}

	ctx := context.Background()
	clients := e2e.GetClients()
	probeAtespace, probeTmpl := e2e.DeployProbe(t, "statevolume")
	src := e2e.SubstrateFixture{
		Atespace:      probeAtespace,
		Name:          e2e.ProbeName,
		PoolNamespace: probeAtespace,
		PoolName:      e2e.ProbeName,
		DeployWith:    "statevolume suite DeployProbe",
	}
	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer router.Close()

	t.Run("RejectsGoldenSnapshotConfig", func(t *testing.T) {
		ns := e2e.CreateNamespace(t)
		tmpl := &ateapi.ActorTemplate{
			Metadata:   &ateapi.ResourceMetadata{Atespace: probeAtespace, Name: "sv-golden-" + ns.Name},
			Containers: probeTmpl.GetContainers(),
			Resources:  probeTmpl.GetResources(),
			SnapshotConfig: &ateapi.SnapshotConfig{
				PreferredFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				StorageLocation:   e2e.SnapshotLocation(t, ns.Name),
				StateVolume:       stateVolumeSpec(),
			},
		}
		_, err := clients.SubstrateAPI.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: tmpl})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("CreateActorTemplate with golden enabled: got %v (%v), want InvalidArgument", err, status.Code(err))
		}
	})

	t.Run("MemoryFidelityAndCrossNodeMove", func(t *testing.T) {
		ns := e2e.CreateNamespace(t)
		nodes := workerNodes(ctx, t, clients)
		var initialSelector map[string]string
		if len(nodes) > 0 {
			initialSelector = map[string]string{corev1.LabelHostname: nodes[0]}
		}
		tmpl := createStateVolumeTemplate(ctx, t, clients, ns, src, "sv-mem-"+ns.Name, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, initialSelector)

		// Cloning an actor from a tag must be refused when the template uses a state volume.
		goldenTag := probeTmpl.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag()
		if goldenTag.GetName() != "" {
			_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: "cloned-" + ns.Name},
				ActorTemplate: e2e.TemplateRef(tmpl),
				SourceTag:     goldenTag,
			}})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("CreateActor with source_tag = %v (%v), want FailedPrecondition", err, status.Code(err))
			}
		}

		actorRef := createActor(ctx, t, clients, tmpl, "mem-"+ns.Name)
		resumed, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()})
		if err != nil {
			t.Fatalf("ResumeActor: %v", err)
		}
		if resumed.GetActor().GetStatus().GetStateVolume().GetVolumeHandle() == "" {
			t.Fatalf("running actor has no state_volume handle: %v", resumed.GetActor().GetStatus())
		}
		node1 := resumed.GetActor().GetStatus().GetWorkerAssignment().GetNodeName()

		writeDurable(ctx, t, router, actorRef, durableMountPath+"/note.txt", "turn-1")
		checkFilesystem(ctx, t, router, actorRef, http.MethodPost)

		// Asynchronous suspend/resume keeps the volume prepared on the same node.
		if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{
			Actor:   actorRef.ToObjectRef(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		}); err != nil {
			t.Fatalf("async SuspendActor: %v", err)
		}
		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor after async suspend: %v", err)
		}
		requireDurable(ctx, t, router, actorRef, durableMountPath+"/note.txt", "turn-1")
		checkFilesystem(ctx, t, router, actorRef, http.MethodGet)

		writeDurable(ctx, t, router, actorRef, durableMountPath+"/note.txt", "before-sync")
		if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
			Actor:   actorRef.ToObjectRef(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		}); err != nil {
			t.Fatalf("sync SuspendActor: %v", err)
		}

		if _, err := clients.SubstrateAPI.CreateTag(ctx, &ateapi.CreateTagRequest{Tag: &ateapi.Tag{
			Metadata:    &ateapi.ResourceMetadata{Atespace: atespace, Name: "tag-" + ns.Name},
			Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
			SourceActor: actorRef.ToObjectRef(),
		}}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CreateTag on state volume actor = %v (%v), want FailedPrecondition", err, status.Code(err))
		}
		if _, err := clients.SubstrateAPI.RevertActor(ctx, &ateapi.RevertActorRequest{Actor: actorRef.ToObjectRef()}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("RevertActor on state volume actor = %v (%v), want FailedPrecondition", err, status.Code(err))
		}

		t.Run("CrossNodeMove", func(t *testing.T) {
			e2e.RequireShortSnapshotDelays(t, ctx, maxSnapshotDelay)
			if len(nodes) < 2 {
				t.Skipf("found %d worker node(s); cross-node move needs at least 2", len(nodes))
			}
			targetNode := nodes[1]
			if node1 == targetNode {
				targetNode = nodes[0]
			}
			waitForDetached(ctx, t, clients, actorRef)
			moveWorkerPoolToNode(ctx, t, clients, ns.Name, "sv-pool", targetNode)
			moved, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()})
			if err != nil {
				t.Fatalf("ResumeActor on %s: %v", targetNode, err)
			}
			if got := moved.GetActor().GetStatus().GetWorkerAssignment().GetNodeName(); got != targetNode {
				t.Fatalf("moved actor node = %q, want %q", got, targetNode)
			}
			requireDurable(ctx, t, router, actorRef, durableMountPath+"/note.txt", "before-sync")
			checkFilesystem(ctx, t, router, actorRef, http.MethodGet)
		})
	})

	t.Run("RootfsFidelityColdRestore", func(t *testing.T) {
		ns := e2e.CreateNamespace(t)
		tmpl := createStateVolumeTemplate(ctx, t, clients, ns, src, "sv-rootfs-"+ns.Name, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, nil)
		actorRef := createActor(ctx, t, clients, tmpl, "rootfs-"+ns.Name)

		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor: %v", err)
		}
		writeDurable(ctx, t, router, actorRef, durableMountPath+"/cold.txt", "rootfs-cold")
		checkFilesystem(ctx, t, router, actorRef, http.MethodPost)

		susp, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
			Actor:   actorRef.ToObjectRef(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		})
		if err != nil {
			t.Fatalf("sync SuspendActor: %v", err)
		}
		if got := latestDurableFidelity(susp.GetActor().GetStatus()); got != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS {
			t.Fatalf("snapshot fidelity = %v, want ROOTFS", got)
		}

		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor after ROOTFS suspend: %v", err)
		}
		requireDurable(ctx, t, router, actorRef, durableMountPath+"/cold.txt", "rootfs-cold")
		checkFilesystem(ctx, t, router, actorRef, http.MethodGet)
	})
}

func stateVolumeSpec() *ateapi.StateVolumeConfig {
	cfg := &ateapi.StateVolumeConfig{CapacityBytes: stateVolumeBytes}
	if form := os.Getenv("E2E_STATEVOLUME_FORM"); form != "" {
		cfg.Parameters = map[string]string{"form": form}
	}
	return cfg
}

func createStateVolumeTemplate(ctx context.Context, t *testing.T, clients *e2e.Clients, ns *e2e.Namespace, src e2e.SubstrateFixture, name string, fidelity ateapi.SnapshotFidelity, nodeSelector map[string]string) *ateapi.ActorTemplate {
	t.Helper()
	var poolTemplate *atev1.WorkerPoolPodTemplate
	if len(nodeSelector) > 0 {
		poolTemplate = &atev1.WorkerPoolPodTemplate{NodeSelector: nodeSelector}
	}
	return e2e.CreateSubstrateTemplateFrom(ctx, t, clients, ns.Name, src, e2e.SubstrateTemplateOptions{
		Atespace:          atespace,
		Name:              name,
		PoolName:          "sv-pool",
		PoolReplicas:      1,
		PoolTemplate:      poolTemplate,
		SandboxConfigName: os.Getenv("E2E_STATEVOLUME_SANDBOX_CONFIG"),
		Labels:            map[string]string{"statevolume": ns.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			PreferredFidelity:    fidelity,
			StorageLocation:      e2e.SnapshotLocation(t, ns.Name),
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
			StateVolume:          stateVolumeSpec(),
		},
		Modify: func(tmpl *ateapi.ActorTemplate) {
			c := tmpl.Containers[0]
			c.VolumeMounts = append(c.VolumeMounts, &ateapi.VolumeMount{Name: "data", MountPath: durableMountPath})
			c.SecurityContext = &ateapi.SecurityContext{
				Capabilities: &ateapi.Capabilities{Add: fsCapabilities},
			}
			tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{
				Name:       "data",
				DurableDir: &ateapi.DurableDirVolumeSource{},
			})
		},
	})
}

func createActor(ctx context.Context, t *testing.T, clients *e2e.Clients, tmpl *ateapi.ActorTemplate, name string) resources.ActorRef {
	t.Helper()
	ref := resources.ActorRef{Atespace: atespace, Name: name}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
		ActorTemplate: e2e.TemplateRef(tmpl),
	}}); err != nil {
		t.Fatalf("CreateActor %s: %v", ref, err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = clients.SubstrateAPI.SuspendActor(cctx, &ateapi.SuspendActorRequest{Actor: ref.ToObjectRef()})
		if _, err := clients.SubstrateAPI.DeleteActor(cctx, &ateapi.DeleteActorRequest{Actor: ref.ToObjectRef()}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup DeleteActor %s: %v", ref, err)
		}
	})
	return ref
}

func workerNodes(ctx context.Context, t *testing.T, clients *e2e.Clients) []string {
	t.Helper()
	list, err := clients.K8s.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("listing nodes: %v", err)
	}
	var labeled, general []string
	for _, n := range list.Items {
		if !nodeReady(n) || hasWorkloadTaint(n) {
			continue
		}
		if n.Labels["statevolume-glovebox/vduse"] == "true" {
			labeled = append(labeled, n.Name)
		}
		general = append(general, n.Name)
	}
	slices.Sort(labeled)
	slices.Sort(general)
	if len(labeled) > 0 {
		return labeled
	}
	return general
}

func nodeReady(n corev1.Node) bool {
	if n.Spec.Unschedulable {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func hasWorkloadTaint(n corev1.Node) bool {
	for _, t := range n.Spec.Taints {
		if t.Key == "ate.dev/workloadType" {
			return true
		}
	}
	return false
}

func waitForDetached(ctx context.Context, t *testing.T, clients *e2e.Clients, ref resources.ActorRef) {
	t.Helper()
	deadline := time.Now().Add(detachWaitTimeout)
	for time.Now().Before(deadline) {
		actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: ref.ToObjectRef()})
		if err == nil && actor.GetStatus().GetAssignedNode() == "" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s to detach: %v", ref, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %s to detach", ref)
}

func moveWorkerPoolToNode(ctx context.Context, t *testing.T, clients *e2e.Clients, namespace, poolName, nodeName string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		wp, err := clients.SubstrateK8s.AteV1().WorkerPools(namespace).Get(ctx, poolName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if wp.Spec.Template == nil {
			wp.Spec.Template = &atev1.WorkerPoolPodTemplate{}
		}
		wp.Spec.Template.NodeSelector = map[string]string{corev1.LabelHostname: nodeName}
		_, err = clients.SubstrateK8s.AteV1().WorkerPools(namespace).Update(ctx, wp, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("updating WorkerPool %s/%s to node %s: %v", namespace, poolName, nodeName, err)
	}

	deadline := time.Now().Add(poolRollTimeout)
	for time.Now().Before(deadline) {
		pods, err := clients.K8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "ate.dev/worker-pool=" + poolName,
		})
		if err == nil && len(pods.Items) == 1 && pods.Items[0].DeletionTimestamp.IsZero() && pods.Items[0].Spec.NodeName == nodeName && podReady(pods.Items[0]) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for WorkerPool %s/%s on %s: %v", namespace, poolName, nodeName, ctx.Err())
		case <-time.After(time.Second):
		}
	}
	t.Fatalf("timed out waiting for WorkerPool %s/%s on node %s", namespace, poolName, nodeName)
}

func podReady(p corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func latestDurableFidelity(st *ateapi.ActorStatus) ateapi.SnapshotFidelity {
	var best *ateapi.Snapshot
	for _, s := range st.GetSnapshots() {
		if d := s.GetDurableSnapshot(); d.GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
			if best == nil || s.GetGeneration() > best.GetGeneration() {
				best = s
			}
		}
	}
	return best.GetFidelity()
}

func callProbeJSON(ctx context.Context, t *testing.T, router *e2e.RouterClient, ref resources.ActorRef, method, path string, out any) {
	t.Helper()
	resp, err := router.Do(ctx, method, ref, path, nil)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s %s body: %v", method, path, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: status %d: %s", method, path, resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, out); err != nil {
		t.Fatalf("decoding %s %s (%s): %v", method, path, body, err)
	}
}

func writeDurable(ctx context.Context, t *testing.T, router *e2e.RouterClient, ref resources.ActorRef, path, content string) {
	t.Helper()
	var res map[string]string
	u := "/writefile?path=" + url.QueryEscape(path) + "&content=" + url.QueryEscape(content)
	callProbeJSON(ctx, t, router, ref, http.MethodGet, u, &res)
	if res["error"] != "" {
		t.Fatalf("writing %s: %s", path, res["error"])
	}
}

func requireDurable(ctx context.Context, t *testing.T, router *e2e.RouterClient, ref resources.ActorRef, path, want string) {
	t.Helper()
	var res map[string]string
	callProbeJSON(ctx, t, router, ref, http.MethodGet, "/readfile?path="+url.QueryEscape(path), &res)
	if res["error"] != "" {
		t.Fatalf("reading %s: %s", path, res["error"])
	}
	if res["content"] != want {
		t.Fatalf("content at %s = %q, want %q", path, res["content"], want)
	}
}

func checkFilesystem(ctx context.Context, t *testing.T, router *e2e.RouterClient, ref resources.ActorRef, method string) {
	t.Helper()
	var res struct {
		Error string
		Files []struct {
			Path, Contents string
			UID, GID, Mode uint32
		}
		DeletedFiles []string
	}
	callProbeJSON(ctx, t, router, ref, method, "/filesystem?nonroot=1", &res)
	if res.Error != "" || len(res.Files) != 2 {
		t.Fatalf("%s /filesystem?nonroot=1 failed: %+v", method, res)
	}
	for _, f := range res.Files {
		if f.Path != "/var/worker-security/owned" && f.Path != "/home/counter/worker-security/owned" {
			t.Fatalf("unexpected filesystem path %q", f.Path)
		}
		if f.UID != 1000 || f.GID != 1000 || f.Mode != 0o2755 || f.Contents != "worker filesystem state" {
			t.Fatalf("filesystem metadata/contents drifted at %s: %+v", f.Path, f)
		}
	}
	if !slices.Equal(res.DeletedFiles, []string{deletedImageFile}) {
		t.Fatalf("deletedFiles = %v, want [%s]", res.DeletedFiles, deletedImageFile)
	}
}
