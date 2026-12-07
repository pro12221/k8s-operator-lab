/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package defrag

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	defragv1 "github.com/pro12221/gpu-ops-operators/api/defrag/v1"
)

// podFinalizer keeps pods in the "Terminating" state in the fake client, which has no kubelet
// to finish the deletion. Removing it is what makes the pod disappear.
const podFinalizer = "example.com/hold"

// fakeEvicter stands in for the Eviction API. It records every request and, unless blocked,
// deletes the pod the way a successful eviction does. Because of podFinalizer the pod stays
// in the store with a deletionTimestamp, exactly like a real pod that is terminating.
type fakeEvicter struct {
	client   client.Client
	blocked  bool
	requests []string
}

func (f *fakeEvicter) Evict(ctx context.Context, eviction *policyv1.Eviction) error {
	f.requests = append(f.requests, eviction.Namespace+"/"+eviction.Name)
	if f.blocked {
		return apierrors.NewTooManyRequests("cannot evict pod as it would violate the pod's disruption budget", 0)
	}
	var pod corev1.Pod
	key := client.ObjectKey{Namespace: eviction.Namespace, Name: eviction.Name}
	if err := f.client.Get(ctx, key, &pod); err != nil {
		return err
	}
	return f.client.Delete(ctx, &pod)
}

func testPolicy(dryRun, enabled bool) *defragv1.GPUDefragPolicy {
	return &defragv1.GPUDefragPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rules"},
		Spec: defragv1.GPUDefragPolicySpec{
			NodeSelector:                  map[string]string{"gpu": "true"},
			GPUResourceName:               "nvidia.com/gpu",
			FragmentationThresholdPercent: 50,
			DryRun:                        &dryRun,
			Eviction:                      defragv1.EvictionConfig{Enabled: &enabled, MaxPerNode: ptr.To(int32(1))},
		},
	}
}

func testNode(name string, gpus int64) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"gpu": "true"}},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)},
		},
	}
}

// testPod creates a running GPU pod on a node. With owner set to false the pod is a bare pod.
func testPod(name, node string, gpus int64, owner bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Finalizers: []string{podFinalizer}},
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)},
			}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if owner {
		pod.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs-uid", Controller: ptr.To(true),
		}}
	}
	return pod
}

// fragmentedCluster is the recurring scenario: node "a" uses 1 of 4 GPUs, node "b" uses 3 of 4.
func fragmentedCluster() []client.Object {
	return []client.Object{
		testNode("a", 4), testNode("b", 4),
		testPod("a-1", "a", 1, true),
		testPod("b-1", "b", 1, true), testPod("b-2", "b", 1, true), testPod("b-3", "b", 1, true),
	}
}

func setup(t *testing.T, evicter *fakeEvicter, objs ...client.Object) (context.Context, client.Client, ctrl.Request) {
	t.Helper()
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(defragv1.AddToScheme(scheme))
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&defragv1.GPUDefragPolicy{}).
		WithIndex(&corev1.Pod{}, fieldIndexNodeName, func(obj client.Object) []string {
			return []string{obj.(*corev1.Pod).Spec.NodeName}
		}).
		WithObjects(objs...).
		Build()
	evicter.client = c
	return context.Background(), c, ctrl.Request{NamespacedName: types.NamespacedName{Name: "gpu-rules"}}
}

// reconcileTwice runs the reconciler twice: the first pass adds the finalizer, the second does the work.
func reconcileTwice(t *testing.T, r *GPUDefragPolicyReconciler, ctx context.Context, req ctrl.Request) ctrl.Result {
	t.Helper()
	var res ctrl.Result
	var err error
	for range 2 {
		res, err = r.Reconcile(ctx, req)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}
	return res
}

func getNode(t *testing.T, ctx context.Context, c client.Client, name string) corev1.Node {
	t.Helper()
	var node corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
		t.Fatalf("getting node %s: %v", name, err)
	}
	return node
}

func getPolicy(t *testing.T, ctx context.Context, c client.Client) defragv1.GPUDefragPolicy {
	t.Helper()
	var policy defragv1.GPUDefragPolicy
	if err := c.Get(ctx, client.ObjectKey{Name: "gpu-rules"}, &policy); err != nil {
		t.Fatalf("getting policy: %v", err)
	}
	return policy
}

func TestDryRunOnlyReportsThePlan(t *testing.T) {
	evicter := &fakeEvicter{}
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(true, true))...)
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}
	reconcileTwice(t, r, ctx, req)

	if len(evicter.requests) != 0 {
		t.Errorf("dryRun must not evict, got requests %v", evicter.requests)
	}
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable {
		t.Error("dryRun must not cordon a node")
	}
	policy := getPolicy(t, ctx, c)
	if policy.Status.FragmentPercent != 38 || policy.Status.ProjectedPercent != 0 {
		t.Errorf("fragment percent = %d -> %d, want 38 -> 0", policy.Status.FragmentPercent, policy.Status.ProjectedPercent)
	}
	if len(policy.Status.Evictions) != 1 || policy.Status.Evictions[0].Pod != "ns/a-1" || policy.Status.Evictions[0].Phase != phasePlanned {
		t.Errorf("eviction records = %+v, want one Planned record for ns/a-1", policy.Status.Evictions)
	}
}

func TestEvictionCordonsThenUncordons(t *testing.T) {
	evicter := &fakeEvicter{}
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(false, true))...)
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}
	if res := reconcileTwice(t, r, ctx, req); res.RequeueAfter != drainRetryDelay {
		t.Errorf("a drain in progress must be retried, got %+v", res)
	}

	if len(evicter.requests) != 1 || evicter.requests[0] != "ns/a-1" {
		t.Fatalf("evictions = %v, want [ns/a-1]", evicter.requests)
	}
	node := getNode(t, ctx, c, "a")
	if !node.Spec.Unschedulable || node.Annotations[defragv1.DrainAnnotation] != "gpu-rules" {
		t.Errorf("node a must be cordoned by the policy, got unschedulable=%v annotations=%v", node.Spec.Unschedulable, node.Annotations)
	}

	// The evicted pod is terminating. It still holds its GPU, so nothing new is evicted and
	// the node stays cordoned.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(evicter.requests) != 1 || !getNode(t, ctx, c, "a").Spec.Unschedulable {
		t.Errorf("node a must stay cordoned while its pod terminates, evictions=%v", evicter.requests)
	}

	// The pod finishes terminating: node a has no GPU pods left and is released for scheduling again.
	var pod corev1.Pod
	if err := c.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "a-1"}, &pod); err != nil {
		t.Fatalf("getting pod: %v", err)
	}
	pod.Finalizers = nil
	if err := c.Update(ctx, &pod); err != nil {
		t.Fatalf("removing the pod finalizer: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	node = getNode(t, ctx, c, "a")
	if node.Spec.Unschedulable || node.Annotations[defragv1.DrainAnnotation] != "" {
		t.Errorf("node a must be uncordoned, got unschedulable=%v annotations=%v", node.Spec.Unschedulable, node.Annotations)
	}
}

func TestBlockedEvictionIsReportedAndRetried(t *testing.T) {
	evicter := &fakeEvicter{blocked: true}
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(false, true))...)
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}
	if res := reconcileTwice(t, r, ctx, req); res.RequeueAfter != drainRetryDelay {
		t.Errorf("a blocked drain must be retried, got %+v", res)
	}
	if policy := getPolicy(t, ctx, c); len(policy.Status.Evictions) != 1 || policy.Status.Evictions[0].Phase != phaseBlocked {
		t.Errorf("eviction records = %+v, want one Blocked record", policy.Status.Evictions)
	}
}

func TestBarePodsAreNeverEvicted(t *testing.T) {
	evicter := &fakeEvicter{}
	ctx, c, req := setup(t, evicter, testPolicy(false, true), testNode("a", 4),
		testPod("lonely", "a", 1, false), testNode("b", 4))
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}
	res := reconcileTwice(t, r, ctx, req)

	if len(evicter.requests) != 0 {
		t.Errorf("a pod without an owner must not be evicted, got %v", evicter.requests)
	}
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable {
		t.Error("a node that cannot be emptied must not be cordoned")
	}
	if res.RequeueAfter != 0 {
		t.Errorf("nothing to retry, got %+v", res)
	}
	if policy := getPolicy(t, ctx, c); policy.Status.FragmentPercent != policy.Status.ProjectedPercent {
		t.Errorf("a node with a bare pod cannot be defragmented: %d -> %d", policy.Status.FragmentPercent, policy.Status.ProjectedPercent)
	}
}

func TestDeletingThePolicyUncordonsItsNodes(t *testing.T) {
	evicter := &fakeEvicter{}
	policy := testPolicy(false, true)
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), policy)...)
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}
	reconcileTwice(t, r, ctx, req)
	if !getNode(t, ctx, c, "a").Spec.Unschedulable {
		t.Fatal("precondition: node a should be cordoned")
	}

	if err := c.Delete(ctx, policy); err != nil {
		t.Fatalf("deleting policy: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	err := c.Get(ctx, client.ObjectKey{Name: "gpu-rules"}, &defragv1.GPUDefragPolicy{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the policy should be gone once its finalizer is removed, got %v", err)
	}
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable {
		t.Error("deleting the policy must uncordon the nodes it cordoned")
	}
}
