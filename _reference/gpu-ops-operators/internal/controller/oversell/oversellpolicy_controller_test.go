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

package oversell

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	oversellv1 "github.com/pro12221/gpu-ops-operators/api/oversell/v1"
)

func testOversellPolicy() *oversellv1.OversellPolicy {
	return &oversellv1.OversellPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "batch"},
		Spec: oversellv1.OversellPolicySpec{
			NodeSelector:     map[string]string{"oversell": "true"},
			CPUOvercommit:    100, // +4000m CPU on a 4-core node
			MemoryOvercommit: 50,  // +4Gi memory on an 8Gi node
		},
	}
}

func testOversellNode() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"oversell": "true"}},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
		},
	}
}

func TestOversellIsAppliedIdempotentlyAndReleased(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(oversellv1.AddToScheme(scheme))
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&oversellv1.OversellPolicy{}, &corev1.Node{}).
		WithObjects(testOversellPolicy(), testOversellNode()).
		Build()
	r := &OversellPolicyReconciler{Client: c, Scheme: scheme}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "batch"}}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	// Pass 1 adds the finalizer, pass 2 applies the policy.
	reconcile()
	reconcile()

	node := func() corev1.Node {
		var got corev1.Node
		if err := c.Get(ctx, client.ObjectKey{Name: "n1"}, &got); err != nil {
			t.Fatalf("getting node: %v", err)
		}
		return got
	}
	got := node()
	// The value is a count of millicores: 4000 means "4000m of oversold CPU". MilliValue() must not
	// be used here, because an extended resource of "4000" is 4000 whole units, not 4 cores.
	if cpu := got.Status.Allocatable[oversellv1.CPUResourceName]; cpu.Value() != 4000 {
		t.Errorf("oversold CPU = %s, want 4000 millicore units", cpu.String())
	}
	if mem := got.Status.Allocatable[oversellv1.MemoryResourceName]; mem.Value() != 4*1024*1024*1024 {
		t.Errorf("oversold memory = %s, want 4Gi", mem.String())
	}
	if cpu := got.Status.Capacity[oversellv1.CPUResourceName]; cpu.Value() != 4000 {
		t.Errorf("capacity must carry the oversold CPU too (kubelet removes allocatable-only entries), got %s", cpu.String())
	}
	if got.Annotations[oversellv1.PolicyAnnotation] != "batch" || got.Annotations[oversellv1.BaselineAnnotation] != `{"cpu":"4","memory":"8Gi"}` {
		t.Errorf("annotations = %v", got.Annotations)
	}

	// Reconciling again must not change anything: the values come from the recorded baseline,
	// never from the already oversold node.
	reconcile()
	if cpu := node().Status.Allocatable[oversellv1.CPUResourceName]; cpu.Value() != 4000 {
		t.Errorf("reconcile is not idempotent, oversold CPU = %s", cpu.String())
	}

	var policy oversellv1.OversellPolicy
	if err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &policy); err != nil {
		t.Fatalf("getting policy: %v", err)
	}
	if policy.Status.MatchedNodes != 1 || policy.Status.OversoldNodes != 1 {
		t.Errorf("status = %d matched / %d oversold, want 1 / 1", policy.Status.MatchedNodes, policy.Status.OversoldNodes)
	}

	// The node loses the label: it no longer belongs to the policy and is put back the way it was.
	updated := node()
	updated.Labels["oversell"] = "false"
	if err := c.Update(ctx, &updated); err != nil {
		t.Fatalf("updating node: %v", err)
	}
	reconcile()
	got = node()
	if _, ok := got.Status.Allocatable[oversellv1.CPUResourceName]; ok {
		t.Error("the oversold CPU must be removed from a node that no longer matches")
	}
	if got.Annotations[oversellv1.PolicyAnnotation] != "" {
		t.Errorf("the policy annotation must be removed, got %v", got.Annotations)
	}
}

func TestDeletingThePolicyRestoresTheNodes(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(oversellv1.AddToScheme(scheme))
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&oversellv1.OversellPolicy{}, &corev1.Node{}).
		WithObjects(testOversellPolicy(), testOversellNode()).
		Build()
	r := &OversellPolicyReconciler{Client: c, Scheme: scheme}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "batch"}}
	for range 2 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	var policy oversellv1.OversellPolicy
	if err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &policy); err != nil {
		t.Fatalf("getting policy: %v", err)
	}
	if err := c.Delete(ctx, &policy); err != nil {
		t.Fatalf("deleting policy: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &oversellv1.OversellPolicy{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the policy should be gone once its finalizer is removed, got %v", err)
	}
	var node corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: "n1"}, &node); err != nil {
		t.Fatalf("getting node: %v", err)
	}
	if _, ok := node.Status.Allocatable[oversellv1.CPUResourceName]; ok {
		t.Error("deleting the policy must restore the nodes it oversold")
	}
}

func TestCompareRV(t *testing.T) {
	if compareRV("100", "99") != 1 || compareRV("99", "100") != -1 || compareRV("7", "7") != 0 || compareRV("b", "a") != 1 {
		t.Error("compareRV does not order resourceVersions as expected")
	}
}
