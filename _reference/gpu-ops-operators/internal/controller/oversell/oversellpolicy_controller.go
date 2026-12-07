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
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	oversellv1 "github.com/pro12221/gpu-ops-operators/api/oversell/v1"
)

// cacheCatchUpDelay is how long to wait when the informer cache has not yet observed our own write.
const cacheCatchUpDelay = 500 * time.Millisecond

// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// writtenRV records, per node, the resourceVersion that the API server returned for our last write.
	// If the cache later hands us a node with an older resourceVersion, the cache has not seen that write yet.
	writtenRV map[string]string
	mu        sync.Mutex
}

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes/status,verbs=get;patch

// Reconcile is part of the main Kubernetes reconciliation loop. It reads the policy and every Node from
// the informer cache, then patches the nodes whose advertised oversold resources differ from the desired ones.
func (r *OversellPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// 【①】读取 Policy。r.Get 读取的是本地缓存。
	var policy oversellv1.OversellPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// The policy is being deleted: undo our changes on every node, then let the deletion proceed.
	if !policy.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&policy, oversellv1.Finalizer) {
			return ctrl.Result{}, nil
		}
		if err := r.releaseNodes(ctx, policy.Name); err != nil {
			return ctrl.Result{}, err
		}
		controllerutil.RemoveFinalizer(&policy, oversellv1.Finalizer)
		return ctrl.Result{}, r.Update(ctx, &policy)
	}

	if !controllerutil.ContainsFinalizer(&policy, oversellv1.Finalizer) {
		controllerutil.AddFinalizer(&policy, oversellv1.Finalizer)
		return ctrl.Result{}, r.Update(ctx, &policy)
	}

	selector := labels.SelectorFromSet(policy.Spec.NodeSelector)

	// 【①】读取全部 Node，同样来自缓存。
	// List is served from the informer cache: no request reaches the API server here.
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return ctrl.Result{}, err
	}

	var matched, oversold int32
	waitingForCache := false
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		owner := node.Annotations[oversellv1.PolicyAnnotation]
		nodeMatches := selector.Matches(labels.Set(node.Labels))
		switch {
		case nodeMatches && (owner == "" || owner == policy.Name):
			matched++
			// 【②】【③】计算期望值；与节点上的实际值不同时才写回。
			done, stale, err := r.ensureOversold(ctx, &policy, node)
			if err != nil {
				return ctrl.Result{}, err
			}
			if stale {
				waitingForCache = true
			}
			if done {
				oversold++
			}
		case !nodeMatches && owner == policy.Name:
			// The node lost a label, so it no longer belongs to this policy: put it back the way it was.
			if err := r.releaseNode(ctx, node); err != nil {
				return ctrl.Result{}, err
			}
		}
		// A node that matches but is owned by another policy is skipped on purpose:
		// one node is oversold by at most one policy.
	}

	if waitingForCache {
		// Our last write is not visible in the cache yet. Re-check shortly instead of writing again
		// from possibly outdated information.
		return ctrl.Result{RequeueAfter: cacheCatchUpDelay}, nil
	}

	// 【④】把结果写进 Policy 的 status。
	if err := r.updateStatus(ctx, &policy, matched, oversold); err != nil {
		return ctrl.Result{}, err
	}
	log.V(1).Info("reconciled policy", "matchedNodes", matched, "oversoldNodes", oversold)
	return ctrl.Result{}, nil
}

// ensureOversold advertises the oversold resources on one node.
// inSync reports that the node already shows the desired state; stale reports that the cache has not
// yet observed our latest write to the node.
func (r *OversellPolicyReconciler) ensureOversold(ctx context.Context, policy *oversellv1.OversellPolicy, node *corev1.Node) (inSync, stale bool, err error) {
	if !r.cacheHasWrite(node) {
		return false, true, nil
	}

	// The baseline is what the kubelet reports, not what is on the node now, so the ratio is never
	// applied to an already oversold value.
	// 【②】期望值 = kubelet 上报的物理可分配量 × 比例。
	cpu := node.Status.Allocatable[corev1.ResourceCPU]
	memory := node.Status.Allocatable[corev1.ResourceMemory]
	baseline, err := json.Marshal(oversellv1.Baseline{CPU: cpu.String(), Memory: memory.String()})
	if err != nil {
		return false, false, err
	}
	// Extended resources are plain integer counts: a Quantity such as "500m" cannot be requested.
	// The CPU is therefore advertised in millicores (4000 means "4 cores' worth"), like Koordinator's
	// batch-cpu, and the memory in bytes.
	want := corev1.ResourceList{
		oversellv1.CPUResourceName: *resource.NewQuantity(
			int64(math.Round(float64(cpu.MilliValue())*float64(policy.Spec.CPUOvercommit)/100)), resource.DecimalSI),
		oversellv1.MemoryResourceName: *resource.NewQuantity(
			int64(math.Round(float64(memory.Value())*float64(policy.Spec.MemoryOvercommit)/100)), resource.BinarySI),
	}

	if node.Annotations[oversellv1.PolicyAnnotation] == policy.Name &&
		node.Annotations[oversellv1.BaselineAnnotation] == string(baseline) &&
		hasAll(node.Status.Capacity, want) && hasAll(node.Status.Allocatable, want) {
		return true, false, nil
	}

	// Two writes, because status and metadata belong to different endpoints:
	//
	//   - status.capacity / status.allocatable go through the "status" subresource
	//     (PATCH /api/v1/nodes/{name}/status), which is what r.Status() uses;
	//   - annotations go through the node itself.
	//
	// Both are merge patches built with MergeFrom, which only sends the fields that changed
	// between "before" and the edited node. A concurrent kubelet write to other fields therefore
	// cannot cause a conflict.
	if node.Status.Capacity == nil {
		node.Status.Capacity = corev1.ResourceList{}
	}
	if node.Status.Allocatable == nil {
		node.Status.Allocatable = corev1.ResourceList{}
	}
	before := client.MergeFrom(node.DeepCopy())
	for name, quantity := range want {
		node.Status.Capacity[name] = quantity
		node.Status.Allocatable[name] = quantity
	}
	// 【③】写回 Node 的 status（走 /status 子资源）和注解。两处都是 merge patch。
	if err := r.Status().Patch(ctx, node, before); err != nil {
		return false, false, fmt.Errorf("patching status of node %s: %w", node.Name, err)
	}

	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	before = client.MergeFrom(node.DeepCopy())
	node.Annotations[oversellv1.PolicyAnnotation] = policy.Name
	node.Annotations[oversellv1.BaselineAnnotation] = string(baseline)
	if err := r.Patch(ctx, node, before); err != nil {
		return false, false, fmt.Errorf("annotating node %s: %w", node.Name, err)
	}
	// node now holds the object the API server returned, including its new resourceVersion.
	r.rememberWrite(node.Name, node.ResourceVersion)
	return true, false, nil
}

// releaseNode removes the oversold resources and our annotations from one node.
func (r *OversellPolicyReconciler) releaseNode(ctx context.Context, node *corev1.Node) error {
	// Removing a key from a map makes MergeFrom emit "key": null, which deletes it on the server.
	if node.Status.Capacity == nil {
		node.Status.Capacity = corev1.ResourceList{}
	}
	if node.Status.Allocatable == nil {
		node.Status.Allocatable = corev1.ResourceList{}
	}
	before := client.MergeFrom(node.DeepCopy())
	delete(node.Status.Capacity, oversellv1.CPUResourceName)
	delete(node.Status.Capacity, oversellv1.MemoryResourceName)
	delete(node.Status.Allocatable, oversellv1.CPUResourceName)
	delete(node.Status.Allocatable, oversellv1.MemoryResourceName)
	if err := r.Status().Patch(ctx, node, before); err != nil {
		return fmt.Errorf("restoring status of node %s: %w", node.Name, err)
	}

	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	before = client.MergeFrom(node.DeepCopy())
	delete(node.Annotations, oversellv1.PolicyAnnotation)
	delete(node.Annotations, oversellv1.BaselineAnnotation)
	if err := r.Patch(ctx, node, before); err != nil {
		return fmt.Errorf("removing annotations from node %s: %w", node.Name, err)
	}
	r.rememberWrite(node.Name, node.ResourceVersion)
	return nil
}

// releaseNodes restores every node that carries the policy's annotation.
func (r *OversellPolicyReconciler) releaseNodes(ctx context.Context, policy string) error {
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return err
	}
	for i := range nodeList.Items {
		if nodeList.Items[i].Annotations[oversellv1.PolicyAnnotation] == policy {
			if err := r.releaseNode(ctx, &nodeList.Items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *OversellPolicyReconciler) updateStatus(ctx context.Context, policy *oversellv1.OversellPolicy, matched, oversold int32) error {
	condition := metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             "Progressing",
		Message:            fmt.Sprintf("%d of %d matched nodes carry the oversold resources", oversold, matched),
		ObservedGeneration: policy.Generation,
	}
	if matched == oversold {
		condition.Status = metav1.ConditionTrue
		condition.Reason = "Ready"
	}
	changed := meta.SetStatusCondition(&policy.Status.Conditions, condition)
	if !changed && policy.Status.ObservedGeneration == policy.Generation &&
		policy.Status.MatchedNodes == matched && policy.Status.OversoldNodes == oversold {
		return nil
	}
	policy.Status.ObservedGeneration = policy.Generation
	policy.Status.MatchedNodes = matched
	policy.Status.OversoldNodes = oversold
	return r.Status().Update(ctx, policy)
}

// rememberWrite stores the resourceVersion of our latest write to a node.
func (r *OversellPolicyReconciler) rememberWrite(node, rv string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writtenRV == nil {
		r.writtenRV = map[string]string{}
	}
	r.writtenRV[node] = rv
}

// cacheHasWrite reports whether the cached node already includes our latest write to it.
func (r *OversellPolicyReconciler) cacheHasWrite(node *corev1.Node) bool {
	r.mu.Lock()
	written := r.writtenRV[node.Name]
	r.mu.Unlock()
	return written == "" || compareRV(node.ResourceVersion, written) >= 0
}

// compareRV orders two resourceVersions. Unparseable values fall back to string order.
func compareRV(a, b string) int {
	ai, aErr := strconv.ParseUint(a, 10, 64)
	bi, bErr := strconv.ParseUint(b, 10, 64)
	if aErr != nil || bErr != nil {
		return strings.Compare(a, b)
	}
	switch {
	case ai < bi:
		return -1
	case ai > bi:
		return 1
	default:
		return 0
	}
}

// hasAll reports whether list holds every entry of want with the same value.
func hasAll(list, want corev1.ResourceList) bool {
	for name, quantity := range want {
		got, ok := list[name]
		if !ok || got.Cmp(quantity) != 0 {
			return false
		}
	}
	return true
}

// 【事件】Node 发生变化时，决定哪些 Policy 需要重新调谐。
// nodesToPolicies enqueues every policy that either already owns the node or whose selector matches it.
func (r *OversellPolicyReconciler) nodesToPolicies(ctx context.Context, obj client.Object) []reconcile.Request {
	var policies oversellv1.OversellPolicyList
	if err := r.List(ctx, &policies); err != nil {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(policies.Items))
	for i := range policies.Items {
		policy := &policies.Items[i]
		owner := obj.GetAnnotations()[oversellv1.PolicyAnnotation]
		if owner == policy.Name || labels.SelectorFromSet(policy.Spec.NodeSelector).Matches(labels.Set(obj.GetLabels())) {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: policy.Name}})
		}
	}
	return requests
}

// SetupWithManager sets up the controller with the Manager.
func (r *OversellPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&oversellv1.OversellPolicy{}).
		Named("oversellpolicy").
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.nodesToPolicies)).
		WithEventFilter(predicate.ResourceVersionChangedPredicate{}).
		Complete(r)
}
