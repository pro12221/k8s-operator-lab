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
	"fmt"
	"math"
	"reflect"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	defragv1 "github.com/pro12221/gpu-ops-operators/api/defrag/v1"
)

const (
	// fieldIndexNodeName is the Indexer key that answers "which pods run on node X?" without a scan.
	fieldIndexNodeName = "spec.nodeName"

	// drainRetryDelay is how long to wait before retrying a drain that is blocked or still in progress.
	drainRetryDelay = 15 * time.Second

	// The three eviction phases written to status.
	phasePlanned = "Planned"
	phaseEvicted = "Evicted"
	phaseBlocked = "Blocked"
)

// GPUDefragPolicyReconciler reconciles a GPUDefragPolicy object.
type GPUDefragPolicyReconciler struct {
	client.Client
	Scheme  *runtime.Scheme
	Evicter Evicter
}

// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create

// Reconcile is part of the main Kubernetes reconciliation loop. It builds a view of the GPU nodes
// from the informer cache, plans which fragmented nodes to empty, then cordons and evicts.
func (r *GPUDefragPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy defragv1.GPUDefragPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// The policy is being deleted: uncordon every node we cordoned, then let the deletion proceed.
	if !policy.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&policy, defragv1.Finalizer) {
			return ctrl.Result{}, nil
		}
		if err := r.uncordonNodes(ctx, policy.Name); err != nil {
			return ctrl.Result{}, err
		}
		controllerutil.RemoveFinalizer(&policy, defragv1.Finalizer)
		return ctrl.Result{}, r.Update(ctx, &policy)
	}

	if !controllerutil.ContainsFinalizer(&policy, defragv1.Finalizer) {
		controllerutil.AddFinalizer(&policy, defragv1.Finalizer)
		return ctrl.Result{}, r.Update(ctx, &policy)
	}

	// Step 2 on the architecture diagram: read nodes and pods from the cache.
	nodes, views, err := r.collect(ctx, &policy)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Step 3: pure planning, no API calls.
	maxPerNode := ptr.Deref(policy.Spec.Eviction.MaxPerNode, 1)
	plan := planDefrag(views, float64(policy.Spec.FragmentationThresholdPercent)/100, maxPerNode)
	dryRun := ptr.Deref(policy.Spec.DryRun, true)
	realEvict := !dryRun && ptr.Deref(policy.Spec.Eviction.Enabled, false)

	// Step 4: carry out the plan, node by node, in a fixed order so the logs are readable.
	records := make([]defragv1.EvictionRecord, 0)
	blocked := 0
	for _, name := range sortedKeys(plan.Drains) {
		pods := plan.Drains[name]
		node := nodes[name]
		if !realEvict {
			why := "eviction is disabled"
			if dryRun {
				why = "dryRun"
			}
			for _, p := range pods {
				records = append(records, defragv1.EvictionRecord{
					Pod:     p.key(),
					Node:    name,
					Phase:   phasePlanned,
					Message: fmt.Sprintf("%s: would cordon %s and evict %d pod(s)", why, name, len(pods)),
				})
			}
			continue
		}

		// Cordon first. Otherwise the scheduler puts the recreated pods back on the node we are
		// emptying, because it still has free GPUs.
		if err := r.cordon(ctx, &policy, node); err != nil {
			return ctrl.Result{}, err
		}

		for _, p := range pods {
			eviction := &policyv1.Eviction{
				ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace},
			}
			switch err := r.Evicter.Evict(ctx, eviction); {
			case err == nil:
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseEvicted})
			case apierrors.IsNotFound(err):
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseEvicted, Message: "pod was already gone"})
			case apierrors.IsTooManyRequests(err):
				blocked++
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseBlocked, Message: "a PodDisruptionBudget blocks the eviction"})
			default:
				return ctrl.Result{}, fmt.Errorf("evicting pod %s: %w", p.key(), err)
			}
		}
	}

	// Step 5: a node we cordoned that has no pods left to move gets released for scheduling again.
	for name, node := range nodes {
		if _, stillDraining := plan.Drains[name]; stillDraining || node.Annotations[defragv1.DrainAnnotation] != policy.Name {
			continue
		}
		if err := r.uncordon(ctx, node); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.updateStatus(ctx, &policy, nodes, views, plan, records); err != nil {
		return ctrl.Result{}, err
	}

	log.V(1).Info("defrag reconcile done", "fragmentPercent", percentOf(plan.Stranded, plan.Total),
		"projectedPercent", percentOf(plan.StrandedAfter, plan.Total), "nodesToDrain", len(plan.Drains), "blocked", blocked)

	// A drain in progress, or one blocked by a PodDisruptionBudget, needs a retry even if no event arrives.
	if blocked > 0 || (realEvict && len(plan.Drains) > 0) {
		return ctrl.Result{RequeueAfter: drainRetryDelay}, nil
	}
	return ctrl.Result{}, nil
}

// collect builds the node views from the informer cache. It returns the node objects as well,
// because they are needed later for patching.
func (r *GPUDefragPolicyReconciler) collect(ctx context.Context, policy *defragv1.GPUDefragPolicy) (map[string]*corev1.Node, []nodeView, error) {
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList, client.MatchingLabels(policy.Spec.NodeSelector)); err != nil {
		return nil, nil, err
	}
	gpuName := corev1.ResourceName(policy.Spec.GPUResourceName)
	nodes := make(map[string]*corev1.Node, len(nodeList.Items))
	views := make([]nodeView, 0, len(nodeList.Items))
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		total, ok := node.Status.Allocatable[gpuName]
		if !ok || total.Value() <= 0 {
			continue // not a GPU node
		}
		// An indexed list: only the pods with spec.nodeName == node.Name are visited.
		var podList corev1.PodList
		if err := r.List(ctx, &podList, client.MatchingFields{fieldIndexNodeName: node.Name}); err != nil {
			return nil, nil, err
		}
		view := nodeView{Name: node.Name, Total: total.Value()}
		for j := range podList.Items {
			pod := &podList.Items[j]
			if gpus := gpuRequest(pod, gpuName); gpus > 0 && pod.Status.Phase == corev1.PodRunning {
				view.Pods = append(view.Pods, podView{
					Namespace:   pod.Namespace,
					Name:        pod.Name,
					GPUs:        gpus,
					Terminating: pod.DeletionTimestamp != nil,
					Permanent:   pod.DeletionTimestamp == nil && !evictable(pod),
				})
			}
		}
		nodes[node.Name] = node
		views = append(views, view)
	}
	return nodes, views, nil
}

// cordon marks the node unschedulable and records that this policy did it.
func (r *GPUDefragPolicyReconciler) cordon(ctx context.Context, policy *defragv1.GPUDefragPolicy, node *corev1.Node) error {
	if node.Spec.Unschedulable && node.Annotations[defragv1.DrainAnnotation] == policy.Name {
		return nil
	}
	before := client.MergeFrom(node.DeepCopy())
	node.Spec.Unschedulable = true
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations[defragv1.DrainAnnotation] = policy.Name
	return r.Patch(ctx, node, before)
}

// uncordon removes a cordon that this policy put in place. Nodes cordoned by someone else are never touched.
func (r *GPUDefragPolicyReconciler) uncordon(ctx context.Context, node *corev1.Node) error {
	before := client.MergeFrom(node.DeepCopy())
	node.Spec.Unschedulable = false
	delete(node.Annotations, defragv1.DrainAnnotation)
	return r.Patch(ctx, node, before)
}

// uncordonNodes releases every node that carries the policy's drain annotation.
func (r *GPUDefragPolicyReconciler) uncordonNodes(ctx context.Context, policy string) error {
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return err
	}
	for i := range nodeList.Items {
		if nodeList.Items[i].Annotations[defragv1.DrainAnnotation] == policy {
			if err := r.uncordon(ctx, &nodeList.Items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *GPUDefragPolicyReconciler) updateStatus(ctx context.Context, policy *defragv1.GPUDefragPolicy,
	nodes map[string]*corev1.Node, views []nodeView, plan gpuPlan, records []defragv1.EvictionRecord) error {
	sort.Slice(views, func(i, j int) bool { return views[i].Name < views[j].Name })
	nodeStatuses := make([]defragv1.NodeFragmentStatus, 0, len(views))
	for _, v := range views {
		used := v.used()
		nodeStatuses = append(nodeStatuses, defragv1.NodeFragmentStatus{
			Name:         v.Name,
			GPUTotal:     v.Total,
			GPUUsed:      used,
			GPUFree:      v.Total - used,
			UsagePercent: percentOf(v.used(), v.Total),
			Fragmented:   v.usage() > 0 && v.usage() < float64(policy.Spec.FragmentationThresholdPercent)/100,
			Draining:     nodes[v.Name].Annotations[defragv1.DrainAnnotation] == policy.Name,
		})
	}

	reason := "Packed"
	if len(plan.Drains) > 0 {
		reason = "Planned"
		if ptr.Deref(policy.Spec.DryRun, true) == false && ptr.Deref(policy.Spec.Eviction.Enabled, false) {
			reason = "Draining"
		}
	}
	condition := metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            fmt.Sprintf("%d%% of GPUs stranded on fragmented nodes, %d%% after the plan, %d node(s) to drain", percentOf(plan.Stranded, plan.Total), percentOf(plan.StrandedAfter, plan.Total), len(plan.Drains)),
		ObservedGeneration: policy.Generation,
	}
	conditionsChanged := meta.SetStatusCondition(&policy.Status.Conditions, condition)
	status := defragv1.GPUDefragPolicyStatus{
		ObservedGeneration: policy.Generation,
		FragmentPercent:    percentOf(plan.Stranded, plan.Total),
		ProjectedPercent:   percentOf(plan.StrandedAfter, plan.Total),
		Nodes:              nodeStatuses,
		Evictions:          records,
		Conditions:         policy.Status.Conditions,
	}
	if !conditionsChanged && reflect.DeepEqual(policy.Status, status) {
		return nil
	}
	policy.Status = status
	return r.Status().Update(ctx, policy)
}

// objectsToPolicies enqueues every policy whose selector matches the node the object belongs to.
func (r *GPUDefragPolicyReconciler) objectsToPolicies(ctx context.Context, obj client.Object) []reconcile.Request {
	nodeName := obj.GetName()
	if pod, ok := obj.(*corev1.Pod); ok {
		nodeName = pod.Spec.NodeName
		if nodeName == "" {
			return nil
		}
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return nil
	}
	var policies defragv1.GPUDefragPolicyList
	if err := r.List(ctx, &policies); err != nil {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(policies.Items))
	for i := range policies.Items {
		if labels.SelectorFromSet(policies.Items[i].Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: policies.Items[i].Name}})
		}
	}
	return requests
}

// sortedKeys returns the names of the nodes to drain in a fixed order, so that the order of
// evictions does not depend on Go's randomised map iteration.
func sortedKeys(drains map[string][]podView) []string {
	keys := make([]string, 0, len(drains))
	for name := range drains {
		keys = append(keys, name)
	}
	sort.Strings(keys)
	return keys
}

// percentOf returns part as a percentage of whole, rounded to an integer.
func percentOf(part, whole int64) int32 {
	if whole == 0 {
		return 0
	}
	return int32(math.Round(float64(part) / float64(whole) * 100))
}

// SetupWithManager sets up the controller with the Manager.
func (r *GPUDefragPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Index the manager's pod cache by spec.nodeName. Afterwards "pods on node X" is a lookup in a
	// map instead of a walk over every pod in the cluster.
	err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, fieldIndexNodeName,
		func(obj client.Object) []string {
			return []string{obj.(*corev1.Pod).Spec.NodeName}
		})
	if err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&defragv1.GPUDefragPolicy{}).
		Named("gpudefragpolicy").
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.objectsToPolicies)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.objectsToPolicies)).
		WithEventFilter(predicate.NewPredicateFuncs(interesting)).
		Complete(r)
}
