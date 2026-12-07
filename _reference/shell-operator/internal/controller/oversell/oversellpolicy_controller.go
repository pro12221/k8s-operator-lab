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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	oversellv1 "github.com/pro12221/shell-operator/api/oversell/v1"
)

// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile 是调谐函数：每次有与这个 Policy 相关的事件，Manager 都会带着对象的名字调用它一次。
// 注释里的【①】【②】【③】对应第 2 章运行时图里的三个步骤。
func (r *OversellPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 【①】按名字读取 Policy。r.Get 对内置资源和自定义资源都读本地缓存，不访问 API Server。
	var policy oversellv1.OversellPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		// 对象可能已经被删除，这时不做任何事。
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 【②】读取全部 Node（同样来自缓存），统计有多少个匹配 spec.nodeSelector。
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList); err != nil {
		return ctrl.Result{}, err
	}
	selector := labels.SelectorFromSet(policy.Spec.NodeSelector)
	var matched int32
	for i := range nodeList.Items {
		if selector.Matches(labels.Set(nodeList.Items[i].Labels)) {
			matched++
		}
	}

	// 【③】把结果写进 status。写操作直接发给 API Server；内容没变时不写，避免无意义的更新。
	if policy.Status.MatchedNodes != matched {
		policy.Status.MatchedNodes = matched
		if err := r.Status().Update(ctx, &policy); err != nil {
			return ctrl.Result{}, err
		}
	}

	logger.Info("reconciled OversellPolicy", "cpuOvercommit", policy.Spec.CPUOvercommit, "matchedNodes", matched)
	return ctrl.Result{}, nil
}

// SetupWithManager describes which objects this controller watches and how it processes them.
// For(&OversellPolicy{}) means: every add, update or delete of an OversellPolicy puts its name into the queue.
func (r *OversellPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&oversellv1.OversellPolicy{}).
		Named("oversell-oversellpolicy").
		Complete(r)
}
