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

package oversell // 这个控制器的包名：对应 internal/controller/oversell 目录

import ( // 需要的包
	"context" // ctx：Manager 传入，取消时 Reconcile 应尽快返回

	corev1 "k8s.io/api/core/v1"                 // corev1.NodeList：要统计 Node
	"k8s.io/apimachinery/pkg/labels"            // labels.SelectorFromSet：标签选择器
	"k8s.io/apimachinery/pkg/runtime"           // runtime.Scheme：r.Scheme 字段的类型
	ctrl "sigs.k8s.io/controller-runtime"       // controller-runtime 的主包，别名 ctrl
	"sigs.k8s.io/controller-runtime/pkg/client" // client.Client、client.IgnoreNotFound
	"sigs.k8s.io/controller-runtime/pkg/log"    // log.FromContext：取当前 goroutine 的日志

	oversellv1 "github.com/pro12221/shell-operator/api/oversell/v1" // 本项目的 API 类型
) // import 结束

// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct { // kubebuilder 脚手架生成的控制器
	client.Client                 // 内嵌 client.Client：r.Get/r.List/r.Status() 都来自它（匿名字段的语法）
	Scheme        *runtime.Scheme // 对象所属的 scheme：设置 OwnerReference 时要用
} // 结构体结束

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch // 读 Policy
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch // 写 Policy 的 status
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch // 读 Node（"" 是核心组）

// Reconcile 是调谐函数：每次有与这个 Policy 相关的事件，Manager 都会带着对象的名字调用它一次。
// 注释里的【①】【②】【③】对应第 2 章运行时图里的三个步骤。
func (r *OversellPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) { // req 里只有名字和 namespace
	logger := log.FromContext(ctx) // 从 ctx 取 logger：日志自动带上请求信息

	// 【①】按名字读取 Policy。r.Get 对内置资源和自定义资源都读本地缓存，不访问 API Server。
	var policy oversellv1.OversellPolicy                            // 先声明空对象，Get 往里填
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil { // 读不到时
		// 对象可能已经被删除，这时不做任何事。
		return ctrl.Result{}, client.IgnoreNotFound(err) // IgnoreNotFound：NotFound 当作正常返回
	} // if 结束

	// 【②】读取全部 Node（同样来自缓存），统计有多少个匹配 spec.nodeSelector。
	var nodeList corev1.NodeList                   // 存放 List 的结果
	if err := r.List(ctx, &nodeList); err != nil { // List 失败
		return ctrl.Result{}, err // 返回错误：Manager 会重新排队
	} // if 结束
	selector := labels.SelectorFromSet(policy.Spec.NodeSelector) // 把 map 转成选择器对象
	var matched int32                                            // 计数器
	for i := range nodeList.Items {                              // 遍历每个节点（只要下标）
		if selector.Matches(labels.Set(nodeList.Items[i].Labels)) { // 标签全部匹配才算命中
			matched++ // 计数
		} // if 结束
	} // for 结束

	// 【③】把结果写进 status。写操作直接发给 API Server；内容没变时不写，避免无意义的更新。
	if policy.Status.MatchedNodes != matched { // 数字变了才写
		policy.Status.MatchedNodes = matched                    // 更新本地副本
		if err := r.Status().Update(ctx, &policy); err != nil { // 写 status 子资源
			return ctrl.Result{}, err // 写失败：重新排队
		} // if 结束
	} // if 结束

	logger.Info("reconciled OversellPolicy", "cpuOvercommit", policy.Spec.CPUOvercommit, "matchedNodes", matched) // 输出一条结构化日志
	return ctrl.Result{}, nil                                                                                     // Result{} 表示"不需要重新排队"；nil 表示没有错误
} // Reconcile 结束

// SetupWithManager describes which objects this controller watches and how it processes them.
// For(&OversellPolicy{}) means: every add, update or delete of an OversellPolicy puts its name into the queue.
func (r *OversellPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error { // main.go 启动时调用一次
	return ctrl.NewControllerManagedBy(mgr). // 建造者模式：链式调用
							For(&oversellv1.OversellPolicy{}). // 监听哪种对象（决定队列里进什么 key）
							Named("oversell-oversellpolicy").  // 控制器名（指标里显示）
							Complete(r)                        // r 就是 Reconciler：Complete 收尾并注册
} // SetupWithManager 结束
