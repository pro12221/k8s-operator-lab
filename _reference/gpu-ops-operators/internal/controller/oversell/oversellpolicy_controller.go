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

package oversell // 超卖控制器的包

import ( // 第一组：标准库
	"context"       // ctx
	"encoding/json" // json.Marshal：把 Baseline 序列化进注解
	"fmt"           // fmt.Errorf：带上下文的错误
	"math"          // math.Round：四舍五入
	"strconv"       // strconv.ParseUint：解析 resourceVersion
	"strings"       // strings.Compare：字符串比较兜底
	"sync"          // sync.Mutex：保护 writtenRV
	"time"          // time.Duration：缓存追赶延迟
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                                    // Node、NodeList、ResourceList
	"k8s.io/apimachinery/pkg/api/meta"                             // meta.SetStatusCondition
	"k8s.io/apimachinery/pkg/api/resource"                         // resource.Quantity、NewQuantity
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"                  // metav1.Condition
	"k8s.io/apimachinery/pkg/labels"                               // 标签选择器
	"k8s.io/apimachinery/pkg/runtime"                              // runtime.Scheme
	"k8s.io/apimachinery/pkg/types"                                // types.NamespacedName
	ctrl "sigs.k8s.io/controller-runtime"                          // controller-runtime 主包
	"sigs.k8s.io/controller-runtime/pkg/client"                    // client.Client、MergeFrom
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil" // finalizer 工具
	"sigs.k8s.io/controller-runtime/pkg/handler"                   // handler.EnqueueRequestsFromMapFunc
	logf "sigs.k8s.io/controller-runtime/pkg/log"                  // 日志
	"sigs.k8s.io/controller-runtime/pkg/predicate"                 // 事件过滤器
	"sigs.k8s.io/controller-runtime/pkg/reconcile"                 // reconcile.Request
	// 第三组：本项目的 API 类型
	oversellv1 "github.com/pro12221/gpu-ops-operators/api/oversell/v1" // OversellPolicy 的类型
) // import 结束

// cacheCatchUpDelay is how long to wait when the informer cache has not yet observed our own write.
const cacheCatchUpDelay = 500 * time.Millisecond // 写完之后等缓存追上来再重查的间隔

// OversellPolicyReconciler reconciles a OversellPolicy object.
type OversellPolicyReconciler struct { // 超卖控制器
	client.Client                 // 缓存客户端（匿名字段：r.Get/r.List/r.Status()）
	Scheme        *runtime.Scheme // scheme：这里没直接用，但脚手架保留

	// writtenRV records, per node, the resourceVersion that the API server returned for our last write.
	// If the cache later hands us a node with an older resourceVersion, the cache has not seen that write yet.
	writtenRV map[string]string // 节点名 → 我们最后一次写回的 resourceVersion
	mu        sync.Mutex        // 保护 writtenRV（Reconcile 可能并发执行）
} // 结构体结束

// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies,verbs=get;list;watch;create;update;patch;delete // Policy 全部权限
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/status,verbs=get;update;patch // 写 status
// +kubebuilder:rbac:groups=oversell.example.com,resources=oversellpolicies/finalizers,verbs=update // 改 finalizer
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch // 读 Node
// +kubebuilder:rbac:groups="",resources=nodes/status,verbs=get;patch // 写 Node 的 status

// Reconcile is part of the main Kubernetes reconciliation loop. It reads the policy and every Node from
// the informer cache, then patches the nodes whose advertised oversold resources differ from the desired ones.
func (r *OversellPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) { // req 只有 Policy 的名字
	log := logf.FromContext(ctx) // 从 ctx 取日志

	// 【①】读取 Policy。r.Get 读取的是本地缓存。
	var policy oversellv1.OversellPolicy                            // 空 Policy，Get 往里填
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil { // 读不到
		return ctrl.Result{}, client.IgnoreNotFound(err) // 已删除：正常返回
	} // if 结束

	// The policy is being deleted: undo our changes on every node, then let the deletion proceed.
	if !policy.DeletionTimestamp.IsZero() { // DeletionTimestamp 非零 = 正在删除
		if !controllerutil.ContainsFinalizer(&policy, oversellv1.Finalizer) { // 没有我们的 finalizer
			return ctrl.Result{}, nil // 说明没动过节点：直接放行删除
		} // if 结束
		if err := r.releaseNodes(ctx, policy.Name); err != nil { // 把所有节点还原
			return ctrl.Result{}, err // 还原失败：稍后重试
		} // if 结束
		controllerutil.RemoveFinalizer(&policy, oversellv1.Finalizer) // 摘掉 finalizer
		return ctrl.Result{}, r.Update(ctx, &policy)                  // 更新对象：删除随之继续
	} // if 结束

	if !controllerutil.ContainsFinalizer(&policy, oversellv1.Finalizer) { // 还没有 finalizer
		controllerutil.AddFinalizer(&policy, oversellv1.Finalizer) // 加上（保证将来能清理）
		return ctrl.Result{}, r.Update(ctx, &policy)               // 保存后返回：下一轮再继续
	} // if 结束

	selector := labels.SelectorFromSet(policy.Spec.NodeSelector) // 标签选择器

	// 【①】读取全部 Node，同样来自缓存。
	// List is served from the informer cache: no request reaches the API server here.
	var nodeList corev1.NodeList                   // List 的结果
	if err := r.List(ctx, &nodeList); err != nil { // List 失败
		return ctrl.Result{}, err // 重新排队
	} // if 结束

	var matched, oversold int32     // 两个计数器
	waitingForCache := false        // 是否有节点在等缓存追上
	for i := range nodeList.Items { // 遍历每个节点
		node := &nodeList.Items[i]                               // 取出节点指针
		owner := node.Annotations[oversellv1.PolicyAnnotation]   // 这个节点被哪个 Policy 管理
		nodeMatches := selector.Matches(labels.Set(node.Labels)) // 标签是否匹配
		switch {                                                 // 四种组合
		case nodeMatches && (owner == "" || owner == policy.Name): // 匹配且空闲或归我
			matched++ // 计入匹配数
			// 【②】【③】计算期望值；与节点上的实际值不同时才写回。
			done, stale, err := r.ensureOversold(ctx, &policy, node) // 确保超卖资源到位
			if err != nil {                                          // 出错
				return ctrl.Result{}, err // 重新排队
			} // if 结束
			if stale { // 缓存还没看到我上次的写
				waitingForCache = true // 记下来，稍后重查
			} // if 结束
			if done { // 这次确实写成了
				oversold++ // 计入已超卖数
			} // if 结束
		case !nodeMatches && owner == policy.Name: // 不匹配但归我
			// The node lost a label, so it no longer belongs to this policy: put it back the way it was.
			if err := r.releaseNode(ctx, node); err != nil { // 还原节点
				return ctrl.Result{}, err // 失败：重新排队
			} // if 结束
		} // switch 结束
		// A node that matches but is owned by another policy is skipped on purpose:
		// one node is oversold by at most one policy.
	} // for 结束

	if waitingForCache { // 有节点在等缓存
		// Our last write is not visible in the cache yet. Re-check shortly instead of writing again
		// from possibly outdated information.
		return ctrl.Result{RequeueAfter: cacheCatchUpDelay}, nil // 0.5 秒后重新调谐
	} // if 结束

	// 【④】把结果写进 Policy 的 status。
	if err := r.updateStatus(ctx, &policy, matched, oversold); err != nil { // 写 status
		return ctrl.Result{}, err // 失败：重新排队
	} // if 结束
	log.V(1).Info("reconciled policy", "matchedNodes", matched, "oversoldNodes", oversold) // 详细日志（V(1) 默认不打印）
	return ctrl.Result{}, nil                                                              // 本轮完成
} // Reconcile 结束

// ensureOversold advertises the oversold resources on one node.
// inSync reports that the node already shows the desired state; stale reports that the cache has not
// yet observed our latest write to the node.
func (r *OversellPolicyReconciler) ensureOversold(ctx context.Context, policy *oversellv1.OversellPolicy, node *corev1.Node) (inSync, stale bool, err error) { // 三个命名返回值
	if !r.cacheHasWrite(node) { // 缓存还没看到我上次的写
		return false, true, nil // stale=true：等缓存追上，不重复写
	} // if 结束

	// The baseline is what the kubelet reports, not what is on the node now, so the ratio is never
	// applied to an already oversold value.
	// 【②】期望值 = kubelet 上报的物理可分配量 × 比例。
	cpu := node.Status.Allocatable[corev1.ResourceCPU]                                             // 物理可分配 CPU
	memory := node.Status.Allocatable[corev1.ResourceMemory]                                       // 物理可分配内存
	baseline, err := json.Marshal(oversellv1.Baseline{CPU: cpu.String(), Memory: memory.String()}) // 存成 JSON
	if err != nil {                                                                                // 序列化失败（几乎不可能）
		return false, false, err // 返回错误
	} // if 结束
	// Extended resources are plain integer counts: a Quantity such as "500m" cannot be requested.
	// The CPU is therefore advertised in millicores (4000 means "4 cores' worth"), like Koordinator's
	// batch-cpu, and the memory in bytes.
	want := corev1.ResourceList{ // 期望写入的扩展资源
		oversellv1.CPUResourceName: *resource.NewQuantity( // CPU 扩展资源的值
			int64(math.Round(float64(cpu.MilliValue())*float64(policy.Spec.CPUOvercommit)/100)), resource.DecimalSI), // 毫核 × 百分比
		oversellv1.MemoryResourceName: *resource.NewQuantity( // 内存扩展资源的值
			int64(math.Round(float64(memory.Value())*float64(policy.Spec.MemoryOvercommit)/100)), resource.BinarySI), // 字节 × 百分比
	} // want 结束

	if node.Annotations[oversellv1.PolicyAnnotation] == policy.Name && // 注解对
		node.Annotations[oversellv1.BaselineAnnotation] == string(baseline) && // 基线对
		hasAll(node.Status.Capacity, want) && hasAll(node.Status.Allocatable, want) { // 两处资源都对
		return true, false, nil // 已经是期望状态：不用写
	} // if 结束

	// Two writes, because status and metadata belong to different endpoints:
	//
	//   - status.capacity / status.allocatable go through the "status" subresource
	//     (PATCH /api/v1/nodes/{name}/status), which is what r.Status() uses;
	//   - annotations go through the node itself.
	//
	// Both are merge patches built with MergeFrom, which only sends the fields that changed
	// between "before" and the edited node. A concurrent kubelet write to other fields therefore
	// cannot cause a conflict.
	if node.Status.Capacity == nil { // 容量 map 为空时
		node.Status.Capacity = corev1.ResourceList{} // 先初始化
	} // if 结束
	if node.Status.Allocatable == nil { // 同上
		node.Status.Allocatable = corev1.ResourceList{} // 初始化
	} // if 结束
	before := client.MergeFrom(node.DeepCopy()) // 记下"改之前"的快照
	for name, quantity := range want {          // 把两个扩展资源写进 status
		node.Status.Capacity[name] = quantity    // 写 capacity
		node.Status.Allocatable[name] = quantity // 写 allocatable
	} // for 结束
	// 【③】写回 Node 的 status（走 /status 子资源）和注解。两处都是 merge patch。
	if err := r.Status().Patch(ctx, node, before); err != nil { // PATCH /status
		return false, false, fmt.Errorf("patching status of node %s: %w", node.Name, err) // 带上下文的错误
	} // if 结束

	if node.Annotations == nil { // 注解 map 为空时
		node.Annotations = map[string]string{} // 初始化
	} // if 结束
	before = client.MergeFrom(node.DeepCopy())                         // 重新记快照
	node.Annotations[oversellv1.PolicyAnnotation] = policy.Name        // 标记归谁管
	node.Annotations[oversellv1.BaselineAnnotation] = string(baseline) // 记录物理基线
	if err := r.Patch(ctx, node, before); err != nil {                 // PATCH 节点本身（注解）
		return false, false, fmt.Errorf("annotating node %s: %w", node.Name, err) // 带上下文的错误
	} // if 结束
	// node now holds the object the API server returned, including its new resourceVersion.
	r.rememberWrite(node.Name, node.ResourceVersion) // 记下新的 resourceVersion
	return true, false, nil                          // 写成功了
} // ensureOversold 结束

// releaseNode removes the oversold resources and our annotations from one node.
func (r *OversellPolicyReconciler) releaseNode(ctx context.Context, node *corev1.Node) error { // 还原一个节点
	// Removing a key from a map makes MergeFrom emit "key": null, which deletes it on the server.
	if node.Status.Capacity == nil { // map 为空时初始化（delete 对 nil map 也安全，这里保持一致）
		node.Status.Capacity = corev1.ResourceList{} // 初始化
	} // if 结束
	if node.Status.Allocatable == nil { // 同上
		node.Status.Allocatable = corev1.ResourceList{} // 初始化
	} // if 结束
	before := client.MergeFrom(node.DeepCopy())                    // 快照
	delete(node.Status.Capacity, oversellv1.CPUResourceName)       // 从 capacity 删 CPU
	delete(node.Status.Capacity, oversellv1.MemoryResourceName)    // 从 capacity 删内存
	delete(node.Status.Allocatable, oversellv1.CPUResourceName)    // 从 allocatable 删 CPU
	delete(node.Status.Allocatable, oversellv1.MemoryResourceName) // 从 allocatable 删内存
	if err := r.Status().Patch(ctx, node, before); err != nil {    // PATCH /status
		return fmt.Errorf("restoring status of node %s: %w", node.Name, err) // 带上下文的错误
	} // if 结束

	if node.Annotations == nil { // 注解 map 为空时初始化
		node.Annotations = map[string]string{} // 初始化
	} // if 结束
	before = client.MergeFrom(node.DeepCopy())              // 重新快照
	delete(node.Annotations, oversellv1.PolicyAnnotation)   // 删"归谁管"注解
	delete(node.Annotations, oversellv1.BaselineAnnotation) // 删基线注解
	if err := r.Patch(ctx, node, before); err != nil {      // PATCH 节点本身
		return fmt.Errorf("removing annotations from node %s: %w", node.Name, err) // 带上下文的错误
	} // if 结束
	r.rememberWrite(node.Name, node.ResourceVersion) // 记下新 resourceVersion
	return nil                                       // 还原完成
} // releaseNode 结束

// releaseNodes restores every node that carries the policy's annotation.
func (r *OversellPolicyReconciler) releaseNodes(ctx context.Context, policy string) error { // 还原这个 Policy 管的所有节点
	var nodeList corev1.NodeList                   // List 全部节点
	if err := r.List(ctx, &nodeList); err != nil { // List 失败
		return err // 交给上层
	} // if 结束
	for i := range nodeList.Items { // 遍历
		if nodeList.Items[i].Annotations[oversellv1.PolicyAnnotation] == policy { // 是这个 Policy 管的
			if err := r.releaseNode(ctx, &nodeList.Items[i]); err != nil { // 逐个还原
				return err // 失败立即停止
			} // if 结束
		} // if 结束
	} // for 结束
	return nil // 全部还原完成
} // releaseNodes 结束

func (r *OversellPolicyReconciler) updateStatus(ctx context.Context, policy *oversellv1.OversellPolicy, matched, oversold int32) error { // 【④】写 status
	condition := metav1.Condition{ // 组装 Ready 条件
		Type:               "Ready",                                                                               // 条件名
		Status:             metav1.ConditionFalse,                                                                 // 默认未就绪
		Reason:             "Progressing",                                                                         // 原因
		Message:            fmt.Sprintf("%d of %d matched nodes carry the oversold resources", oversold, matched), // 进度
		ObservedGeneration: policy.Generation,                                                                     // 对应哪一版 spec
	} // condition 结束
	if matched == oversold { // 全部完成
		condition.Status = metav1.ConditionTrue // 就绪
		condition.Reason = "Ready"              // 原因改为 Ready
	} // if 结束
	changed := meta.SetStatusCondition(&policy.Status.Conditions, condition) // 写入条件；返回是否真的变了
	if !changed && policy.Status.ObservedGeneration == policy.Generation &&  // 条件没变
		policy.Status.MatchedNodes == matched && policy.Status.OversoldNodes == oversold { // 计数也没变
		return nil // 不写：避免无意义的 update
	} // if 结束
	policy.Status.ObservedGeneration = policy.Generation // 更新观测到的 generation
	policy.Status.MatchedNodes = matched                 // 匹配数
	policy.Status.OversoldNodes = oversold               // 已超卖数
	return r.Status().Update(ctx, policy)                // 写 status 子资源
} // updateStatus 结束

// rememberWrite stores the resourceVersion of our latest write to a node.
func (r *OversellPolicyReconciler) rememberWrite(node, rv string) { // 记录我写的版本号
	r.mu.Lock()             // 加锁
	defer r.mu.Unlock()     // 解锁
	if r.writtenRV == nil { // map 还没初始化
		r.writtenRV = map[string]string{} // 初始化
	} // if 结束
	r.writtenRV[node] = rv // 记下版本号
} // rememberWrite 结束

// cacheHasWrite reports whether the cached node already includes our latest write to it.
func (r *OversellPolicyReconciler) cacheHasWrite(node *corev1.Node) bool { // 缓存追上了吗
	r.mu.Lock()                                                           // 读 map 前加锁
	written := r.writtenRV[node.Name]                                     // 取出我写的版本号
	r.mu.Unlock()                                                         // 立刻解锁（后面只是比较）
	return written == "" || compareRV(node.ResourceVersion, written) >= 0 // 没写过，或缓存版本 ≥ 我写的版本
} // cacheHasWrite 结束

// compareRV orders two resourceVersions. Unparseable values fall back to string order.
func compareRV(a, b string) int { // 比较两个版本号（字符串形式的整数）
	ai, aErr := strconv.ParseUint(a, 10, 64) // 解析 a
	bi, bErr := strconv.ParseUint(b, 10, 64) // 解析 b
	if aErr != nil || bErr != nil {          // 有一个不是纯数字
		return strings.Compare(a, b) // 退回字符串比较
	} // if 结束
	switch { // 数字比较
	case ai < bi: // a 小于 b
		return -1 // a 在前
	case ai > bi: // a 大于 b
		return 1 // b 在前
	default: // 相等
		return 0 // 一样
	} // switch 结束
} // compareRV 结束

// hasAll reports whether list holds every entry of want with the same value.
func hasAll(list, want corev1.ResourceList) bool { // list 里是否包含 want 的全部条目
	for name, quantity := range want { // 逐项检查
		got, ok := list[name]              // 取出 list 里的值
		if !ok || got.Cmp(quantity) != 0 { // 缺少或值不同
			return false // 不满足
		} // if 结束
	} // for 结束
	return true // 全部一致
} // hasAll 结束

// 【事件】Node 发生变化时，决定哪些 Policy 需要重新调谐。
// nodesToPolicies enqueues every policy that either already owns the node or whose selector matches it.
func (r *OversellPolicyReconciler) nodesToPolicies(ctx context.Context, obj client.Object) []reconcile.Request { // Node 事件 → Policy 请求列表
	var policies oversellv1.OversellPolicyList     // List 全部 Policy
	if err := r.List(ctx, &policies); err != nil { // List 失败
		return nil // List 失败：本轮不触发任何调谐
	} // if 结束
	requests := make([]reconcile.Request, 0, len(policies.Items)) // 收集要入队的请求
	for i := range policies.Items {                               // 遍历每个 Policy
		policy := &policies.Items[i]                                                                                       // 取出 Policy
		owner := obj.GetAnnotations()[oversellv1.PolicyAnnotation]                                                         // 节点归谁管
		if owner == policy.Name || labels.SelectorFromSet(policy.Spec.NodeSelector).Matches(labels.Set(obj.GetLabels())) { // 归它管或标签匹配
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: policy.Name}}) // 入队这个 Policy
		} // if 结束
	} // for 结束
	return requests // 返回全部要入队的请求
} // nodesToPolicies 结束

// SetupWithManager sets up the controller with the Manager.
func (r *OversellPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error { // 注册进 Manager
	return ctrl.NewControllerManagedBy(mgr). // 建造者模式
							For(&oversellv1.OversellPolicy{}).                                              // 主资源：Policy 的增删改都触发调谐
							Named("oversellpolicy").                                                        // 控制器名
							Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.nodesToPolicies)). // 副资源：Node 变化时映射成 Policy 请求
							WithEventFilter(predicate.ResourceVersionChangedPredicate{}).                   // resourceVersion 没变的事件直接忽略
							Complete(r)                                                                     // 收尾注册
} // SetupWithManager 结束
