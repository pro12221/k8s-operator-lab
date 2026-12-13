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

package defrag // 碎片整理控制器

import ( // 第一组：标准库
	"context" // ctx
	"fmt"     // fmt.Sprintf / fmt.Errorf
	"math"    // math.Round
	"reflect" // reflect.DeepEqual：比较 status
	"sort"    // 排序
	"time"    // 重试间隔
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                                    // Node、Pod
	policyv1 "k8s.io/api/policy/v1"                                // Eviction 请求对象
	apierrors "k8s.io/apimachinery/pkg/api/errors"                 // IsNotFound / IsTooManyRequests
	"k8s.io/apimachinery/pkg/api/meta"                             // SetStatusCondition
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"                  // ObjectMeta、Condition
	"k8s.io/apimachinery/pkg/labels"                               // 标签选择器
	"k8s.io/apimachinery/pkg/runtime"                              // runtime.Scheme
	"k8s.io/apimachinery/pkg/types"                                // NamespacedName
	"k8s.io/utils/ptr"                                             // ptr.Deref：给指针字段取默认值
	ctrl "sigs.k8s.io/controller-runtime"                          // controller-runtime 主包
	"sigs.k8s.io/controller-runtime/pkg/client"                    // client.Client、MatchingFields
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil" // finalizer 工具
	"sigs.k8s.io/controller-runtime/pkg/handler"                   // EnqueueRequestsFromMapFunc
	logf "sigs.k8s.io/controller-runtime/pkg/log"                  // 日志
	"sigs.k8s.io/controller-runtime/pkg/predicate"                 // 事件过滤器
	"sigs.k8s.io/controller-runtime/pkg/reconcile"                 // reconcile.Request
	// 第三组：本项目的 API 类型
	defragv1 "github.com/pro12221/gpu-ops-operators/api/defrag/v1" // GPUDefragPolicy 的类型
) // import 结束

const ( // 常量块
	// fieldIndexNodeName is the Indexer key that answers "which pods run on node X?" without a scan.
	fieldIndexNodeName = "spec.nodeName" // 索引名：按 Pod 的 nodeName 建索引

	// drainRetryDelay is how long to wait before retrying a drain that is blocked or still in progress.
	drainRetryDelay = 15 * time.Second // 被拦截或进行中的抽空 15 秒后重试

	// The three eviction phases written to status.
	phasePlanned = "Planned" // 只计划，未执行
	phaseEvicted = "Evicted" // 已驱逐（含"本来就没了"）
	phaseBlocked = "Blocked" // 被 PDB 拦截
) // 常量块结束

// GPUDefragPolicyReconciler reconciles a GPUDefragPolicy object.
type GPUDefragPolicyReconciler struct { // 碎片整理控制器
	client.Client                 // 缓存客户端
	Scheme        *runtime.Scheme // scheme
	Evicter       Evicter         // 驱逐接口：真实实现或测试 fake
} // 结构体结束

// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies,verbs=get;list;watch;create;update;patch;delete // Policy 全部权限
// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies/status,verbs=get;update;patch // 写 status
// +kubebuilder:rbac:groups=defrag.example.com,resources=gpudefragpolicies/finalizers,verbs=update // 改 finalizer
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch // 读 + cordon Node
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch // 读 Pod
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create // 调 Eviction API

// Reconcile is part of the main Kubernetes reconciliation loop. It builds a view of the GPU nodes
// from the informer cache, plans which fragmented nodes to empty, then cordons and evicts.
func (r *GPUDefragPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) { // req 只有 Policy 名
	log := logf.FromContext(ctx) // 从 ctx 取日志

	var policy defragv1.GPUDefragPolicy                             // 空 Policy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil { // 读缓存
		return ctrl.Result{}, client.IgnoreNotFound(err) // 已删除：正常返回
	} // if 结束

	// The policy is being deleted: uncordon every node we cordoned, then let the deletion proceed.
	if !policy.DeletionTimestamp.IsZero() { // 正在删除
		if !controllerutil.ContainsFinalizer(&policy, defragv1.Finalizer) { // 没有我们的 finalizer
			return ctrl.Result{}, nil // 没动过节点：放行
		} // if 结束
		if err := r.uncordonNodes(ctx, policy.Name); err != nil { // 解除所有 cordon
			return ctrl.Result{}, err // 失败：稍后重试
		} // if 结束
		controllerutil.RemoveFinalizer(&policy, defragv1.Finalizer) // 摘 finalizer
		return ctrl.Result{}, r.Update(ctx, &policy)                // 删除随之继续
	} // if 结束

	if !controllerutil.ContainsFinalizer(&policy, defragv1.Finalizer) { // 还没加 finalizer
		controllerutil.AddFinalizer(&policy, defragv1.Finalizer) // 加上
		return ctrl.Result{}, r.Update(ctx, &policy)             // 保存后下一轮继续
	} // if 结束

	// Step 2 on the architecture diagram: read nodes and pods from the cache.
	nodes, views, err := r.collect(ctx, &policy) // 从缓存收集节点和 Pod 视图
	if err != nil {                              // 失败
		return ctrl.Result{}, err // 重新排队
	} // if 结束

	// Step 3: pure planning, no API calls.
	maxPerNode := ptr.Deref(policy.Spec.Eviction.MaxPerNode, 1)                                   // 未设置时默认 1
	plan := planDefrag(views, float64(policy.Spec.FragmentationThresholdPercent)/100, maxPerNode) // 纯计算规划
	dryRun := ptr.Deref(policy.Spec.DryRun, true)                                                 // 默认演练
	realEvict := !dryRun && ptr.Deref(policy.Spec.Eviction.Enabled, false)                        // 两个开关都开才真驱逐

	// Step 4: carry out the plan, node by node, in a fixed order so the logs are readable.
	records := make([]defragv1.EvictionRecord, 0)  // 驱逐记录
	blocked := 0                                   // 被 PDB 拦截的次数
	for _, name := range sortedKeys(plan.Drains) { // 按节点名固定顺序
		pods := plan.Drains[name] // 这个节点要赶走的 Pod
		node := nodes[name]       // 节点对象
		if !realEvict {           // 不真驱逐：只写"计划"
			why := "eviction is disabled" // 默认原因
			if dryRun {                   // 演练模式
				why = "dryRun" // 原因是演练
			} // if 结束
			for _, p := range pods { // 每个 Pod 一条记录
				records = append(records, defragv1.EvictionRecord{ // 组装记录
					Pod:     p.key(),                                                                      // "namespace/name"
					Node:    name,                                                                         // 节点
					Phase:   phasePlanned,                                                                 // Planned
					Message: fmt.Sprintf("%s: would cordon %s and evict %d pod(s)", why, name, len(pods)), // 说明
				}) // 记录结束
			} // for 结束
			continue // 下一个节点
		} // if 结束

		// Cordon first. Otherwise the scheduler puts the recreated pods back on the node we are
		// emptying, because it still has free GPUs.
		if err := r.cordon(ctx, &policy, node); err != nil { // 先 cordon
			return ctrl.Result{}, err // 失败：重新排队
		} // if 结束

		for _, p := range pods { // 逐个驱逐
			eviction := &policyv1.Eviction{ // 组装驱逐请求
				ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace}, // 只需要名字
			} // Eviction 字面量结束
			switch err := r.Evicter.Evict(ctx, eviction); { // switch + 初始化语句：按错误类型分支
			case err == nil: // 成功
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseEvicted}) // Evicted
			case apierrors.IsNotFound(err): // Pod 本来就没了
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseEvicted, Message: "pod was already gone"}) // 也算完成
			case apierrors.IsTooManyRequests(err): // 429：被 PDB 拦截
				blocked++                                                                                                                                               // 计数
				records = append(records, defragv1.EvictionRecord{Pod: p.key(), Node: name, Phase: phaseBlocked, Message: "a PodDisruptionBudget blocks the eviction"}) // Blocked
			default: // 其他错误
				return ctrl.Result{}, fmt.Errorf("evicting pod %s: %w", p.key(), err) // 直接失败
			} // switch 结束
		} // for 结束
	} // for 结束

	// Step 5: a node we cordoned that has no pods left to move gets released for scheduling again.
	for name, node := range nodes { // 遍历收集到的节点
		if _, stillDraining := plan.Drains[name]; stillDraining || node.Annotations[defragv1.DrainAnnotation] != policy.Name { // 还在计划里，或不归我
			continue // 跳过
		} // if 结束
		if err := r.uncordon(ctx, node); err != nil { // 解除 cordon，恢复调度
			return ctrl.Result{}, err // 失败：重新排队
		} // if 结束
	} // for 结束

	if err := r.updateStatus(ctx, &policy, nodes, views, plan, records); err != nil { // 写 status
		return ctrl.Result{}, err // 失败：重新排队
	} // if 结束

	log.V(1).Info("defrag reconcile done", "fragmentPercent", percentOf(plan.Stranded, plan.Total), // 详细日志
		"projectedPercent", percentOf(plan.StrandedAfter, plan.Total), "nodesToDrain", len(plan.Drains), "blocked", blocked) // 参数在下一行

	// A drain in progress, or one blocked by a PodDisruptionBudget, needs a retry even if no event arrives.
	if blocked > 0 || (realEvict && len(plan.Drains) > 0) { // 有拦截或还有节点要抽空
		return ctrl.Result{RequeueAfter: drainRetryDelay}, nil // 15 秒后自动重试
	} // if 结束
	return ctrl.Result{}, nil // 本轮完成
} // Reconcile 结束

// collect builds the node views from the informer cache. It returns the node objects as well,
// because they are needed later for patching.
func (r *GPUDefragPolicyReconciler) collect(ctx context.Context, policy *defragv1.GPUDefragPolicy) (map[string]*corev1.Node, []nodeView, error) { // 返回节点 map + 视图列表
	var nodeList corev1.NodeList                                                                    // List 的结果
	if err := r.List(ctx, &nodeList, client.MatchingLabels(policy.Spec.NodeSelector)); err != nil { // 按标签过滤的 List（走缓存）
		return nil, nil, err // 失败
	} // if 结束
	gpuName := corev1.ResourceName(policy.Spec.GPUResourceName) // 哪个资源算一块 GPU
	nodes := make(map[string]*corev1.Node, len(nodeList.Items)) // 节点名 → 节点对象
	views := make([]nodeView, 0, len(nodeList.Items))           // 节点视图列表
	for i := range nodeList.Items {                             // 遍历节点
		node := &nodeList.Items[i]                    // 取节点指针
		total, ok := node.Status.Allocatable[gpuName] // 这台机器的 GPU 总数
		if !ok || total.Value() <= 0 {                // 没有 GPU
			continue // not a GPU node
		} // if 结束
		// An indexed list: only the pods with spec.nodeName == node.Name are visited.
		var podList corev1.PodList                                                                          // List 的结果
		if err := r.List(ctx, &podList, client.MatchingFields{fieldIndexNodeName: node.Name}); err != nil { // 按索引查：只取这个节点上的 Pod
			return nil, nil, err // 失败
		} // if 结束
		view := nodeView{Name: node.Name, Total: total.Value()} // 建视图
		for j := range podList.Items {                          // 遍历 Pod
			pod := &podList.Items[j]                                                                 // 取 Pod 指针
			if gpus := gpuRequest(pod, gpuName); gpus > 0 && pod.Status.Phase == corev1.PodRunning { // 申请了 GPU 且在运行
				view.Pods = append(view.Pods, podView{ // 记入视图
					Namespace:   pod.Namespace,                                   // namespace
					Name:        pod.Name,                                        // 名字
					GPUs:        gpus,                                            // 占几块
					Terminating: pod.DeletionTimestamp != nil,                    // 是否正在删
					Permanent:   pod.DeletionTimestamp == nil && !evictable(pod), // 不在删且不可驱逐 = 永久
				}) // podView 结束
			} // if 结束
		} // for 结束
		nodes[node.Name] = node     // 记下节点对象（后面 patch 要用）
		views = append(views, view) // 视图加入列表
	} // for 结束
	return nodes, views, nil // 返回两个集合
} // collect 结束

// cordon marks the node unschedulable and records that this policy did it.
func (r *GPUDefragPolicyReconciler) cordon(ctx context.Context, policy *defragv1.GPUDefragPolicy, node *corev1.Node) error { // 标记节点不可调度
	if node.Spec.Unschedulable && node.Annotations[defragv1.DrainAnnotation] == policy.Name { // 已经被我自己 cordon 过
		return nil // 不重复写
	} // if 结束
	before := client.MergeFrom(node.DeepCopy()) // 快照
	node.Spec.Unschedulable = true              // 打上不可调度标记
	if node.Annotations == nil {                // 注解 map 为空时
		node.Annotations = map[string]string{} // 初始化
	} // if 结束
	node.Annotations[defragv1.DrainAnnotation] = policy.Name // 记下是谁 cordon 的
	return r.Patch(ctx, node, before)                        // merge patch 写回
} // cordon 结束

// uncordon removes a cordon that this policy put in place. Nodes cordoned by someone else are never touched.
func (r *GPUDefragPolicyReconciler) uncordon(ctx context.Context, node *corev1.Node) error { // 解除自己加的 cordon
	before := client.MergeFrom(node.DeepCopy())        // 快照
	node.Spec.Unschedulable = false                    // 恢复可调度
	delete(node.Annotations, defragv1.DrainAnnotation) // 删掉 drain 注解
	return r.Patch(ctx, node, before)                  // 写回
} // uncordon 结束

// uncordonNodes releases every node that carries the policy's drain annotation.
func (r *GPUDefragPolicyReconciler) uncordonNodes(ctx context.Context, policy string) error { // 删除时还原所有节点
	var nodeList corev1.NodeList                   // List 的结果
	if err := r.List(ctx, &nodeList); err != nil { // List 全部节点
		return err // 失败
	} // if 结束
	for i := range nodeList.Items { // 遍历
		if nodeList.Items[i].Annotations[defragv1.DrainAnnotation] == policy { // 是这个 Policy cordon 的
			if err := r.uncordon(ctx, &nodeList.Items[i]); err != nil { // 解除
				return err // 失败立即停止
			} // if 结束
		} // if 结束
	} // for 结束
	return nil // 全部解除完成
} // uncordonNodes 结束

func (r *GPUDefragPolicyReconciler) updateStatus(ctx context.Context, policy *defragv1.GPUDefragPolicy, // 【status】写观测结果
	nodes map[string]*corev1.Node, views []nodeView, plan gpuPlan, records []defragv1.EvictionRecord) error { // 参数：全部本轮产物
	sort.Slice(views, func(i, j int) bool { return views[i].Name < views[j].Name }) // 按节点名排序，status 稳定
	nodeStatuses := make([]defragv1.NodeFragmentStatus, 0, len(views))              // 每节点状态列表
	for _, v := range views {                                                       // 逐节点组装
		used := v.used()                                                 // 已用 GPU
		nodeStatuses = append(nodeStatuses, defragv1.NodeFragmentStatus{ // 组装这一节点的状态
			Name:         v.Name,                                                                              // 节点名
			GPUTotal:     v.Total,                                                                             // 总数
			GPUUsed:      used,                                                                                // 已用
			GPUFree:      v.Total - used,                                                                      // 空闲
			UsagePercent: percentOf(v.used(), v.Total),                                                        // 使用率
			Fragmented:   v.usage() > 0 && v.usage() < float64(policy.Spec.FragmentationThresholdPercent)/100, // 碎片判定（与规划一致）
			Draining:     nodes[v.Name].Annotations[defragv1.DrainAnnotation] == policy.Name,                  // 是否被本 Policy cordon
		}) // 状态结束
	} // for 结束

	reason := "Packed"        // 默认：已经排满
	if len(plan.Drains) > 0 { // 有节点要抽空
		reason = "Planned"                                                                                  // 只计划
		if ptr.Deref(policy.Spec.DryRun, true) == false && ptr.Deref(policy.Spec.Eviction.Enabled, false) { // 真驱逐模式
			reason = "Draining" // 正在抽空
		} // if 结束
	} // if 结束
	condition := metav1.Condition{ // 组装 Ready 条件
		Type:               "Ready",                                                                                                                                                                                               // 条件名
		Status:             metav1.ConditionTrue,                                                                                                                                                                                  // 总是 True（Ready 表示"算完了"）
		Reason:             reason,                                                                                                                                                                                                // 原因
		Message:            fmt.Sprintf("%d%% of GPUs stranded on fragmented nodes, %d%% after the plan, %d node(s) to drain", percentOf(plan.Stranded, plan.Total), percentOf(plan.StrandedAfter, plan.Total), len(plan.Drains)), // 一句话摘要
		ObservedGeneration: policy.Generation,                                                                                                                                                                                     // 对应哪一版 spec
	} // condition 结束
	conditionsChanged := meta.SetStatusCondition(&policy.Status.Conditions, condition) // 写入条件
	status := defragv1.GPUDefragPolicyStatus{                                          // 组装完整 status
		ObservedGeneration: policy.Generation,                         // 观测到的 generation
		FragmentPercent:    percentOf(plan.Stranded, plan.Total),      // 当前碎片率
		ProjectedPercent:   percentOf(plan.StrandedAfter, plan.Total), // 预计碎片率
		Nodes:              nodeStatuses,                              // 每节点视图
		Evictions:          records,                                   // 驱逐记录
		Conditions:         policy.Status.Conditions,                  // 更新后的条件
	} // status 结束
	if !conditionsChanged && reflect.DeepEqual(policy.Status, status) { // 全都没变
		return nil // 不写
	} // if 结束
	policy.Status = status                // 替换 status
	return r.Status().Update(ctx, policy) // 写 status 子资源
} // updateStatus 结束

// objectsToPolicies enqueues every policy whose selector matches the node the object belongs to.
func (r *GPUDefragPolicyReconciler) objectsToPolicies(ctx context.Context, obj client.Object) []reconcile.Request { // Node/Pod 事件 → Policy 请求
	nodeName := obj.GetName()             // 默认：对象本身就是节点名
	if pod, ok := obj.(*corev1.Pod); ok { // 是 Pod
		nodeName = pod.Spec.NodeName // 用它所在的节点
		if nodeName == "" {          // 还没调度到节点
			return nil // 无法定位：忽略
		} // if 结束
	} // if 结束
	var node corev1.Node                                                            // 存放节点
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil { // 读节点（缓存）
		return nil // 读不到：忽略
	} // if 结束
	var policies defragv1.GPUDefragPolicyList      // List 的结果
	if err := r.List(ctx, &policies); err != nil { // List 全部 Policy
		return nil // 失败：忽略
	} // if 结束
	requests := make([]reconcile.Request, 0, len(policies.Items)) // 收集请求
	for i := range policies.Items {                               // 遍历
		if labels.SelectorFromSet(policies.Items[i].Spec.NodeSelector).Matches(labels.Set(node.Labels)) { // 标签匹配
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: policies.Items[i].Name}}) // 入队
		} // if 结束
	} // for 结束
	return requests // 返回全部请求
} // objectsToPolicies 结束

// sortedKeys returns the names of the nodes to drain in a fixed order, so that the order of
// evictions does not depend on Go's randomised map iteration.
func sortedKeys(drains map[string][]podView) []string { // map 遍历顺序随机，先取出 key 再排序
	keys := make([]string, 0, len(drains)) // 收集 key
	for name := range drains {             // 遍历 map 的 key
		keys = append(keys, name) // 加入
	} // for 结束
	sort.Strings(keys) // 排序
	return keys        // 返回排好的 key
} // sortedKeys 结束

// percentOf returns part as a percentage of whole, rounded to an integer.
func percentOf(part, whole int64) int32 { // part/whole 的百分比（四舍五入）
	if whole == 0 { // 分母为 0
		return 0 // 按 0 算
	} // if 结束
	return int32(math.Round(float64(part) / float64(whole) * 100)) // 换算
} // percentOf 结束

// SetupWithManager sets up the controller with the Manager.
func (r *GPUDefragPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error { // 注册进 Manager
	// Index the manager's pod cache by spec.nodeName. Afterwards "pods on node X" is a lookup in a
	// map instead of a walk over every pod in the cluster.
	err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, fieldIndexNodeName, // 给 Pod 缓存建索引
		func(obj client.Object) []string { // 索引函数：输出 Pod 的 nodeName
			return []string{obj.(*corev1.Pod).Spec.NodeName} // 断言后取 nodeName
		}) // 索引注册结束
	if err != nil { // 建索引失败
		return err // 直接失败
	} // if 结束

	return ctrl.NewControllerManagedBy(mgr). // 建造者模式
							For(&defragv1.GPUDefragPolicy{}).                                                 // 主资源：Policy
							Named("gpudefragpolicy").                                                         // 控制器名
							Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.objectsToPolicies)). // Node 变化 → 映射成 Policy 请求
							Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.objectsToPolicies)).  // Pod 变化 → 同上
							WithEventFilter(predicate.NewPredicateFuncs(interesting)).                        // 过滤：普通 Pod 事件不入队
							Complete(r)                                                                       // 收尾注册
} // SetupWithManager 结束
