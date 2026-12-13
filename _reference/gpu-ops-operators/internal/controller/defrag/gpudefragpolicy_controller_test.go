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

package defrag // 与 controller 同包

import ( // 标准库
	"context" // context
	"testing" // 测试框架

	corev1 "k8s.io/api/core/v1"                         // Pod、Node
	policyv1 "k8s.io/api/policy/v1"                     // policyv1.Eviction
	apierrors "k8s.io/apimachinery/pkg/api/errors"      // apierrors.NewTooManyRequests 等
	"k8s.io/apimachinery/pkg/api/resource"              // resource.Quantity
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"       // ObjectMeta 等
	"k8s.io/apimachinery/pkg/runtime"                   // runtime.Scheme
	"k8s.io/apimachinery/pkg/types"                     // types.NamespacedName
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"  // utilruntime.Must
	clientgoscheme "k8s.io/client-go/kubernetes/scheme" // 内置类型注册
	"k8s.io/utils/ptr"                                  // ptr.To / ptr.Deref
	ctrl "sigs.k8s.io/controller-runtime"               // ctrl.Request
	"sigs.k8s.io/controller-runtime/pkg/client"         // client.ObjectKey
	"sigs.k8s.io/controller-runtime/pkg/client/fake"    // fake 客户端

	defragv1 "github.com/pro12221/gpu-ops-operators/api/defrag/v1" // 被测的 API 类型
) // import 结束

// podFinalizer keeps pods in the "Terminating" state in the fake client, which has no kubelet
// to finish the deletion. Removing it is what makes the pod disappear.
const podFinalizer = "example.com/hold" // finalizer 的值（假 kubelet）

// fakeEvicter stands in for the Eviction API. It records every request and, unless blocked,
// deletes the pod the way a successful eviction does. Because of podFinalizer the pod stays
// in the store with a deletionTimestamp, exactly like a real pod that is terminating.
type fakeEvicter struct { // fake 驱逐器结构体开始
	client   client.Client // 要操作的客户端
	blocked  bool          // 是否模拟被 PDB 拦截
	requests []string      // 收到的请求列表
} // 结构体结束

func (f *fakeEvicter) Evict(ctx context.Context, eviction *policyv1.Eviction) error { // 实现 Evicter 接口
	f.requests = append(f.requests, eviction.Namespace+"/"+eviction.Name) // 记录请求
	if f.blocked {                                                        // 需要模拟拦截吗
		return apierrors.NewTooManyRequests("cannot evict pod as it would violate the pod's disruption budget", 0) // 返回 429：PDB 拦截
	} // if 结束
	var pod corev1.Pod                                                          // 空 Pod
	key := client.ObjectKey{Namespace: eviction.Namespace, Name: eviction.Name} // 组合 key
	if err := f.client.Get(ctx, key, &pod); err != nil {                        // 从 fake 客户端读 Pod
		return err // 失败原样返回
	} // if 结束
	return f.client.Delete(ctx, &pod) // 删除 Pod（模拟驱逐成功）
} // 函数结束

func testPolicy(dryRun, enabled bool) *defragv1.GPUDefragPolicy { // 构造测试 Policy 的辅助函数
	return &defragv1.GPUDefragPolicy{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rules"}, // 名字 gpu-rules
		Spec: defragv1.GPUDefragPolicySpec{ // 期望状态
			NodeSelector:                  map[string]string{"gpu": "true"},                                         // 选 gpu=true 的节点
			GPUResourceName:               "nvidia.com/gpu",                                                         // GPU 资源名
			FragmentationThresholdPercent: 50,                                                                       // 阈值 50%
			DryRun:                        &dryRun,                                                                  // 演练开关
			Eviction:                      defragv1.EvictionConfig{Enabled: &enabled, MaxPerNode: ptr.To(int32(1))}, // 驱逐配置：开关 + 单节点上限 1
		}, // Spec 结束
	} // 字面量结束
} // 函数结束

func testNode(name string, gpus int64) *corev1.Node { // 构造测试 Node 的辅助函数
	return &corev1.Node{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"gpu": "true"}}, // 名字 + gpu=true 标签
		Status: corev1.NodeStatus{ // 状态部分
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)}, // allocatable 里有 GPU 数量
		}, // Status 结束
	} // 字面量结束
} // 函数结束

// testPod creates a running GPU pod on a node. With owner set to false the pod is a bare pod.
func testPod(name, node string, gpus int64, owner bool) *corev1.Pod { // 构造运行中 GPU Pod 的辅助函数
	pod := &corev1.Pod{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Finalizers: []string{podFinalizer}}, // 元数据：带 podFinalizer
		Spec: corev1.PodSpec{ // 规格部分
			NodeName: node, // 所在节点
			Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{ // 一个普通容器
				Requests: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)}, // 申请 gpus 块 GPU
			}}}, // 容器列表结束
		}, // Spec 结束
		Status: corev1.PodStatus{Phase: corev1.PodRunning}, // 状态：Running
	} // Pod 字面量结束
	if owner { // 要属主吗
		pod.OwnerReferences = []metav1.OwnerReference{{ // 加 OwnerReference
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs-uid", Controller: ptr.To(true), // 属主是 ReplicaSet
		}} // OwnerReference 结束
	} // if 结束
	return pod // 返回 Pod
} // 函数结束

// fragmentedCluster is the recurring scenario: node "a" uses 1 of 4 GPUs, node "b" uses 3 of 4.
func fragmentedCluster() []client.Object { // 构造复现场景：a 用 1/4，b 用 3/4
	return []client.Object{ // 对象列表开始
		testNode("a", 4), testNode("b", 4), // 两个节点
		testPod("a-1", "a", 1, true),                                                             // a 上的 Pod
		testPod("b-1", "b", 1, true), testPod("b-2", "b", 1, true), testPod("b-3", "b", 1, true), // b 上的三个 Pod
	} // 列表结束
} // 函数结束

func setup(t *testing.T, evicter *fakeEvicter, objs ...client.Object) (context.Context, client.Client, ctrl.Request) { // 测试环境装配
	t.Helper()                                           // 标记辅助函数
	scheme := runtime.NewScheme()                        // 新建 scheme
	utilruntime.Must(clientgoscheme.AddToScheme(scheme)) // 登记内置类型
	utilruntime.Must(defragv1.AddToScheme(scheme))       // 登记 GPUDefragPolicy
	c := fake.NewClientBuilder().                        // 构造 fake 客户端
								WithScheme(scheme).                                                             // 用我们的 scheme
								WithStatusSubresource(&defragv1.GPUDefragPolicy{}).                             // status 独立子资源
								WithIndex(&corev1.Pod{}, fieldIndexNodeName, func(obj client.Object) []string { // 注册 nodeName 索引
			return []string{obj.(*corev1.Pod).Spec.NodeName} // 索引函数：返回 nodeName
		}).                   // 链式调用继续
		WithObjects(objs...). // 预置对象
		Build()               // 生成客户端
	evicter.client = c                                                                                    // 告诉 fake 驱逐器用这个客户端
	return context.Background(), c, ctrl.Request{NamespacedName: types.NamespacedName{Name: "gpu-rules"}} // 返回 ctx、客户端、请求
} // 函数结束

// reconcileTwice runs the reconciler twice: the first pass adds the finalizer, the second does the work.
func reconcileTwice(t *testing.T, r *GPUDefragPolicyReconciler, ctx context.Context, req ctrl.Request) ctrl.Result { // 跑两遍调谐：第一遍加 finalizer
	t.Helper()          // 标记辅助函数
	var res ctrl.Result // 存放结果
	var err error       // 存放错误
	for range 2 {       // 循环两遍
		res, err = r.Reconcile(ctx, req) // 调谐
		if err != nil {                  // 出错
			t.Fatalf("Reconcile: %v", err) // 立即终止
		} // if 结束
	} // 循环结束
	return res // 返回最后一遍的结果
} // 函数结束

func getNode(t *testing.T, ctx context.Context, c client.Client, name string) corev1.Node { // 读节点的辅助函数
	t.Helper()                                                              // 标记辅助函数
	var node corev1.Node                                                    // 空 Node
	if err := c.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil { // 读客户端
		t.Fatalf("getting node %s: %v", name, err) // 失败立即终止
	} // if 结束
	return node // 返回节点
} // 函数结束

func getPolicy(t *testing.T, ctx context.Context, c client.Client) defragv1.GPUDefragPolicy { // 读 Policy 的辅助函数
	t.Helper()                                                                       // 标记辅助函数
	var policy defragv1.GPUDefragPolicy                                              // 空 Policy
	if err := c.Get(ctx, client.ObjectKey{Name: "gpu-rules"}, &policy); err != nil { // 读客户端
		t.Fatalf("getting policy: %v", err) // 失败立即终止
	} // if 结束
	return policy // 返回 Policy
} // 函数结束

func TestDryRunOnlyReportsThePlan(t *testing.T) { // 测试 1：演练模式只报告计划
	evicter := &fakeEvicter{}                                                                // 正常的 fake 驱逐器
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(true, true))...) // 装配环境
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}         // 构造 Reconciler
	reconcileTwice(t, r, ctx, req)                                                           // 跑两遍

	if len(evicter.requests) != 0 { // 演练不能真驱逐
		t.Errorf("dryRun must not evict, got requests %v", evicter.requests) // 有请求就报错
	} // if 结束
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable { // 演练不能 cordon
		t.Error("dryRun must not cordon a node") // cordon 了就报错
	} // if 结束
	policy := getPolicy(t, ctx, c)                                                  // 读 Policy
	if policy.Status.FragmentPercent != 38 || policy.Status.ProjectedPercent != 0 { // 断言 38 -> 0
		t.Errorf("fragment percent = %d -> %d, want 38 -> 0", policy.Status.FragmentPercent, policy.Status.ProjectedPercent) // 不对就报错
	} // if 结束
	if len(policy.Status.Evictions) != 1 || policy.Status.Evictions[0].Pod != "ns/a-1" || policy.Status.Evictions[0].Phase != phasePlanned { // 只有一条 Planned 记录
		t.Errorf("eviction records = %+v, want one Planned record for ns/a-1", policy.Status.Evictions) // 不对就报错
	} // if 结束
} // 测试结束

func TestEvictionCordonsThenUncordons(t *testing.T) { // 测试 2：真驱逐的 cordon 到 uncordon 全流程
	evicter := &fakeEvicter{}                                                                 // 正常的 fake 驱逐器
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(false, true))...) // 装配（dryRun=false）
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}          // 构造 Reconciler
	if res := reconcileTwice(t, r, ctx, req); res.RequeueAfter != drainRetryDelay {           // 断言要求 15 秒后重试
		t.Errorf("a drain in progress must be retried, got %+v", res) // 不对就报错
	} // if 结束

	if len(evicter.requests) != 1 || evicter.requests[0] != "ns/a-1" { // 只驱逐了 a-1
		t.Fatalf("evictions = %v, want [ns/a-1]", evicter.requests) // 不对就立即终止
	} // if 结束
	node := getNode(t, ctx, c, "a")                                                            // 读节点 a
	if !node.Spec.Unschedulable || node.Annotations[defragv1.DrainAnnotation] != "gpu-rules" { // 断言被 cordon
		t.Errorf("node a must be cordoned by the policy, got unschedulable=%v annotations=%v", node.Spec.Unschedulable, node.Annotations) // 不对就报错
	} // if 结束

	// The evicted pod is terminating. It still holds its GPU, so nothing new is evicted and
	// the node stays cordoned.
	if _, err := r.Reconcile(ctx, req); err != nil { // 再调谐一遍
		t.Fatalf("Reconcile: %v", err) // 失败立即终止
	} // if 结束
	if len(evicter.requests) != 1 || !getNode(t, ctx, c, "a").Spec.Unschedulable { // a 仍保持 cordon
		t.Errorf("node a must stay cordoned while its pod terminates, evictions=%v", evicter.requests) // 不对就报错
	} // if 结束

	// The pod finishes terminating: node a has no GPU pods left and is released for scheduling again.
	var pod corev1.Pod                                                                       // 让 Pod 完成删除
	if err := c.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "a-1"}, &pod); err != nil { // 读 Pod
		t.Fatalf("getting pod: %v", err) // 失败立即终止
	} // if 结束
	pod.Finalizers = nil                        // 摘掉 finalizer
	if err := c.Update(ctx, &pod); err != nil { // 保存修改
		t.Fatalf("removing the pod finalizer: %v", err) // 失败立即终止
	} // if 结束
	if _, err := r.Reconcile(ctx, req); err != nil { // 再调谐一遍
		t.Fatalf("Reconcile: %v", err) // 失败立即终止
	} // if 结束
	node = getNode(t, ctx, c, "a")                                                   // 重新读节点
	if node.Spec.Unschedulable || node.Annotations[defragv1.DrainAnnotation] != "" { // 断言已 uncordon
		t.Errorf("node a must be uncordoned, got unschedulable=%v annotations=%v", node.Spec.Unschedulable, node.Annotations) // 不对就报错
	} // if 结束
} // 测试结束

func TestBlockedEvictionIsReportedAndRetried(t *testing.T) { // 测试 3：被 PDB 拦截时报 Blocked 并重试
	evicter := &fakeEvicter{blocked: true}                                                    // 拦截模式的 fake 驱逐器
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), testPolicy(false, true))...) // 装配（dryRun=false）
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter}          // 构造 Reconciler
	if res := reconcileTwice(t, r, ctx, req); res.RequeueAfter != drainRetryDelay {           // 断言要求重试
		t.Errorf("a blocked drain must be retried, got %+v", res) // 不对就报错
	} // if 结束
	if policy := getPolicy(t, ctx, c); len(policy.Status.Evictions) != 1 || policy.Status.Evictions[0].Phase != phaseBlocked { // 断言一条 Blocked 记录
		t.Errorf("eviction records = %+v, want one Blocked record", policy.Status.Evictions) // 不对就报错
	} // if 结束
} // 测试结束

func TestBarePodsAreNeverEvicted(t *testing.T) { // 测试 4：裸 Pod 永远不被驱逐
	evicter := &fakeEvicter{}                                                   // 正常的 fake 驱逐器
	ctx, c, req := setup(t, evicter, testPolicy(false, true), testNode("a", 4), // 装配：一个裸 Pod
		testPod("lonely", "a", 1, false), testNode("b", 4)) // 参数跨行
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter} // 构造 Reconciler
	res := reconcileTwice(t, r, ctx, req)                                            // 跑两遍

	if len(evicter.requests) != 0 { // 裸 Pod 不能被驱逐
		t.Errorf("a pod without an owner must not be evicted, got %v", evicter.requests) // 有请求就报错
	} // if 结束
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable { // 空不出来的节点不能 cordon
		t.Error("a node that cannot be emptied must not be cordoned") // cordon 了就报错
	} // if 结束
	if res.RequeueAfter != 0 { // 没有要重试的事
		t.Errorf("nothing to retry, got %+v", res) // 有就报错
	} // if 结束
	if policy := getPolicy(t, ctx, c); policy.Status.FragmentPercent != policy.Status.ProjectedPercent { // 碎片率不会改善
		t.Errorf("a node with a bare pod cannot be defragmented: %d -> %d", policy.Status.FragmentPercent, policy.Status.ProjectedPercent) // 不对就报错
	} // if 结束
} // 测试结束

func TestDeletingThePolicyUncordonsItsNodes(t *testing.T) { // 测试 5：删除 Policy 解除 cordon
	evicter := &fakeEvicter{}                                                        // 正常的 fake 驱逐器
	policy := testPolicy(false, true)                                                // 构造 Policy
	ctx, c, req := setup(t, evicter, append(fragmentedCluster(), policy)...)         // 装配
	r := &GPUDefragPolicyReconciler{Client: c, Scheme: c.Scheme(), Evicter: evicter} // 构造 Reconciler
	reconcileTwice(t, r, ctx, req)                                                   // 跑两遍
	if !getNode(t, ctx, c, "a").Spec.Unschedulable {                                 // 前置条件：a 已被 cordon
		t.Fatal("precondition: node a should be cordoned") // 没有就终止
	} // if 结束

	if err := c.Delete(ctx, policy); err != nil { // 删除 Policy
		t.Fatalf("deleting policy: %v", err) // 失败立即终止
	} // if 结束
	if _, err := r.Reconcile(ctx, req); err != nil { // 再调谐一遍
		t.Fatalf("Reconcile: %v", err) // 失败立即终止
	} // if 结束
	err := c.Get(ctx, client.ObjectKey{Name: "gpu-rules"}, &defragv1.GPUDefragPolicy{}) // 确认 Policy 已消失
	if !apierrors.IsNotFound(err) {                                                     // 必须是 NotFound
		t.Errorf("the policy should be gone once its finalizer is removed, got %v", err) // 不是就报错
	} // if 结束
	if node := getNode(t, ctx, c, "a"); node.Spec.Unschedulable { // 断言 a 已 uncordon
		t.Error("deleting the policy must uncordon the nodes it cordoned") // 还 cordon 着就报错
	} // if 结束
} // 测试结束
