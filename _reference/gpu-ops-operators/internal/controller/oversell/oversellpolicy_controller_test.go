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

package oversell // 与 controller 同包：直接测内部逻辑

import ( // 标准库
	"context" // context.Background
	"testing" // 测试框架

	corev1 "k8s.io/api/core/v1"                         // Node、ResourceList
	apierrors "k8s.io/apimachinery/pkg/api/errors"      // apierrors.IsNotFound
	"k8s.io/apimachinery/pkg/api/resource"              // resource.Quantity
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"       // ObjectMeta 等
	"k8s.io/apimachinery/pkg/runtime"                   // runtime.Scheme
	"k8s.io/apimachinery/pkg/types"                     // types.NamespacedName
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"  // utilruntime.Must
	clientgoscheme "k8s.io/client-go/kubernetes/scheme" // 内置类型注册
	ctrl "sigs.k8s.io/controller-runtime"               // ctrl.Request
	"sigs.k8s.io/controller-runtime/pkg/client"         // client.ObjectKey
	"sigs.k8s.io/controller-runtime/pkg/client/fake"    // fake 客户端

	oversellv1 "github.com/pro12221/gpu-ops-operators/api/oversell/v1" // 被测的 API 类型
) // import 结束

func testOversellPolicy() *oversellv1.OversellPolicy { // 构造测试用的 Policy
	return &oversellv1.OversellPolicy{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: "batch"}, // 名字是 batch
		Spec: oversellv1.OversellPolicySpec{ // 期望状态
			NodeSelector:     map[string]string{"oversell": "true"}, // 选 oversell=true 的节点
			CPUOvercommit:    100,                                   // +4000m CPU on a 4-core node
			MemoryOvercommit: 50,                                    // +4Gi memory on an 8Gi node
		}, // Spec 结束
	} // 字面量结束
} // 函数结束

func testOversellNode() *corev1.Node { // 构造测试用的 Node
	return &corev1.Node{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"oversell": "true"}}, // n1，带 oversell=true 标签
		Status: corev1.NodeStatus{ // 状态部分
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}, // capacity：4 核 + 8Gi
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}, // allocatable 相同
		}, // Status 结束
	} // 字面量结束
} // 函数结束

func TestOversellIsAppliedIdempotentlyAndReleased(t *testing.T) { // 主测试：幂等应用 + 释放
	scheme := runtime.NewScheme()                        // 新建 scheme
	utilruntime.Must(clientgoscheme.AddToScheme(scheme)) // 登记内置类型
	utilruntime.Must(oversellv1.AddToScheme(scheme))     // 登记 OversellPolicy
	c := fake.NewClientBuilder().                        // 构造 fake 客户端
								WithScheme(scheme).                                                  // 用我们的 scheme
								WithStatusSubresource(&oversellv1.OversellPolicy{}, &corev1.Node{}). // status 是独立子资源
								WithObjects(testOversellPolicy(), testOversellNode()).               // 预置 Policy 和 Node
								Build()                                                              // 生成客户端
	r := &OversellPolicyReconciler{Client: c, Scheme: scheme}                // 构造 Reconciler
	ctx := context.Background()                                              // 空 ctx
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "batch"}} // 请求：调谐 batch
	reconcile := func() {                                                    // 调谐一次的辅助函数
		t.Helper()                                       // 标记辅助函数
		if _, err := r.Reconcile(ctx, req); err != nil { // 调谐
			t.Fatalf("Reconcile: %v", err) // 失败立即终止测试
		} // 辅助函数结束
	} // 辅助函数结束

	// Pass 1 adds the finalizer, pass 2 applies the policy.
	reconcile() // 第一遍：加 finalizer
	reconcile() // 第二遍：真正应用

	node := func() corev1.Node { // 读节点当前状态的辅助函数
		var got corev1.Node                                                    // 空 Node
		if err := c.Get(ctx, client.ObjectKey{Name: "n1"}, &got); err != nil { // 读 fake 客户端
			t.Fatalf("getting node: %v", err) // 失败立即终止
		} // if 结束
		return got // 返回副本
	} // 辅助函数结束
	got := node() // 读一次
	// The value is a count of millicores: 4000 means "4000m of oversold CPU". MilliValue() must not
	// be used here, because an extended resource of "4000" is 4000 whole units, not 4 cores.
	if cpu := got.Status.Allocatable[oversellv1.CPUResourceName]; cpu.Value() != 4000 { // 断言 CPU = 4000
		t.Errorf("oversold CPU = %s, want 4000 millicore units", cpu.String()) // 不对就报错
	} // if 结束
	if mem := got.Status.Allocatable[oversellv1.MemoryResourceName]; mem.Value() != 4*1024*1024*1024 { // 断言内存 = 4Gi
		t.Errorf("oversold memory = %s, want 4Gi", mem.String()) // 不对就报错
	} // if 结束
	if cpu := got.Status.Capacity[oversellv1.CPUResourceName]; cpu.Value() != 4000 { // capacity 也要有
		t.Errorf("capacity must carry the oversold CPU too (kubelet removes allocatable-only entries), got %s", cpu.String()) // 不对就报错
	} // if 结束
	if got.Annotations[oversellv1.PolicyAnnotation] != "batch" || got.Annotations[oversellv1.BaselineAnnotation] != `{"cpu":"4","memory":"8Gi"}` { // 注解检查
		t.Errorf("annotations = %v", got.Annotations) // 不对就报错
	} // if 结束

	// Reconciling again must not change anything: the values come from the recorded baseline,
	// never from the already oversold node.
	reconcile()                                                                            // 第三遍：不应有任何变化
	if cpu := node().Status.Allocatable[oversellv1.CPUResourceName]; cpu.Value() != 4000 { // CPU 仍是 4000
		t.Errorf("reconcile is not idempotent, oversold CPU = %s", cpu.String()) // 变了就报错
	} // if 结束

	var policy oversellv1.OversellPolicy                                         // 读 Policy
	if err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &policy); err != nil { // 读 fake 客户端
		t.Fatalf("getting policy: %v", err) // 失败立即终止
	} // if 结束
	if policy.Status.MatchedNodes != 1 || policy.Status.OversoldNodes != 1 { // status 应是 1/1
		t.Errorf("status = %d matched / %d oversold, want 1 / 1", policy.Status.MatchedNodes, policy.Status.OversoldNodes) // 不对就报错
	} // if 结束

	// The node loses the label: it no longer belongs to the policy and is put back the way it was.
	updated := node()                               // 取当前节点
	updated.Labels["oversell"] = "false"            // 把标签改掉
	if err := c.Update(ctx, &updated); err != nil { // 保存修改
		t.Fatalf("updating node: %v", err) // 失败立即终止
	} // if 结束
	reconcile()                                                          // 第四遍：节点应被还原
	got = node()                                                         // 重新读
	if _, ok := got.Status.Allocatable[oversellv1.CPUResourceName]; ok { // 扩展资源应消失
		t.Error("the oversold CPU must be removed from a node that no longer matches") // 还在就报错
	} // if 结束
	if got.Annotations[oversellv1.PolicyAnnotation] != "" { // 注解应被清掉
		t.Errorf("the policy annotation must be removed, got %v", got.Annotations) // 还在就报错
	} // if 结束
} // 测试结束

func TestDeletingThePolicyRestoresTheNodes(t *testing.T) { // 第二个测试：删除 Policy 还原节点
	scheme := runtime.NewScheme()                        // 新建 scheme
	utilruntime.Must(clientgoscheme.AddToScheme(scheme)) // 登记内置类型
	utilruntime.Must(oversellv1.AddToScheme(scheme))     // 登记 OversellPolicy
	c := fake.NewClientBuilder().                        // 构造 fake 客户端
								WithScheme(scheme).                                                  // 用我们的 scheme
								WithStatusSubresource(&oversellv1.OversellPolicy{}, &corev1.Node{}). // status 独立子资源
								WithObjects(testOversellPolicy(), testOversellNode()).               // 预置对象
								Build()                                                              // 生成客户端
	r := &OversellPolicyReconciler{Client: c, Scheme: scheme}                // 构造 Reconciler
	ctx := context.Background()                                              // 空 ctx
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "batch"}} // 请求
	for range 2 {                                                            // 调谐两遍（for range 2）
		if _, err := r.Reconcile(ctx, req); err != nil { // 调谐
			t.Fatalf("Reconcile: %v", err) // 失败立即终止
		} // if 结束
	} // 循环结束

	var policy oversellv1.OversellPolicy                                         // 读 Policy
	if err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &policy); err != nil { // 读 fake 客户端
		t.Fatalf("getting policy: %v", err) // 失败立即终止
	} // if 结束
	if err := c.Delete(ctx, &policy); err != nil { // 删除 Policy
		t.Fatalf("deleting policy: %v", err) // 失败立即终止
	} // if 结束
	if _, err := r.Reconcile(ctx, req); err != nil { // 再调谐一遍：处理删除
		t.Fatalf("Reconcile: %v", err) // 失败立即终止
	} // if 结束

	err := c.Get(ctx, client.ObjectKey{Name: "batch"}, &oversellv1.OversellPolicy{}) // 确认 Policy 已消失
	if !apierrors.IsNotFound(err) {                                                  // 必须是 NotFound
		t.Errorf("the policy should be gone once its finalizer is removed, got %v", err) // 不是就报错
	} // if 结束
	var node corev1.Node                                                    // 读节点
	if err := c.Get(ctx, client.ObjectKey{Name: "n1"}, &node); err != nil { // 读 fake 客户端
		t.Fatalf("getting node: %v", err) // 失败立即终止
	} // if 结束
	if _, ok := node.Status.Allocatable[oversellv1.CPUResourceName]; ok { // 扩展资源必须已被还原
		t.Error("deleting the policy must restore the nodes it oversold") // 还在就报错
	} // if 结束
} // 测试结束

func TestCompareRV(t *testing.T) { // 第三个测试：compareRV 的排序
	if compareRV("100", "99") != 1 || compareRV("99", "100") != -1 || compareRV("7", "7") != 0 || compareRV("b", "a") != 1 { // 四种断言一次写完
		t.Error("compareRV does not order resourceVersions as expected") // 不对就报错
	} // if 结束
} // TestCompareRV 结束
