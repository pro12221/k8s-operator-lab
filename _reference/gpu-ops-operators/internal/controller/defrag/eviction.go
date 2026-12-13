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

package defrag // 驱逐相关的辅助类型

import ( // 第一组：标准库
	"context" // ctx
	"strings" // strings.Contains：判断资源名是否带 "/"
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                   // Pod、ResourceName
	policyv1 "k8s.io/api/policy/v1"               // policyv1.Eviction：驱逐请求对象
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // metav1.GetControllerOf
	"k8s.io/client-go/kubernetes"                 // 类型化 clientset
	"sigs.k8s.io/controller-runtime/pkg/client"   // client.Object
) // import 结束

// Evicter issues policy/v1 Eviction requests. It is an interface so that tests can supply a fake.
type Evicter interface { // 驱逐接口：真实实现和测试 fake 都满足它
	Evict(ctx context.Context, eviction *policyv1.Eviction) error // 发一次驱逐请求
} // 接口结束

// kubeEvicter calls the real Eviction API through a typed clientset.
type kubeEvicter struct { // 真实实现
	client kubernetes.Interface // 类型化 clientset（controller-runtime 的 client 不含 Eviction）
} // 结构体结束

// NewEvicter returns an Evicter backed by the Eviction API (policy/v1).
func NewEvicter(clientSet kubernetes.Interface) Evicter { // 构造真实实现
	return kubeEvicter{client: clientSet} // 包一层接口返回
} // NewEvicter 结束

// Evict posts to /api/v1/namespaces/{namespace}/pods/{name}/eviction.
func (e kubeEvicter) Evict(ctx context.Context, eviction *policyv1.Eviction) error { // 发驱逐请求
	return e.client.PolicyV1().Evictions(eviction.Namespace).Evict(ctx, eviction) // 调 Eviction 子资源
} // Evict 结束

// gpuRequest returns the GPUs a pod reserves on its node: the larger of the largest init-container
// request and the sum of the regular container requests, which is how the scheduler counts resources.
func gpuRequest(pod *corev1.Pod, gpuName corev1.ResourceName) int64 { // 一个 Pod 占几块 GPU
	var sum, initMax int64                   // 普通容器之和、最大 init 容器
	for i := range pod.Spec.InitContainers { // 遍历 init 容器
		if q, ok := pod.Spec.InitContainers[i].Resources.Requests[gpuName]; ok { // 申请了 GPU
			initMax = max(initMax, q.Value()) // 取最大（init 容器串行跑，不叠加）
		} // if 结束
	} // for 结束
	for i := range pod.Spec.Containers { // 遍历普通容器
		if q, ok := pod.Spec.Containers[i].Resources.Requests[gpuName]; ok { // 申请了 GPU
			sum += q.Value() // 累加（普通容器并行跑，要叠加）
		} // if 结束
	} // for 结束
	return max(sum, initMax) // 调度器按两者中大的算
} // gpuRequest 结束

// evictable reports whether evicting the pod helps: it must be running, not already terminating,
// and owned by a controller that recreates pods. A bare Pod would simply stay gone, and a DaemonSet
// Pod would come back on the same node.
func evictable(pod *corev1.Pod) bool { // 这个 Pod 值不值得驱逐
	if pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning { // 没调度/正在删/没在跑
		return false // 都不值得
	} // if 结束
	owner := metav1.GetControllerOf(pod) // 找控制器属主
	if owner == nil {                    // 没有（裸 Pod）
		return false // 驱逐后就没了
	} // if 结束
	switch owner.Kind { // 只有会重建 Pod 的属主才可驱逐
	case "ReplicaSet", "StatefulSet", "Job": // 这三种会重建
		return true // 可驱逐
	} // switch 结束
	return false // 其他（DaemonSet 会在同一节点回来等）
} // evictable 结束

// interesting is the event filter. Every Node event is relevant, but only Pods that request an
// extended resource are, which keeps ordinary pod churn out of the work queue.
func interesting(obj client.Object) bool { // 这个事件值得关注吗
	pod, ok := obj.(*corev1.Pod) // 不是 Pod（例如 Node）
	if !ok {                     // 不是 Pod
		return true // 全部关注
	} // if 结束
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} { // 两组容器各查一遍
		for i := range containers { // 遍历每个容器
			for name := range containers[i].Resources.Requests { // 遍历每个申请的资源名
				if strings.Contains(string(name), "/") { // 带 "/" = 扩展资源（如 nvidia.com/gpu）
					return true // 值得关注
				} // if 结束
			} // for 结束
		} // for 结束
	} // for 结束
	return false // 普通资源 Pod：忽略
} // interesting 结束
