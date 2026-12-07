# 第 4 章：项目二 GPU Defragmenter（对应教程第 07、20、21、23 集）

| 集 | 内容 | 在本章的位置 |
|---|---|---|
| 07 | Indexer 原理 | 4.3 |
| 20 | Controller 组件 | 4.2、4.7 |
| 21 | Cluster/Client/Cache 组件 | 4.3、4.6 |
| 23 | Controller 实现 | 4.7 |

## 4.1 场景

```
 Before: 4 GPUs per node, one small job per GPU          After defragmentation
 node-a  [#][ ][ ][ ]   1 of 4 used                      node-a  [ ][ ][ ][ ]   0 of 4 used
 node-b  [#][#][#][ ]   3 of 4 used                      node-b  [#][#][#][#]   4 of 4 used

 node-a has 3 idle GPUs, yet a job that needs all 4 GPUs of one node cannot be placed anywhere.
 Moving job-1 to node-b frees node-a completely at the cost of evicting exactly one pod.
```

**与课程作业要求的对应关系**

| 要求 | 本章的位置 |
|---|---|
| 架构图：Node、GPU Pod、GPUDefragPolicy、Controller、Eviction API，以及内存中的"节点 → GPU Pod"索引 | 4.2、4.3 |
| CRD：目标节点选择器、碎片阈值、是否驱逐、dryRun | 4.4 |
| 用 `mgr.GetFieldIndexer().IndexField()` 按 `spec.nodeName` 建索引，配索引查询示意图 | 4.3 |
| 碎片指数的计算逻辑和完整的 Reconcile | 4.5、4.7 |
| 用 `policy/v1` Eviction 子资源驱逐，配时序图，说明 Eviction 与 Delete 的区别 | 4.6 |
| 没有真实 GPU 时的测试方案 | 4.8（fake client 单元测试）、4.9（在 kind 上模拟 GPU） |

Kubernetes 把 GPU 当成整数型的扩展资源，每个 Pod 至少占一整块。任务不断创建和结束之后，使用中的 GPU 会零散地分布在很多节点上，这就是碎片。Defragmenter 找出“用了少量 GPU 的节点”，把这些节点上的 Pod 驱逐到还有空余的节点上，从而腾出整台节点。

## 4.2 原理：架构

```
【事件】GPUDefragPolicy、Node、GPU Pod 发生变化
   │      Controller 把需要重新处理的 Policy 的名字放进队列
   ▼
Controller（Reconcile）
   │
   ① 读取
   │     r.List(nodes)：按 spec.nodeSelector 筛选节点                          读缓存
   │     对每个 GPU 节点：r.List(pods, MatchingFields{"spec.nodeName": 节点名})   读缓存，走索引
   │
   ② 规划
   │     planDefrag(...)：纯函数，不访问任何 API
   │     找出碎片节点，判断它的 GPU Pod 能否全部放到其他节点上
   │
   ③ 对每个要清空的节点执行 cordon
   │     r.Patch(node)：spec.unschedulable = true
   │                    加上注解 defrag.example.com/drain                      → API Server
   │
   ④ 逐个驱逐节点上的 GPU Pod
   │     POST /api/v1/namespaces/{ns}/pods/{name}/eviction                     → API Server
   │
   ⑤ 节点上的 GPU Pod 全部离开之后执行 uncordon
   │     r.Patch(node)：spec.unschedulable = false，删除注解                    → API Server
   │
   ⑥ 把结果写进 Policy 的 status
         r.Status().Update                                                     → API Server

驱逐之后发生的事（由其他组件完成，不在 Controller 的代码里）：
   Pod 的属主控制器（ReplicaSet、StatefulSet、Job）发现副本数不足，创建新的 Pod
   调度器把新的 Pod 放到一个没有被 cordon、并且有空闲 GPU 的节点上
```

**为什么必须先 cordon**：只驱逐的话，ReplicaSet 重建出来的 Pod 会被调度器重新放回原节点，因为被清空的节点恰好是空闲 GPU 最多的节点，调度器的默认打分反而更偏好它。结果是驱逐一次、回来一次，无限循环。`kubectl drain` 也是先 cordon 再驱逐。节点上的 GPU Pod 全部离开之后，Controller 再解除封锁。

## 4.3 原理：用 Indexer 建立“节点 → GPU Pod”索引（第 07、21 集）

```
注册索引（在 Manager 启动之前执行一次）：
   mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, "spec.nodeName", fn)
       fn：输入一个 Pod，返回 []string{pod.Spec.NodeName}

缓存里的内容（就是第 1 章 1.5 节的三样东西）：
   items
      "default/gpu-job-1-abc"  →  Pod{Spec.NodeName: "gpu-01", 申请 nvidia.com/gpu: 1}
      "default/gpu-job-2-def"  →  Pod{Spec.NodeName: "gpu-02", ...}
      ... 集群里的全部 Pod，可能有 10 万个

   indices["field:spec.nodeName"]
      "gpu-01"  →  {default/gpu-job-1-abc}
      "gpu-02"  →  {default/gpu-job-2-def, ...}

使用索引的查询：
   r.List(ctx, &pods, client.MatchingFields{"spec.nodeName": "gpu-02"})
       → 内部调用 ByIndex("field:spec.nodeName", "gpu-02")
       → 取出索引值 "gpu-02" 对应的 key 集合，再从 items 里取出这些 Pod
       代价与这个节点上的 Pod 数量成正比

不使用索引的查询：
   遍历 items 里的每一个 Pod，逐个比较 Spec.NodeName
   每个 GPU 节点、每一次调谐，都要遍历集群里的全部 Pod
```

- 索引必须在 Manager 启动之前注册。没有注册就使用 `MatchingFields`，List 会报 `no index with name spec.nodeName has been registered`。
- 这是第 1 章 `AddIndexers` 的 controller-runtime 写法。索引由 Cache 维护，Pod 每次更新都会自动更新索引。

**v1.36 关联：Workload Aware Scheduling 中的 PodGroup。** v1.36 把 Workload 和 PodGroup API 提升为 `scheduling.k8s.io/v1alpha2`（全部为 alpha，默认关闭，需要在 kube-apiserver 和 kube-scheduler 上开启 `GenericWorkload`、`GangScheduling` 等特性门控）。PodGroup 让一组 Pod 要么全部被调度、要么一个都不调度（`schedulingPolicy.gang.minCount`）。这会让碎片问题更突出：一个需要单节点 8 块 GPU 的任务，在零散使用 GPU 的集群里哪里都放不下。PodGroup 还新增了 `disruptionMode` 字段，决定一组 Pod 能否被单独驱逐。以后如果集群启用了它，Defragmenter 应该把一个 PodGroup 当作整体处理。参考代码没有实现这一点，因为该特性在 1.36 还是 alpha。

在 kind v1.36.4 上查看特性门控的实际状态：`GenericWorkload`、`GangScheduling`、`WorkloadAwarePreemption` 都是关闭的。要在集群里试用 PodGroup，需要在 kube-apiserver 和 kube-scheduler 上打开这些门控（kind 可以通过 kubeadm 配置文件给组件添加启动参数）。本教程没有验证过启用它们的步骤。

## 4.4 代码：`GPUDefragPolicy` CRD

`api/defrag/v1/gpudefragpolicy_types.go`（省略 License 文件头）：

```go
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// DrainAnnotation marks a node that the policy with that name has cordoned in order to empty it.
	DrainAnnotation = "defrag.example.com/drain"

	// Finalizer keeps the policy object alive until the controller has uncordoned every node it cordoned.
	Finalizer = "defrag.example.com/cleanup"
)

// GPUDefragPolicySpec defines the desired state of GPUDefragPolicy.
type GPUDefragPolicySpec struct {
	// nodeSelector selects the GPU nodes this policy looks at. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=10
	NodeSelector map[string]string `json:"nodeSelector"`

	// gpuResourceName is the extended resource that counts as one GPU.
	// +kubebuilder:validation:Required
	// +kubebuilder:default="nvidia.com/gpu"
	// +kubebuilder:validation:Pattern=`^[a-z0-9.-]+/[a-z0-9.-]+$`
	GPUResourceName string `json:"gpuResourceName"`

	// fragmentationThresholdPercent is the GPU usage percentage below which a node with at
	// least one GPU pod counts as fragmented. 50 means "a node that uses less than half of its GPUs".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	FragmentationThresholdPercent int32 `json:"fragmentationThresholdPercent"`

	// dryRun computes and reports the plan but never cordons a node or calls the Eviction API.
	// +optional
	// +kubebuilder:default=true
	DryRun *bool `json:"dryRun,omitempty"`

	// eviction controls real evictions. Pods are only evicted when dryRun is false
	// and eviction.enabled is true.
	// +optional
	Eviction EvictionConfig `json:"eviction,omitempty"`
}

// EvictionConfig is the second, independent switch for real evictions.
type EvictionConfig struct {
	// enabled is the master switch for real evictions.
	// +optional
	// +kubebuilder:default=false
	Enabled *bool `json:"enabled,omitempty"`

	// maxPerNode is the maximum number of pods evicted from one node in a single reconcile.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	MaxPerNode *int32 `json:"maxPerNode,omitempty"`
}

// GPUDefragPolicyStatus defines the observed state of GPUDefragPolicy.
type GPUDefragPolicyStatus struct {
	// observedGeneration is the most recent generation seen by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// fragmentPercent is the percentage of all GPUs on the selected nodes that sit idle on
	// fragmented nodes. 0 means every GPU is either busy or on a completely free node.
	// +optional
	FragmentPercent int32 `json:"fragmentPercent"`

	// projectedPercent is the fragmentPercent once the current plan has been carried out.
	// +optional
	ProjectedPercent int32 `json:"projectedPercent"`

	// nodes is the per-node GPU view of the last reconcile.
	// +listType=map
	// +listMapKey=name
	// +optional
	Nodes []NodeFragmentStatus `json:"nodes,omitempty"`

	// evictions lists the pods that were evicted, or that would be evicted in dryRun mode.
	// +listType=map
	// +listMapKey=pod
	// +optional
	Evictions []EvictionRecord `json:"evictions,omitempty"`

	// conditions represent the current state of the GPUDefragPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// NodeFragmentStatus is the GPU view of one node.
type NodeFragmentStatus struct {
	// name is the node name.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// gpuTotal is the number of GPUs advertised by the node.
	// +kubebuilder:validation:Minimum=0
	GPUTotal int64 `json:"gpuTotal"`

	// gpuUsed is the number of GPUs requested by the GPU pods on the node.
	// +kubebuilder:validation:Minimum=0
	GPUUsed int64 `json:"gpuUsed"`

	// gpuFree is gpuTotal minus gpuUsed.
	// +kubebuilder:validation:Minimum=0
	GPUFree int64 `json:"gpuFree"`

	// usagePercent is gpuUsed divided by gpuTotal, as a percentage.
	// +optional
	UsagePercent int32 `json:"usagePercent"`

	// fragmented is true when the node has GPU pods but its usage is below the threshold.
	// +optional
	Fragmented bool `json:"fragmented"`

	// draining is true when the policy has cordoned this node in order to empty it.
	// +optional
	Draining bool `json:"draining"`
}

// EvictionRecord is the outcome for one pod in the last reconcile.
type EvictionRecord struct {
	// pod is "namespace/name".
	// +kubebuilder:validation:Required
	Pod string `json:"pod"`

	// node is the node the pod was running on.
	// +kubebuilder:validation:Required
	Node string `json:"node"`

	// phase is Planned (reported only), Evicted, or Blocked (a PodDisruptionBudget said no).
	// +kubebuilder:validation:Enum=Planned;Evicted;Blocked
	Phase string `json:"phase"`

	// message explains the phase.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,path=gpudefragpolicies,shortName=gdp
// +kubebuilder:printcolumn:name="Threshold",type=integer,JSONPath=`.spec.fragmentationThresholdPercent`
// +kubebuilder:printcolumn:name="DryRun",type=boolean,JSONPath=`.spec.dryRun`
// +kubebuilder:printcolumn:name="Fragment",type=integer,JSONPath=`.status.fragmentPercent`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedPercent`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// GPUDefragPolicy is the Schema for the gpudefragpolicies API.
type GPUDefragPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of GPUDefragPolicy
	// +required
	Spec GPUDefragPolicySpec `json:"spec"`

	// status defines the observed state of GPUDefragPolicy
	// +optional
	Status GPUDefragPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// GPUDefragPolicyList contains a list of GPUDefragPolicy.
type GPUDefragPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []GPUDefragPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &GPUDefragPolicy{}, &GPUDefragPolicyList{})
		return nil
	})
}
```

“是否驱逐”和 `dryRun` 是两道有意分开的保险。`dryRun` 是演练模式，只计算并把计划写进 status；`eviction.enabled` 是真正驱逐的总开关。只有 `dryRun=false` 并且 `eviction.enabled=true` 时才会调用 Eviction API。`maxPerNode` 限制每一轮从单个节点驱逐的 Pod 数量。

## 4.5 原理与代码：碎片指数和规划算法

| 量 | 定义 |
|---|---|
| 节点已用 GPU | 节点上所有 GPU Pod 的 `nvidia.com/gpu` request 之和 |
| 节点使用率 | 已用 GPU ÷ `status.allocatable["nvidia.com/gpu"]` |
| 碎片节点 | 使用率大于 0 且小于阈值的节点 |
| 闲置 GPU | 碎片节点上没被使用的 GPU 数量 |
| **碎片率**（`status.fragmentPercent`） | 所有碎片节点的闲置 GPU 之和 ÷ 所有被选节点的 GPU 总数 |
| 预期碎片率（`status.projectedPercent`） | 计划全部执行之后的碎片率 |

用 4.1 的例子：两个节点各 4 块 GPU，阈值 50%。node-a 使用率 25%，是碎片节点，闲置 3 块；碎片率是 3 ÷ 8 = 38%。把 job-1 挪走之后 node-a 使用率变成 0，不再算碎片节点，预期碎片率是 0。

规划算法是一个不访问任何 API 的纯函数：

1. 找出碎片节点，按使用率从低到高排序。使用率越低的节点，驱逐的代价越小，能腾出的 GPU 越多。
2. 依次尝试清空每个碎片节点：先在一份“各节点剩余容量”的副本上模拟，把它的 Pod 逐个放进“能放下且剩余最少”的节点。全部放得下才采纳这个计划；有一个放不下，这个节点就保持原状。
3. 每个节点每一轮最多驱逐 `maxPerNode` 个 Pod。
4. 含有无法驱逐的 Pod（例如没有属主的裸 Pod）的节点不会被清空。

`internal/controller/defrag/plan.go`：

```go
package defrag

import "sort"

// podView is what the planner needs to know about one GPU pod.
type podView struct {
	Namespace string
	Name      string
	GPUs      int64

	// Terminating pods are on their way out, so they need no eviction.
	Terminating bool

	// Permanent pods cannot be evicted, for example because they have no owner that
	// would recreate them. A node with a permanent pod is never drained.
	Permanent bool
}

func (p podView) key() string { return p.Namespace + "/" + p.Name }

// nodeView is what the planner needs to know about one GPU node.
type nodeView struct {
	Name  string
	Total int64
	Pods  []podView
}

// used returns the number of GPUs requested by the pods on the node. Terminating pods still count:
// until they are gone their GPUs are not free.
func (n nodeView) used() int64 {
	var sum int64
	for _, p := range n.Pods {
		sum += p.GPUs
	}
	return sum
}

func (n nodeView) usage() float64 {
	if n.Total == 0 {
		return 0
	}
	return float64(n.used()) / float64(n.Total)
}

// gpuPlan is the outcome of planDefrag.
type gpuPlan struct {
	// Stranded is the number of GPUs that sit idle on fragmented nodes.
	Stranded int64

	// StrandedAfter is the Stranded count once every planned drain has completed.
	StrandedAfter int64

	// Total is the number of GPUs on all selected nodes.
	Total int64

	// Drains maps a node name to the pods that should leave it, in eviction order.
	Drains map[string][]podView
}

// planDefrag decides which fragmented nodes to empty. It is a pure function: it makes no API calls,
// which is what makes it easy to unit test.
//
// A node is fragmented when it runs GPU pods but its usage is below the threshold. Its idle GPUs are
// counted as "stranded". The planner walks the fragmented nodes from the emptiest to the busiest and
// empties each one whose pods all fit into the remaining headroom of the other nodes.
func planDefrag(nodes []nodeView, threshold float64, maxPerNode int32) gpuPlan {
	var total, stranded int64
	var fragmented []nodeView
	for _, n := range nodes {
		total += n.Total
		if n.usage() > 0 && n.usage() < threshold {
			fragmented = append(fragmented, n)
			stranded += n.Total - n.used()
		}
	}

	plan := gpuPlan{Drains: map[string][]podView{}, Stranded: stranded, StrandedAfter: stranded, Total: total}
	if total == 0 {
		return plan
	}

	// Empty the emptiest nodes first: they free the most GPUs for the fewest evictions.
	sort.SliceStable(fragmented, func(i, j int) bool {
		if fragmented[i].usage() != fragmented[j].usage() {
			return fragmented[i].usage() < fragmented[j].usage()
		}
		return fragmented[i].Name < fragmented[j].Name
	})

	headroom := make(map[string]int64, len(nodes))
	for _, n := range nodes {
		headroom[n.Name] = n.Total - n.used()
	}

	for _, src := range fragmented {
		movable := make([]podView, 0, len(src.Pods))
		permanent := false
		for _, p := range src.Pods {
			switch {
			case p.Terminating:
			case p.Permanent:
				permanent = true
			default:
				movable = append(movable, p)
			}
		}
		if permanent {
			continue
		}
		sort.SliceStable(movable, func(i, j int) bool {
			if movable[i].GPUs != movable[j].GPUs {
				return movable[i].GPUs > movable[j].GPUs
			}
			return movable[i].key() < movable[j].key()
		})

		// Try the move on a copy first: if the pods do not fit anywhere else, this node is left alone.
		sim := make(map[string]int64, len(headroom))
		for name, free := range headroom {
			sim[name] = free
		}
		if !placeAll(sim, src.Name, movable) {
			continue
		}
		headroom = sim
		stranded -= src.Total - src.used()
		plan.StrandedAfter = stranded

		take := min(int(maxPerNode), len(movable))
		plan.Drains[src.Name] = movable[:take]
	}

	plan.StrandedAfter = stranded
	return plan
}

// placeAll moves every pod into the node with the smallest headroom that still fits it, which is
// what packs the cluster. It reports false as soon as one pod has nowhere to go.
func placeAll(headroom map[string]int64, exclude string, pods []podView) bool {
	for _, p := range pods {
		best := ""
		for name, free := range headroom {
			if name == exclude || free < p.GPUs {
				continue
			}
			if best == "" || free < headroom[best] || (free == headroom[best] && name < best) {
				best = name
			}
		}
		if best == "" {
			return false
		}
		headroom[best] -= p.GPUs
	}
	return true
}
```

## 4.6 原理与代码：用 Eviction API 驱逐 Pod

| | `DELETE` Pod | Eviction API（`policy/v1`） |
|---|---|---|
| 请求 | `DELETE /api/v1/namespaces/{ns}/pods/{name}` | `POST /api/v1/namespaces/{ns}/pods/{name}/eviction`，请求体是一个 `policy/v1 Eviction` 对象 |
| 是否检查 PodDisruptionBudget | 不检查 | 检查。PDB 的 `disruptionsAllowed` 为 0 时返回 `429 Too ManyRequests` |
| 是否遵守 PDB 的 `unhealthyPodEvictionPolicy` | 不适用 | 遵守 |
| RBAC | `pods` 的 `delete` | `pods/eviction` 的 `create` |
| Pod 最终怎么结束 | 按 grace period 优雅删除 | 完全相同的优雅删除：先发 SIGTERM，超时后发 SIGKILL |
| 谁在用 | `kubectl delete pod`、控制器清理自己的 Pod | `kubectl drain`、descheduler、cluster autoscaler |

两者的区别只在于“是否尊重用户声明的可用性底线”。一个声明了 `minAvailable: 3` 的 Deployment，直接 Delete 可以把它的 Pod 删到只剩 1 个，而 Eviction 会被 PDB 挡住。

**时序图：从驱逐到工作负载重建**

```
Controller            API Server                  Pod                ReplicaSet 控制器      调度器
   │                      │                         │                        │                   │
   │ ④ POST               │                         │                        │                   │
   │   pods/{name}/eviction                         │                        │                   │
   │─────────────────────▶│ 检查 PodDisruptionBudget │                        │                   │
   │                      │ 允许：设置 Pod 的        │                        │                   │
   │                      │ metadata.deletionTimestamp                        │                   │
   │◀─────────────────────│ 201 Created             │                        │                   │
   │                      │ 被 PDB 阻止时返回 429    │                        │                   │
   │                      │                         │                        │                   │
   │                      │────────────────────────▶│ 收到 SIGTERM           │                   │
   │                      │                         │ 自行退出，或者超过      │                   │
   │                      │                         │ terminationGracePeriod │                   │
   │                      │                         │ （默认 30 秒）后被终止  │                   │
   │                      │◀────────────────────────│ Pod 对象消失           │                   │
   │                      │                         │                        │                   │
   │                      │◀────────────────────────────────────────────────│ 副本数不足        │
   │                      │                         │                        │                   │
   │                      │◀────────────────────────────────────────────────│ 创建新的 Pod      │
   │                      │                         │                        │                   │
   │                      │                         │                        │──────────────────▶│
   │                      │                         │                        │  新的 Pod 处于 Pending，
   │                      │                         │                        │  被绑定到一个没有 cordon
   │                      │                         │                        │  并且有空闲 GPU 的节点
```

**工作负载重建机制**

| Pod 的属主 | 被驱逐后发生什么 |
|---|---|
| Deployment（经由 ReplicaSet） | ReplicaSet 控制器发现副本数不足，创建一个新名字的 Pod |
| StatefulSet | 用相同的名字和序号重建，继续使用原来的 PersistentVolume |
| Job | 创建新的 Pod 来完成这个任务，失败的尝试会计入 `backoffLimit` |
| DaemonSet | 在同一个节点上重建，驱逐它没有意义 |
| 没有属主的裸 Pod | 不会被重建，驱逐等于删除 |

所以代码里只驱逐属主是 ReplicaSet、StatefulSet 或 Job 的 Pod。

controller-runtime 的 `client.Client` 没有封装 Eviction 这个子资源，所以这里使用 client-go 的 clientset。把它抽象成接口是为了在单元测试里可以替换成假实现。

`internal/controller/defrag/eviction.go`：

```go
package defrag

import (
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Evicter issues policy/v1 Eviction requests. It is an interface so that tests can supply a fake.
type Evicter interface {
	Evict(ctx context.Context, eviction *policyv1.Eviction) error
}

// kubeEvicter calls the real Eviction API through a typed clientset.
type kubeEvicter struct {
	client kubernetes.Interface
}

// NewEvicter returns an Evicter backed by the Eviction API (policy/v1).
func NewEvicter(clientSet kubernetes.Interface) Evicter {
	return kubeEvicter{client: clientSet}
}

// Evict posts to /api/v1/namespaces/{namespace}/pods/{name}/eviction.
func (e kubeEvicter) Evict(ctx context.Context, eviction *policyv1.Eviction) error {
	return e.client.PolicyV1().Evictions(eviction.Namespace).Evict(ctx, eviction)
}

// gpuRequest returns the GPUs a pod reserves on its node: the larger of the largest init-container
// request and the sum of the regular container requests, which is how the scheduler counts resources.
func gpuRequest(pod *corev1.Pod, gpuName corev1.ResourceName) int64 {
	var sum, initMax int64
	for i := range pod.Spec.InitContainers {
		if q, ok := pod.Spec.InitContainers[i].Resources.Requests[gpuName]; ok {
			initMax = max(initMax, q.Value())
		}
	}
	for i := range pod.Spec.Containers {
		if q, ok := pod.Spec.Containers[i].Resources.Requests[gpuName]; ok {
			sum += q.Value()
		}
	}
	return max(sum, initMax)
}

// evictable reports whether evicting the pod helps: it must be running, not already terminating,
// and owned by a controller that recreates pods. A bare Pod would simply stay gone, and a DaemonSet
// Pod would come back on the same node.
func evictable(pod *corev1.Pod) bool {
	if pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return false
	}
	switch owner.Kind {
	case "ReplicaSet", "StatefulSet", "Job":
		return true
	}
	return false
}

// interesting is the event filter. Every Node event is relevant, but only Pods that request an
// extended resource are, which keeps ordinary pod churn out of the work queue.
func interesting(obj client.Object) bool {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return true
	}
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range containers {
			for name := range containers[i].Resources.Requests {
				if strings.Contains(string(name), "/") {
					return true
				}
			}
		}
	}
	return false
}
```

在 `cmd/main.go` 里这样接线（kubebuilder 已经生成了 `defragcontroller` 这个 import 别名和注册代码，只需要补上 clientset 和 `Evicter`）：

```go
	"k8s.io/client-go/kubernetes"
```

```go
	// The Eviction API is a subresource that the controller-runtime client does not expose,
	// so the defrag controller gets a typed clientset for it.
	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create clientset")
		os.Exit(1)
	}
	if err := (&defragcontroller.GPUDefragPolicyReconciler{
		Client:  mgr.GetClient(),
		Scheme:  mgr.GetScheme(),
		Evicter: defragcontroller.NewEvicter(kubeClient),
	}).SetupWithManager(mgr); err != nil {
```

## 4.7 代码：Reconcile

`internal/controller/defrag/gpudefragpolicy_controller.go`。代码注释里的 `Step 2` 到 `Step 5` 对应 4.2 节架构图里的步骤编号：Step 2 是 ① 读取，Step 3 是 ② 规划，Step 4 是 ③④ cordon 和驱逐，Step 5 是 ⑤ uncordon；⑥ 写 status 在 `updateStatus` 函数里。

```go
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
```

**RBAC**：生成的 `config/rbac/role.yaml` 里与 Node、Pod 有关的三条规则：

```yaml
- apiGroups: [""]
  resources: ["nodes"]
  verbs: ["get", "list", "patch", "watch"]
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["pods/eviction"]
  verbs: ["create"]
```

需要对 `nodes` 有 `patch` 权限，因为 cordon 修改的是 `node.spec.unschedulable`，属于主资源而不是 status。

| 图中的步骤 | 代码位置 | 说明 |
|---|---|---|
| 【事件】 | `SetupWithManager` 里的三个 `Watches`、`objectsToPolicies`、`interesting` | Policy、Node、GPU Pod 的变化都会让相关的 Policy 重新调谐；不申请扩展资源的普通 Pod 的事件被过滤掉 |
| ① 读取 | `collect` | 节点和 Pod 都来自缓存，Pod 的查询使用 `MatchingFields` |
| ② 规划 | `planDefrag`（在 `plan.go` 里） | 纯函数，可以用单元测试直接验证 |
| ③④ cordon 和驱逐 | `cordon`、`r.Evicter.Evict`（`Evicter` 在 `eviction.go` 里） | 先 cordon 再驱逐；被 PDB 阻止时记为 Blocked，稍后重试 |
| ⑤ uncordon | `uncordon`、`uncordonNodes` | 只解除由本 Policy 做的 cordon |
| ⑥ 写 status | `updateStatus` | 碎片率、每个节点的 GPU 使用情况、驱逐记录 |

**几处值得注意的处理**

- 驱逐请求返回 `429` 说明被 PDB 挡住了，记为 `Blocked`，稍后重试；返回 `404` 说明 Pod 已经不存在，按已驱逐处理；其它错误直接返回，由 controller-runtime 的退避机制重试。
- 驱逐进行中时返回 `RequeueAfter: 15s`，即使没有任何事件到来，下一轮也会继续。
- 正在终止的 Pod 仍然占用 GPU，所以节点要等它们完全消失后才解除封锁。
- 只解除由本 Policy 做的封锁，判断依据是节点上是否有 `defrag.example.com/drain` 注解。人工 cordon 的节点不会被碰。
- `interesting` 把不申请扩展资源的 Pod 事件过滤掉，避免普通 Pod 的频繁变化不断触发调谐。

## 4.8 单元测试

三个测试文件在参考工程里，运行方式是 `go test ./api/... ./internal/...`，9 个测试函数全部通过：

| 文件 | 测试内容 |
|---|---|
| `internal/controller/defrag/plan_test.go` | 规划算法的 5 个场景：清空使用最少的节点、放不下时保持原状、忽略空闲和满载的节点、遵守 `maxPerNode`、不驱逐正在终止的 Pod |
| `internal/controller/defrag/gpudefragpolicy_controller_test.go` | dryRun 只出计划；驱逐时先 cordon 后 uncordon；被 PDB 挡住时报告并重试；裸 Pod 永不驱逐；删除 Policy 时解除封锁 |
| `internal/controller/oversell/oversellpolicy_controller_test.go` | 超卖的施加与幂等；节点标签变化后恢复；删除 Policy 后恢复 |

Defrag 的 Reconcile 测试用到两个技巧：用 `fake.NewClientBuilder().WithIndex(...)` 给 fake client 注册同一个索引，并用 `WithStatusSubresource` 声明 status 子资源；用一个假的 `Evicter` 代替 Eviction API。

## 4.9 没有真实 GPU 时的测试方案

**启动 Operator 的方式与 3.5 节相同**：在 WSL 里安装 CRD，在 Windows 上执行 `go run ./cmd/main.go --kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops`。Manager 保持运行，下面的命令在 WSL 里执行，`k` 代表 `kubectl --kubeconfig /root/.kube/config.gpu-ops`。

**方案一：在 kind 上模拟 GPU。** 往 Node 的 status 里写入扩展资源（第 3 章已经验证过 kubelet 不会动它），然后打标签、去掉控制面节点的 taint：

```bash
for n in gpu-ops-control-plane gpu-ops-worker; do
  k patch node $n --subresource=status --type merge \
    -p '{"status":{"capacity":{"nvidia.com/gpu":"4"},"allocatable":{"nvidia.com/gpu":"4"}}}'
done
k label node gpu-ops-control-plane gpu-ops-worker gpu=true --overwrite
k taint node gpu-ops-control-plane node-role.kubernetes.io/control-plane:NoSchedule-
k get nodes -o custom-columns='NAME:.metadata.name,GPU:.status.allocatable.nvidia\.com/gpu'
```

没有 device plugin，所以 Pod 能被调度和启动，只是拿不到真正的 GPU。测试用的镜像用 kind 节点里已有的 `registry.k8s.io/pause:3.10`，不需要访问镜像仓库。

**制造碎片布局**（利用 cordon 控制新 Pod 落在哪个节点）：

```bash
A=gpu-ops-control-plane; B=gpu-ops-worker
mk() { cat <<EOF | k apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: $1
spec:
  replicas: 1
  selector:
    matchLabels: {app: $1}
  template:
    metadata:
      labels: {app: $1}
    spec:
      containers:
      - name: main
        image: registry.k8s.io/pause:3.10
        resources:
          requests: {nvidia.com/gpu: 1}
          limits: {nvidia.com/gpu: 1}
EOF
}
k cordon $B; mk gpu-job-1; k rollout status deployment/gpu-job-1
k uncordon $B; k cordon $A
for i in 2 3 4; do mk gpu-job-$i; done
for i in 2 3 4; do k rollout status deployment/gpu-job-$i; done
k uncordon $A
```

**验证三个阶段**：

```bash
cat <<EOF | k apply -f -
apiVersion: defrag.example.com/v1
kind: GPUDefragPolicy
metadata:
  name: gpu-rules
spec:
  nodeSelector:
    gpu: "true"
  fragmentationThresholdPercent: 50
  dryRun: true
  eviction:
    enabled: false
    maxPerNode: 1
EOF
k get gpudefragpolicy gpu-rules
k get gpudefragpolicy gpu-rules -o jsonpath='{.status.evictions}{"\n"}'
```

dryRun 模式的实测输出（录制这些输出时使用的验证集群名为 `op-verify`，所以输出里的节点名与上面命令里的 `gpu-ops-*` 不同）：

```
NAME        THRESHOLD   DRYRUN   FRAGMENT   PROJECTED   READY   AGE
gpu-rules   50          true     38         0           True    6s
[{"message":"dryRun: would cordon op-verify-control-plane and evict 1 pod(s)","node":"op-verify-control-plane","phase":"Planned","pod":"default/gpu-job-1-566d956d7c-znrsq"}]
```

```bash
# 第二阶段：关闭 dryRun，但总闸仍关闭。仍然只有计划，提示信息变为 "eviction is disabled: ..."
k patch gpudefragpolicy gpu-rules --type merge -p '{"spec":{"dryRun":false,"eviction":{"enabled":false,"maxPerNode":1}}}'

# 第三阶段：打开总闸
k patch gpudefragpolicy gpu-rules --type merge -p '{"spec":{"eviction":{"enabled":true,"maxPerNode":1}}}'
```

打开总闸之后，实测整个过程不到 5 秒：控制面节点上的 Pod 被驱逐，ReplicaSet 重建的新 Pod 被调度到 worker，随后控制面节点解除封锁。最终状态：

```
NAME        THRESHOLD   DRYRUN   FRAGMENT   PROJECTED   READY   AGE
gpu-rules   50          false    0          0           True    44s

nodes=[{"draining":false,"fragmented":false,"gpuFree":4,"gpuTotal":4,"gpuUsed":0,"name":"op-verify-control-plane","usagePercent":0},
       {"draining":false,"fragmented":false,"gpuFree":0,"gpuTotal":4,"gpuUsed":4,"name":"op-verify-worker","usagePercent":100}]
```

想看到中间的 cordon 状态，可以在打开总闸之前先执行 `kubectl get nodes -w`，或者给测试 Pod 设置一个较长的 `terminationGracePeriodSeconds`。

**方案二：fake client 单元测试**，即 4.8 的内容，不需要集群。

**方案三（未验证）**：集群里装了 NVIDIA device plugin 时，以上流程不需要修改即可用于真实 GPU。
