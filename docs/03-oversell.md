# 第 3 章：项目一 Oversell Operator（对应教程第 16、19–21、23 集）

| 集 | 内容 | 在本章的位置 |
|---|---|---|
| 16 | CRD 实战 | 3.3 的 `_types.go` |
| 19–21 | Manager、Controller、Cluster/Client/Cache | 3.2 的架构图、3.3 的 Reconcile |
| 23 | Controller 实现 | 3.3 的 Reconcile 与事件映射 |

## 3.1 场景

有一批节点专门跑推理和离线任务。它们的 CPU 大部分时间是空闲的，但每个 Pod 都按自己的 request 预留了资源，调度器认为节点已经满了，新任务只能排队。目标是让这类节点额外声明（advertise）一部分 CPU 和内存，供能接受资源争抢的低优先级任务使用。

## 3.2 原理：架构与 Patch 的方向和时机

```
API Server 中的对象                         Controller（Reconcile）

OversellPolicy（用户创建的自定义资源）
   │
   │  【事件】Policy 被创建或修改，或者任何一个 Node 发生变化
   │         Controller 把需要重新处理的 Policy 的名字放进队列
   ▼
                                      ① 读取 Policy 和全部 Node        r.Get、r.List
                                         读取的是本地缓存，不访问 API Server
                                      ② 对每个匹配的 Node 计算期望值     物理可分配量 × 比例
                                      ③ 与 Node 上现有的值不同时才写回

Node                                   ▲
   ├── status.capacity        ◀───────┴──  ④ r.Status().Patch
   │                                    PATCH /api/v1/nodes/{name}/status
   │                                    写入扩展资源 oversell.example.com/cpu、oversell.example.com/memory
   ├── status.allocatable     ◀──────────  （与 capacity 相同的两个键）
   │
   └── metadata.annotations   ◀──────────  ④ r.Patch
                                        PATCH /api/v1/nodes/{name}
                                        写入 oversell.example.com/policy、oversell.example.com/baseline

                                      ⑤ 把节点数量写进 Policy 的 status   r.Status().Update
                                         UPDATE /apis/oversell.example.com/v1/oversellpolicies/{name}/status

   ▲
   │  kubelet 每 10 秒把它计算出的 cpu、memory、pods 写入 Node 的 status
      它不认识扩展资源，不会修改 oversell.example.com/* 这些键
```

| 步骤 | 读取还是写入 | 访问的是缓存还是 API Server | 对应的代码 |
|---|---|---|---|
| ① | 读 | 缓存 | `r.Get(ctx, req.NamespacedName, &policy)`、`r.List(ctx, &nodeList)` |
| ② | 计算 | 不访问 | `ensureOversold` 里的 `want` |
| ③④ | 写 | API Server | `r.Status().Patch`、`r.Patch` |
| ⑤ | 写 | API Server | `r.Status().Update` |

**Patch 的方向和时机**（时序图）：

```
用户           Controller                    API Server                  kubelet
 │ 创建 Policy     │                              │                          │
 │────────────────▶│ 【事件】Policy 进入队列        │                          │
 │                 │ ①②③ 读缓存、计算、比较          │                          │
 │                 │ ④ PATCH nodes/x/status         │  扩展资源被写入 ──────────▶│ 保留，不修改
 │                 │──────────────────────────────▶│                          │
 │                 │ ④ PATCH nodes/x（注解）          │                          │
 │                 │──────────────────────────────▶│                          │
 │                 │ ⑤ 更新 Policy 的 status          │                          │
 │                 │──────────────────────────────▶│                          │
 │                 │                               │◀────── 每 10 秒 PATCH ────│ cpu、memory、pods
 │                 │                               │─── status 变化事件 ──────▶│
 │                 │ ③ 读缓存，发现已经一致，不再写入    │                          │
```

- **Patch 的方向**：只有 Controller 往 Node 上写扩展资源和注解。kubelet 也写 Node，但写的是它自己管理的那几个键，两者修改的字段不同。
- **Patch 的时机**：Policy 被创建或修改时；Node 新增、标签变化或 status 变化时；只要 Controller 发现节点上的值与期望不一致。
- **读和写走的路径不同**：①②③ 读缓存，④⑤ 直接写 API Server。

- **Patch 的方向**：只有 Controller 往 Node 上写扩展资源和注解。kubelet 也写 Node，但写的是它自己管理的那几个键。
- **Patch 的时机**：Policy 被创建或修改时；Node 新增、标签变化或 status 变化时；Controller 发现节点上的值和期望不一致时。
- **读和写走的路径不同**：读（第 1 步）走本地缓存，写（第 3 步）直接发到 API Server。

### 为什么不用 Mutating Webhook 拦截 kubelet 的上报

Webhook 方案的思路是配置一个 `MutatingWebhookConfiguration` 匹配 `nodes/status`，每次 kubelet 提交 status 时把 `allocatable` 改大。它的问题是把整个集群的节点心跳和这个 Webhook 绑在了一起：

1. **可用性耦合**。kubelet 每 10 秒更新一次 status。Webhook 挂了或者响应慢，在 `failurePolicy: Fail` 下所有节点的 status 更新都会失败，节点心跳超时后被标记为 NotReady，Pod 会被驱逐。
2. **启动顺序上的循环依赖**。Webhook 本身是一个 Pod，它需要节点 Ready 才能运行；而节点的注册和 status 上报又要经过这个 Webhook。
3. **修改的是补丁请求**。kubelet 发送的是 strategic merge patch，Webhook 需要正确处理这类请求体。
4. **延迟和权限**。每次心跳都多一跳网络，Webhook 还需要证书和被 API Server 访问的网络通路。

Controller 方案是“最终一致”的：Controller 挂了，只是超卖量暂时不再更新，节点心跳不受影响。

**v1.36 参照：MutatingAdmissionPolicy 已 GA**（KEP-3962）。它用 CEL 表达式直接在 API Server 进程内完成改写，不需要部署和管理 Webhook，上面第 1、2、4 点风险不存在了。但它仍然是“每次写入都拦截”的模型，对 Node status 这种高频写入依然是在和 kubelet 逐次对抗。它更适合用来改写你自己的自定义资源的入参。

在 kind v1.36.4 上确认：`kubectl api-resources --api-group=admissionregistration.k8s.io` 列出了 `mutatingadmissionpolicies` 和 `mutatingadmissionpolicybindings`，版本都是 `admissionregistration.k8s.io/v1`，特性门控 `MutatingAdmissionPolicy` 默认开启。下面的例子用它在 API Server 内部给 Demo 资源自动加上一个标签，并且已经在集群上实际验证：

```yaml
# MutatingAdmissionPolicy 示例：给 Demo 资源自动加上一个标签。
# 用法：kubectl apply -f mutating-admission-policy.yaml -f mutating-admission-policy-binding.yaml
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingAdmissionPolicy
metadata:
  name: demo-policy.example.com
spec:
  failurePolicy: Fail
  # 这个字段是必填的。Never 表示只执行一次；IfNeeded 表示后面的准入策略修改了对象时可以再次执行。
  reinvocationPolicy: Never
  matchConstraints:
    resourceRules:
    - apiGroups:   ["example.com"]
      apiVersions: ["v1"]
      operations:  ["CREATE", "UPDATE"]
      resources:   ["demos"]
  mutations:
  - patchType: ApplyConfiguration
    applyConfiguration:
      # CEL 表达式：返回要合并到对象上的内容。
      # 嵌套字段必须写成"从根类型出发的路径"，例如 Object.metadata{...}、Object.spec{...}；
      # 写成 Object{metadata: Object{...}} 会被 API Server 以类型不匹配拒绝。
      expression: >-
        Object{
          metadata: Object.metadata{
            labels: {"example.com/managed": "true"}
          }
        }
```

策略需要通过绑定才会生效：

```yaml
# 把上面的策略绑定到集群：没有绑定的策略不会生效。
# MutatingAdmissionPolicyBinding 只有两个主要字段：policyName 和可选的 matchResources。
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingAdmissionPolicyBinding
metadata:
  name: demo-binding.example.com
spec:
  policyName: demo-policy.example.com
```

```bash
kubectl apply -f mutating-admission-policy.yaml -f mutating-admission-policy-binding.yaml
kubectl apply -f cr.yaml
kubectl get dm crd-demo -o jsonpath='{.metadata.labels}{"\n"}'
```

实际输出：

```
{"example.com/managed":"true"}
```

验证过程中遇到两个问题，都值得记住：

1. `spec.reinvocationPolicy` 是必填字段，漏掉时 API Server 返回 `spec.reinvocationPolicy: Required value`。
2. CEL 表达式里的嵌套字段必须写成从根类型出发的路径，例如 `Object.metadata{...}`。第一次写成 `Object{metadata: Object{...}}` 时，API Server 返回 `type mismatch: unexpected type name "Object", expected "Object.metadata"`。因为设置了 `failurePolicy: Fail`，这个错误表达式会让 Demo 资源的创建请求全部被拒绝。所以在集群里启用这类策略之前，先用 `kubectl apply --dry-run=server` 检查表达式。

课程第 22、24 集使用的 Mutating Webhook 需要运行一个 Webhook Server、配置证书、在 `MutatingWebhookConfiguration` 里登记。如果只是给自己的自定义资源填写默认值或补充标签，v1.36 上优先考虑 `MutatingAdmissionPolicy`；需要对 Node status 这类内置资源做复杂计算时，使用 Controller 加 Patch。

### 关键发现：不能直接改 `allocatable` 里的 cpu 和 memory

这是先读 kubelet 1.36 源码、再在真实集群上验证得到的结论，和直觉相反：

| 实验（kind v1.36.4，kubelet 1.36.4） | 操作 | 结果 |
|---|---|---|
| 1 | 把 `allocatable.cpu` 从 4 改成 16 | **11 秒后被 kubelet 改回 4** |
| 2 | 在 `capacity` 和 `allocatable` 里同时加扩展资源 `example.com/test-res=7` | 一直保留 |
| 3 | 只在 `allocatable` 里加扩展资源 | 25 秒内被 kubelet 删除 |
| 4 | 重启 kubelet | 实验 2 加的扩展资源仍然保留 |

原因在 kubelet 的代码里（`release-1.36` 分支）：

- `pkg/kubelet/kubelet_node_status.go` 的 `tryUpdateNodeStatus` 每 10 秒运行一次。它从本地缓存取出 Node，用本机的机器信息重新计算 cpu、memory、pods 的 capacity 和 allocatable，再调用 `nodeStatusHasChanged` 比较。只要有差异，就用 `PatchNodeStatus` 写回去。
- `staging/src/k8s.io/component-helpers/node/util/status.go` 的 `PatchNodeStatus` 用 `CreateTwoWayMergePatch` 比较“缓存里的 Node”和“重新计算后的 Node”，把差异作为 strategic merge patch 发到 `nodes/{name}/status`。
- 所以 Controller 改了 `allocatable.cpu`，kubelet 在下一轮同步时发现“和我算的不一样”，就把它覆盖掉。
- `pkg/kubelet/nodestatus/setters.go` 的 `MachineInfo` 在设置 capacity 时只覆盖它能从机器信息得到的键，注释里写明是为了避免覆盖“opaque resources”。它还会把“capacity 里已经不存在的扩展资源”从 allocatable 里删掉。这解释了实验 2 和 3。

### 正确的设计

1. 把超卖量写成两个扩展资源 `oversell.example.com/cpu` 和 `oversell.example.com/memory`，同时写进 `status.capacity` 和 `status.allocatable`。kubelet 不认识这两个键，不会动它们。这也是 Koordinator 的 `koordinator.sh/batch-cpu` 采用的做法。
2. 扩展资源的值只能是整数。所以 CPU 用毫核作单位（4000 表示 4 核的量），内存用字节。
3. 用注解记录两件事：这个节点归哪个 Policy 管理（`oversell.example.com/policy`），以及计算时的物理可分配量（`oversell.example.com/baseline`）。
4. 给 Policy 加 finalizer，保证删除 Policy 之前先把节点恢复原状。

**与课程作业要求的对应关系。** 作业要求的三项做法全部保留，另有一处与直觉不同的调整：

| 要求 | 在代码里的实现 |
|---|---|
| 用 Annotation 记录原始 allocatable，保证幂等 | 注解 `oversell.example.com/baseline` 记录计算时的物理 CPU 和内存。每次调谐都从这个基线计算期望值，所以重复执行多少次，结果都相同 |
| 用 `client.MergeFrom` 做 patch，避免与 kubelet 冲突 | `before := client.MergeFrom(node.DeepCopy())`，修改之后调用 `r.Status().Patch` 和 `r.Patch`。patch 里只包含改动过的字段，并且不携带 `resourceVersion` 做前提条件，所以 kubelet 同时写入其他字段不会导致 409 冲突 |
| 处理缓存不一致 | `rememberWrite` 记下每次写入之后 API Server 返回的 `resourceVersion`；`cacheHasWrite` 在调谐时比较缓存里 Node 的 `resourceVersion`，缓存还没有看到这次写入时返回“稍后再来” |
| 调整：不直接修改 `allocatable` 里的 cpu 和 memory | 实测 kubelet 会在 11 秒内把它改回去（上面的实验 1）。所以超卖量写成扩展资源，记录基线和做 patch 的方式不变 |

**v1.36 关联：DRA。** v1.36 里 `DRAExtendedResource` 进入 beta，DRA 驱动可以接管 `nvidia.com/gpu` 这类扩展资源；`DRAPartitionableDevices`（把一张物理 GPU 切成多个逻辑实例）和 `DRADeviceTaints` 也进入 beta；`DRANodeAllocatableResources`（用 DRA 的方式管理 CPU 和内存分配）是 alpha。方向是让“节点上有什么可用资源”逐渐由 DRA 驱动声明。对 CPU 和内存超卖来说，目前最稳妥的仍然是扩展资源。

在 kind v1.36.4 上查看这些特性门控的实际状态（`kubectl get --raw /metrics | grep kubernetes_feature_enabled`）：

| 特性门控 | 默认状态 | 含义 |
|---|---|---|
| `DRAExtendedResource` | 开启 | DRA 驱动可以像 device plugin 一样提供 `nvidia.com/gpu` 这样的扩展资源 |
| `DRAPartitionableDevices` | 开启 | 一张物理 GPU 可以划分成多个可以单独分配的设备 |
| `DRADeviceTaints` | 开启 | 可以像节点的 taint 一样，给单个设备打上污点 |
| `DRANodeAllocatableResources` | 关闭 | 用 DRA 的方式管理 CPU 和内存的分配，目前还是 alpha |

这些能力都需要集群里安装 DRA 驱动才能使用，kind 集群里没有 GPU，所以本教程的两个项目都不依赖它们。

## 3.3 代码

以下文件省略了脚手架生成的 15 行 Apache License 文件头。

**`api/oversell/v1/oversellpolicy_types.go`**

```go
package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// CPUResourceName is the extended resource that carries the oversold CPU.
	// Unit: millicores. 4000 means "4 cores' worth of CPU beyond the physical allocatable".
	CPUResourceName = "oversell.example.com/cpu"

	// MemoryResourceName is the extended resource that carries the oversold memory. Unit: bytes.
	MemoryResourceName = "oversell.example.com/memory"

	// PolicyAnnotation marks a node as managed by the OversellPolicy with that name.
	PolicyAnnotation = "oversell.example.com/policy"

	// BaselineAnnotation records the physical allocatable (JSON) that the oversold values were computed from.
	BaselineAnnotation = "oversell.example.com/baseline"

	// Finalizer keeps the policy object alive until the controller has undone its changes on every node.
	Finalizer = "oversell.example.com/cleanup"
)

// Baseline is the physical allocatable that the oversold values of a node were computed from.
// The controller stores it as JSON in BaselineAnnotation.
type Baseline struct {
	// cpu is the physical allocatable CPU, for example "4".
	// +kubebuilder:validation:Required
	CPU string `json:"cpu"`

	// memory is the physical allocatable memory, for example "16256008192".
	// +kubebuilder:validation:Required
	Memory string `json:"memory"`
}

// OversellPolicySpec defines the desired state of OversellPolicy.
// The CEL rule below rejects policies that would oversell control-plane nodes.
// +kubebuilder:validation:XValidation:rule="!('node-role.kubernetes.io/control-plane' in self.nodeSelector)",message="overselling control-plane nodes is not allowed"
type OversellPolicySpec struct {
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=10
	NodeSelector map[string]string `json:"nodeSelector"`

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage of
	// the physical allocatable CPU. 100 advertises an extra `oversell.example.com/cpu` amount
	// equal to the physical CPU (twice the CPU in total); 0 advertises nothing.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	CPUOvercommit int32 `json:"cpuOvercommit"`

	// memoryOvercommit is the extra memory advertised on each selected node, as a percentage
	// of the physical allocatable memory, with the same meaning as cpuOvercommit.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	MemoryOvercommit int32 `json:"memoryOvercommit"`
}

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct {
	// observedGeneration is the most recent generation seen by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional
	MatchedNodes int32 `json:"matchedNodes"`

	// oversoldNodes is the number of matched nodes that currently carry the oversold resources.
	// +optional
	OversoldNodes int32 `json:"oversoldNodes"`

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,path=oversellpolicies,shortName=osp
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit`
// +kubebuilder:printcolumn:name="Memory-Extra",type=integer,JSONPath=`.spec.memoryOvercommit`
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Oversold",type=integer,JSONPath=`.status.oversoldNodes`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API.
type OversellPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of OversellPolicy
	// +required
	Spec OversellPolicySpec `json:"spec"`

	// status defines the observed state of OversellPolicy
	// +optional
	Status OversellPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// OversellPolicyList contains a list of OversellPolicy.
type OversellPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []OversellPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &OversellPolicy{}, &OversellPolicyList{})
		return nil
	})
}
```

**`internal/controller/oversell/oversellpolicy_controller.go`**

代码注释里的【①】到【⑤】与 3.2 节架构图里的步骤编号一一对应，【事件】表示把 Node 的变化转换成"哪些 Policy 需要重新调谐"。

```go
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
```

**RBAC**：上面的标记生成的 `config/rbac/role.yaml` 里，与 Node 有关的两条规则是：

```yaml
- apiGroups: [""]
  resources: ["nodes"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["nodes/status"]
  verbs: ["get", "patch"]
```

| 图中的步骤 | 代码位置 | 说明 |
|---|---|---|
| ① 读取 Policy 和全部 Node | `Reconcile` 开头的 `r.Get` 和 `r.List` | 都读缓存 |
| ② 计算期望值 | `ensureOversold` 里的 `want` | 以 kubelet 上报的物理量为基线 |
| ③④ 写回 Node | `ensureOversold` 里的 `r.Status().Patch` 和 `r.Patch` | status 走子资源，注解走主资源 |
| 缓存是否已经看到本次写入 | `cacheHasWrite`、`rememberWrite` | 第 1 章 1.10 节所说的缓存一致性的手工实现 |
| ⑤ 写 Policy 的 status | `updateStatus` | 内容没有变化时不写入 |
| 恢复节点 | `releaseNode`、`releaseNodes` | 节点不再匹配，或者 Policy 被删除时调用 |
| 【事件】Node 的变化如何触发调谐 | `nodesToPolicies`、`SetupWithManager` 里的 `Watches` | 把 Node 事件映射成需要重新调谐的 Policy |

## 3.4 避免冲突的方案与安全警告

**避免与 kubelet 冲突**

| 手段 | 代码里 | 解决的问题 |
|---|---|---|
| 只写 kubelet 不管理的键 | 扩展资源名 `oversell.example.com/cpu` | kubelet 每 10 秒重算 cpu、memory、pods，但不会动它不认识的键 |
| 用 merge patch，不用 update | `client.MergeFrom(node.DeepCopy())` | update 要带上 `resourceVersion`，kubelet 刚写过就会返回 409 Conflict；merge patch 只发送改动的字段，不检查版本 |
| 期望值由基线决定 | `BaselineAnnotation` | 节点上的值已经是“超卖后”的值，再乘一次比例就会叠加。所以比例永远乘在 kubelet 上报的物理量上 |
| 缓存没追上就先不写 | `cacheHasWrite` | 避免根据还没包含上一次写入的缓存重复写 |

**安全警告**

1. **超卖的是“可以争抢的资源”，不是真实资源。** 申请 `oversell.example.com/cpu` 的容器没有 cpu request，QoS 等级是 BestEffort，节点过载时最先被压缩。生产环境需要配合在节点上做 cgroup 限制的组件，或者给这类容器设置 cpu limit。
2. **扩展资源必须同时写 capacity 和 allocatable。** 只写 allocatable 会被 kubelet 删除。
3. **申请扩展资源的容器必须同时设置 limits**，这是 Kubernetes 的规定（`Limit must be set for non overcommitable resources`）。GPU 也是扩展资源，同样的规则适用于 `nvidia.com/gpu`。
4. **一个节点只交给一个 Policy 管理。** 代码里遇到“匹配本 Policy 但注解指向别的 Policy”的节点会跳过。
5. **`cpuOvercommit` 的上限是 900**，由 CRD 的校验标记保证。
6. **CEL 规则禁止对控制面节点超卖。**

## 3.5 在 kind 上验证

**启动 Operator。** 两个 Operator 在同一个 Manager 进程里运行。先在 WSL 里安装 CRD，再在 Windows 上启动 Manager：

```powershell
# 在 WSL 里执行：安装两个 CRD
kubectl --kubeconfig /root/.kube/config.gpu-ops apply -f /mnt/d/k8s-operator-lab/_reference/gpu-ops-operators/config/crd/bases/

# 在 Windows 上执行（PowerShell）
cd D:\k8s-operator-lab\_reference\gpu-ops-operators
go run ./cmd/main.go --kubeconfig D:\k8s-operator-lab\kubeconfig-gpu-ops
```

`cmd/main.go` 比脚手架生成的版本多了 2.6 节说明的 `--kubeconfig` 参数。启动成功的标志是日志里出现下面几行（时间戳省略，`...` 代表省略的字段）：

```
INFO  setup  Starting manager
INFO  starting server  {"name": "health probe", "addr": "[::]:8081"}
INFO  Starting EventSource  {"controller": "oversellpolicy", ..., "source": "kind source: *v1.Node"}
INFO  Starting EventSource  {"controller": "oversellpolicy", ..., "source": "kind source: *v1.OversellPolicy"}
INFO  Starting Controller   {"controller": "oversellpolicy", ..., "controllerKind": "OversellPolicy"}
INFO  Starting workers      {"controller": "oversellpolicy", ..., "worker count": 1}
```

`gpudefragpolicy` 控制器也有同样的四行。Manager 会一直运行，这个窗口保持打开；后面的命令都在 WSL 里执行。

**不要把第 2 章的 `shell-operator` 和这个工程的 CRD 装进同一个集群。** 两个工程都定义了 `oversellpolicies.oversell.example.com`，但字段要求不同：这个工程的 CRD 要求填写 `memoryOvercommit`，第 2 章的示例里没有这个字段。后安装的 CRD 会覆盖先安装的，于是先安装的那个工程的示例会校验失败，报 `spec.memoryOvercommit: Required value`。从第 2 章的练习转到本章时，先删除旧的 CRD（`kubectl --kubeconfig /root/.kube/config.gpu-ops delete -f /mnt/d/k8s-operator-lab/_reference/shell-operator/config/crd/bases/`），或者新建一个集群。

下面的命令在 WSL 里执行，`k` 代表 `kubectl --kubeconfig /root/.kube/config.gpu-ops`。节点名以 `gpu-ops-worker` 为例。

```bash
k label node gpu-ops-worker oversell=true --overwrite

cat <<EOF | k apply -f -
apiVersion: oversell.example.com/v1
kind: OversellPolicy
metadata:
  name: batch-nodes
spec:
  nodeSelector:
    oversell: "true"
  cpuOvercommit: 100
  memoryOvercommit: 50
EOF

k get oversellpolicy
k get node gpu-ops-worker -o jsonpath='{.status.allocatable}{"\n"}'
k get node gpu-ops-worker -o jsonpath='{.metadata.annotations}{"\n"}'
```

实测输出：

```
NAME          CPU-EXTRA   MEMORY-EXTRA   MATCHED   OVERSOLD   READY   AGE
batch-nodes   100         50             1         1          True    5s

oversell.example.com/cpu: 4k
oversell.example.com/memory: 10242322Ki
oversell.example.com/baseline: {"cpu":"4","memory":"20484644Ki"}
oversell.example.com/policy: batch-nodes
```

`oversell.example.com/cpu` 显示为 `4k`，即 4000（毫核单位），等于物理 CPU 的 100%。

再验证消费、上限和恢复：

```bash
cat <<EOF | k apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: oversell-consumer
spec:
  containers:
  - name: main
    image: registry.k8s.io/pause:3.10
    resources:
      requests:
        oversell.example.com/cpu: 2000
        oversell.example.com/memory: 2147483648
      limits:
        oversell.example.com/cpu: 2000
        oversell.example.com/memory: 2147483648
EOF

k wait --for=condition=Ready pod/oversell-consumer --timeout=45s     # 成功
# 把 cpu 的申请量改成 9999 再创建一个 Pod，它保持 Pending，事件为：
#   0/2 nodes are available: ... 2 Insufficient oversell.example.com/cpu
# 等待 35 秒后再次查看节点，扩展资源仍然存在

k delete oversellpolicy batch-nodes --wait=true
k get node gpu-ops-worker -o jsonpath='{.status.allocatable}{"\n"}'   # 两个 oversell 键和注解都已消失
```
