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

package v1 // defrag 组的 v1 包

import ( // 两个 k8s.io 包
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // Condition、TypeMeta、ObjectMeta
	"k8s.io/apimachinery/pkg/runtime"             // runtime.Scheme
) // import 结束

const ( // 两个常量
	// DrainAnnotation marks a node that the policy with that name has cordoned in order to empty it.
	DrainAnnotation = "defrag.example.com/drain" // 注解：这个节点正被哪个 Policy 抽空

	// Finalizer keeps the policy object alive until the controller has uncordoned every node it cordoned.
	Finalizer = "defrag.example.com/cleanup" // finalizer：删除前先解除所有 cordon
) // 常量块结束

// GPUDefragPolicySpec defines the desired state of GPUDefragPolicy.
type GPUDefragPolicySpec struct { // 期望状态
	// nodeSelector selects the GPU nodes this policy looks at. Every label must match.
	// +kubebuilder:validation:Required        // 必填
	// +kubebuilder:validation:MinProperties=1 // 至少一个标签
	// +kubebuilder:validation:MaxProperties=10 // 最多十个标签
	NodeSelector map[string]string `json:"nodeSelector"` // 标签选择器：看哪些节点

	// gpuResourceName is the extended resource that counts as one GPU.
	// +kubebuilder:validation:Required // 必填
	// +kubebuilder:default="nvidia.com/gpu" // 默认值
	// +kubebuilder:validation:Pattern=`^[a-z0-9.-]+/[a-z0-9.-]+$` // 必须形如 "组/资源名"
	GPUResourceName string `json:"gpuResourceName"` // 哪个资源算一块 GPU

	// fragmentationThresholdPercent is the GPU usage percentage below which a node with at
	// least one GPU pod counts as fragmented. 50 means "a node that uses less than half of its GPUs".
	// +kubebuilder:validation:Required  // 必填
	// +kubebuilder:validation:Minimum=1   // 最小 1
	// +kubebuilder:validation:Maximum=100 // 最大 100
	FragmentationThresholdPercent int32 `json:"fragmentationThresholdPercent"` // 碎片判定阈值

	// dryRun computes and reports the plan but never cordons a node or calls the Eviction API.
	// +optional // 可选
	// +kubebuilder:default=true // 默认 true：先只看不改
	DryRun *bool `json:"dryRun,omitempty"` // 演练模式开关

	// eviction controls real evictions. Pods are only evicted when dryRun is false
	// and eviction.enabled is true.
	// +optional // 可选
	Eviction EvictionConfig `json:"eviction,omitempty"` // 驱逐的第二个独立开关
} // Spec 结束

// EvictionConfig is the second, independent switch for real evictions.
type EvictionConfig struct { // 真驱逐的独立开关
	// enabled is the master switch for real evictions.
	// +optional // 可选
	// +kubebuilder:default=false // 默认关
	Enabled *bool `json:"enabled,omitempty"` // 总开关

	// maxPerNode is the maximum number of pods evicted from one node in a single reconcile.
	// +optional // 可选
	// +kubebuilder:default=1 // 默认一次驱逐 1 个
	// +kubebuilder:validation:Minimum=1   // 最小 1
	// +kubebuilder:validation:Maximum=50 // 最大 50
	MaxPerNode *int32 `json:"maxPerNode,omitempty"` // 单次驱逐上限
} // EvictionConfig 结束

// GPUDefragPolicyStatus defines the observed state of GPUDefragPolicy.
type GPUDefragPolicyStatus struct { // 观测状态
	// observedGeneration is the most recent generation seen by the controller.
	// +optional // 可选
	ObservedGeneration int64 `json:"observedGeneration,omitempty"` // 控制器处理过的最新 generation

	// fragmentPercent is the percentage of all GPUs on the selected nodes that sit idle on
	// fragmented nodes. 0 means every GPU is either busy or on a completely free node.
	// +optional // 可选
	FragmentPercent int32 `json:"fragmentPercent"` // 当前的碎片率

	// projectedPercent is the fragmentPercent once the current plan has been carried out.
	// +optional // 可选
	ProjectedPercent int32 `json:"projectedPercent"` // 计划执行完后的碎片率

	// nodes is the per-node GPU view of the last reconcile.
	// +listType=map   // 按 map 管理
	// +listMapKey=name // key 是 name 字段
	// +optional        // 可选
	Nodes []NodeFragmentStatus `json:"nodes,omitempty"` // 每个节点的 GPU 视图

	// evictions lists the pods that were evicted, or that would be evicted in dryRun mode.
	// +listType=map  // 按 map 管理
	// +listMapKey=pod // key 是 pod 字段
	// +optional       // 可选
	Evictions []EvictionRecord `json:"evictions,omitempty"` // 驱逐记录（含演练的"计划"）

	// conditions represent the current state of the GPUDefragPolicy resource.
	// +listType=map   // 按 map 管理
	// +listMapKey=type // key 是 type 字段
	// +optional        // 可选
	Conditions []metav1.Condition `json:"conditions,omitempty"` // 标准条件列表
} // Status 结束

// NodeFragmentStatus is the GPU view of one node.
type NodeFragmentStatus struct { // 一个节点的 GPU 状态
	// name is the node name.
	// +kubebuilder:validation:Required // 必填
	Name string `json:"name"` // 节点名

	// gpuTotal is the number of GPUs advertised by the node.
	// +kubebuilder:validation:Minimum=0 // 最小 0
	GPUTotal int64 `json:"gpuTotal"` // 节点上的 GPU 总数

	// gpuUsed is the number of GPUs requested by the GPU pods on the node.
	// +kubebuilder:validation:Minimum=0 // 最小 0
	GPUUsed int64 `json:"gpuUsed"` // 已被申请的 GPU 数

	// gpuFree is gpuTotal minus gpuUsed.
	// +kubebuilder:validation:Minimum=0 // 最小 0
	GPUFree int64 `json:"gpuFree"` // 空闲的 GPU 数

	// usagePercent is gpuUsed divided by gpuTotal, as a percentage.
	// +optional // 可选
	UsagePercent int32 `json:"usagePercent"` // 使用率百分比

	// fragmented is true when the node has GPU pods but its usage is below the threshold.
	// +optional // 可选
	Fragmented bool `json:"fragmented"` // 是否判定为碎片化

	// draining is true when the policy has cordoned this node in order to empty it.
	// +optional // 可选
	Draining bool `json:"draining"` // 是否正在被抽空
} // NodeFragmentStatus 结束

// EvictionRecord is the outcome for one pod in the last reconcile.
type EvictionRecord struct { // 一个 Pod 的驱逐结果
	// pod is "namespace/name".
	// +kubebuilder:validation:Required // 必填
	Pod string `json:"pod"` // "namespace/name"

	// node is the node the pod was running on.
	// +kubebuilder:validation:Required // 必填
	Node string `json:"node"` // 所在节点

	// phase is Planned (reported only), Evicted, or Blocked (a PodDisruptionBudget said no).
	// +kubebuilder:validation:Enum=Planned;Evicted;Blocked // 只能是这三个值
	Phase string `json:"phase"` // Planned=只计划 / Evicted=已驱逐 / Blocked=PDB 拦截

	// message explains the phase.
	// +optional // 可选
	Message string `json:"message,omitempty"` // 补充说明
} // EvictionRecord 结束

// +kubebuilder:object:root=true // 根对象
// +kubebuilder:subresource:status // 有 /status 子资源
// +kubebuilder:resource:scope=Cluster,path=gpudefragpolicies,shortName=gdp // 集群级；缩写 gdp
// +kubebuilder:printcolumn:name="Threshold",type=integer,JSONPath=`.spec.fragmentationThresholdPercent` // kubectl get 的列
// +kubebuilder:printcolumn:name="DryRun",type=boolean,JSONPath=`.spec.dryRun`
// +kubebuilder:printcolumn:name="Fragment",type=integer,JSONPath=`.status.fragmentPercent`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedPercent`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// GPUDefragPolicy is the Schema for the gpudefragpolicies API.
type GPUDefragPolicy struct { // 主类型
	metav1.TypeMeta `json:",inline"` // apiVersion/kind

	// metadata is a standard object metadata
	// +optional // 可选
	metav1.ObjectMeta `json:"metadata,omitzero"` // 元数据

	// spec defines the desired state of GPUDefragPolicy
	// +required // 必填
	Spec GPUDefragPolicySpec `json:"spec"` // 期望状态

	// status defines the observed state of GPUDefragPolicy
	// +optional // 可选
	Status GPUDefragPolicyStatus `json:"status,omitzero"` // 观测状态
} // GPUDefragPolicy 结束

// +kubebuilder:object:root=true // List 也是根对象

// GPUDefragPolicyList contains a list of GPUDefragPolicy.
type GPUDefragPolicyList struct { // List 类型
	metav1.TypeMeta `json:",inline"`           // apiVersion/kind
	metav1.ListMeta `json:"metadata,omitzero"` // resourceVersion 等
	Items           []GPUDefragPolicy          `json:"items"` // 对象数组
} // List 结束

func init() { // 包初始化
	SchemeBuilder.Register(func(s *runtime.Scheme) error { // 登记注册函数
		s.AddKnownTypes(SchemeGroupVersion, &GPUDefragPolicy{}, &GPUDefragPolicyList{}) // 登记两个类型
		return nil                                                                      // 没有错误
	}) // 注册函数结束
} // init 结束
