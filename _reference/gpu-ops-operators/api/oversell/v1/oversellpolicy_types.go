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

package v1 // 与 groupversion_info.go 同包

import ( // 两个 k8s.io 包
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // metav1.Condition、TypeMeta、ObjectMeta
	"k8s.io/apimachinery/pkg/runtime"             // runtime.Scheme（init 里注册类型用）
) // import 结束

const ( // 五个常量：资源名、注解名、finalizer 名
	// CPUResourceName is the extended resource that carries the oversold CPU.
	// Unit: millicores. 4000 means "4 cores' worth of CPU beyond the physical allocatable".
	CPUResourceName = "oversell.example.com/cpu" // 扩展资源的名字（写在 Node status 里）

	// MemoryResourceName is the extended resource that carries the oversold memory. Unit: bytes.
	MemoryResourceName = "oversell.example.com/memory" // 同上，内存版

	// PolicyAnnotation marks a node as managed by the OversellPolicy with that name.
	PolicyAnnotation = "oversell.example.com/policy" // 注解：值是管理这个节点的 Policy 名字

	// BaselineAnnotation records the physical allocatable (JSON) that the oversold values were computed from.
	BaselineAnnotation = "oversell.example.com/baseline" // 注解：值是超卖前的物理值（JSON）

	// Finalizer keeps the policy object alive until the controller has undone its changes on every node.
	Finalizer = "oversell.example.com/cleanup" // finalizer：删除前先撤销节点上的改动
) // 常量块结束

// Baseline is the physical allocatable that the oversold values of a node were computed from.
// The controller stores it as JSON in BaselineAnnotation.
type Baseline struct { // 存进注解的小结构体
	// cpu is the physical allocatable CPU, for example "4".
	// +kubebuilder:validation:Required // 必填
	CPU string `json:"cpu"` // 物理可分配 CPU，如 "4"

	// memory is the physical allocatable memory, for example "16256008192".
	// +kubebuilder:validation:Required // 必填
	Memory string `json:"memory"` // 物理可分配内存，字节数字符串
} // Baseline 结束

// OversellPolicySpec defines the desired state of OversellPolicy.
// The CEL rule below rejects policies that would oversell control-plane nodes.
// +kubebuilder:validation:XValidation:rule="!('node-role.kubernetes.io/control-plane' in self.nodeSelector)",message="overselling control-plane nodes is not allowed" // CEL 校验：禁止超卖控制面节点
type OversellPolicySpec struct { // 期望状态
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required        // 必填
	// +kubebuilder:validation:MinProperties=1 // 至少一个标签
	// +kubebuilder:validation:MaxProperties=10 // 最多十个标签
	NodeSelector map[string]string `json:"nodeSelector"` // 标签选择器

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage of
	// the physical allocatable CPU. 100 advertises an extra `oversell.example.com/cpu` amount
	// equal to the physical CPU (twice the CPU in total); 0 advertises nothing.
	// +kubebuilder:validation:Required  // 必填
	// +kubebuilder:validation:Minimum=0   // 最小 0
	// +kubebuilder:validation:Maximum=900 // 最大 900
	CPUOvercommit int32 `json:"cpuOvercommit"` // CPU 超卖百分比

	// memoryOvercommit is the extra memory advertised on each selected node, as a percentage
	// of the physical allocatable memory, with the same meaning as cpuOvercommit.
	// +kubebuilder:validation:Required  // 必填
	// +kubebuilder:validation:Minimum=0   // 最小 0
	// +kubebuilder:validation:Maximum=900 // 最大 900
	MemoryOvercommit int32 `json:"memoryOvercommit"` // 内存超卖百分比
} // Spec 结束

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct { // 观测状态
	// observedGeneration is the most recent generation seen by the controller.
	// +optional // 可选
	ObservedGeneration int64 `json:"observedGeneration,omitempty"` // 控制器处理过的最新 generation

	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional // 可选
	MatchedNodes int32 `json:"matchedNodes"` // 匹配的节点数

	// oversoldNodes is the number of matched nodes that currently carry the oversold resources.
	// +optional // 可选
	OversoldNodes int32 `json:"oversoldNodes"` // 已实际打上超卖资源的节点数

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map   // 列表按 map 方式管理
	// +listMapKey=type // map 的 key 是 type 字段
	// +optional        // 可选
	Conditions []metav1.Condition `json:"conditions,omitempty"` // 标准条件列表
} // Status 结束

// +kubebuilder:object:root=true // 根对象
// +kubebuilder:subresource:status // 有 /status 子资源
// +kubebuilder:resource:scope=Cluster,path=oversellpolicies,shortName=osp // 集群级；kubectl 里可缩写为 osp
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit` // kubectl get 显示的列
// +kubebuilder:printcolumn:name="Memory-Extra",type=integer,JSONPath=`.spec.memoryOvercommit`
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Oversold",type=integer,JSONPath=`.status.oversoldNodes`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API.
type OversellPolicy struct { // 主类型
	metav1.TypeMeta `json:",inline"` // apiVersion/kind

	// metadata is a standard object metadata
	// +optional // 可选
	metav1.ObjectMeta `json:"metadata,omitzero"` // 元数据

	// spec defines the desired state of OversellPolicy
	// +required // 必填
	Spec OversellPolicySpec `json:"spec"` // 期望状态

	// status defines the observed state of OversellPolicy
	// +optional // 可选
	Status OversellPolicyStatus `json:"status,omitzero"` // 观测状态
} // OversellPolicy 结束

// +kubebuilder:object:root=true // List 也是根对象

// OversellPolicyList contains a list of OversellPolicy.
type OversellPolicyList struct { // List 类型
	metav1.TypeMeta `json:",inline"`           // apiVersion/kind
	metav1.ListMeta `json:"metadata,omitzero"` // resourceVersion 等
	Items           []OversellPolicy           `json:"items"` // 对象数组
} // List 结束

func init() { // 包初始化
	SchemeBuilder.Register(func(s *runtime.Scheme) error { // 登记注册函数
		s.AddKnownTypes(SchemeGroupVersion, &OversellPolicy{}, &OversellPolicyList{}) // 登记两个类型
		return nil                                                                    // 没有错误
	}) // 注册函数结束
} // init 结束
