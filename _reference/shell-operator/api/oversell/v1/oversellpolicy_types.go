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

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// OversellPolicySpec defines the desired state of OversellPolicy.
type OversellPolicySpec struct { // 期望状态：用户想要什么
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required        // 字段必填（CRD 校验）
	// +kubebuilder:validation:MinProperties=1 // map 至少要有一个键值对
	NodeSelector map[string]string `json:"nodeSelector"` // 标签选择器：选中哪些节点

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage
	// of the physical allocatable CPU.
	// +kubebuilder:validation:Required  // 必填
	// +kubebuilder:validation:Minimum=0   // 最小 0
	// +kubebuilder:validation:Maximum=900 // 最大 900（9 倍超卖）
	CPUOvercommit int32 `json:"cpuOvercommit"` // 超卖百分比：20 表示多报 20%
} // Spec 结束

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct { // 观测状态：控制器实际看到什么
	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional // 可选字段
	MatchedNodes int32 `json:"matchedNodes"` // 命中了多少个节点

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map   // 列表按 map 方式管理
	// +listMapKey=type // map 的 key 是每个元素的 type 字段
	// +optional        // 可选
	Conditions []metav1.Condition `json:"conditions,omitempty"` // 标准的 Condition 列表
} // Status 结束

// +kubebuilder:object:root=true // 根对象：拥有 DeleteCollection 等方法，可被 List/Watch
// +kubebuilder:subresource:status // 有独立的 /status 子资源
// +kubebuilder:resource:scope=Cluster // 集群级资源（不属于任何 namespace）
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit` // kubectl get 时显示的列
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API
type OversellPolicy struct { // 自定义资源的主类型
	metav1.TypeMeta `json:",inline"` // apiVersion 和 kind；inline 表示展开到本层

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"` // 名字、namespace 等

	// spec defines the desired state of OversellPolicy
	// +required
	Spec OversellPolicySpec `json:"spec"` // 期望状态

	// status defines the observed state of OversellPolicy
	// +optional
	Status OversellPolicyStatus `json:"status,omitzero"` // 观测状态
} // OversellPolicy 结束

// +kubebuilder:object:root=true // List 也是根对象

// OversellPolicyList contains a list of OversellPolicy
type OversellPolicyList struct { // List 类型：List 接口的返回值
	metav1.TypeMeta `json:",inline"`           // apiVersion/kind
	metav1.ListMeta `json:"metadata,omitzero"` // resourceVersion 等
	Items           []OversellPolicy           `json:"items"` // 对象数组
} // List 结束

func init() { // 包初始化时自动执行
	SchemeBuilder.Register(func(s *runtime.Scheme) error { // 登记一个注册函数
		s.AddKnownTypes(SchemeGroupVersion, &OversellPolicy{}, &OversellPolicyList{}) // 把两个类型登记进 scheme
		return nil                                                                    // 没有错误
	}) // 注册函数结束
} // init 结束
