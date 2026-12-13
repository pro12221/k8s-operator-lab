package v1 // API 类型所在包（课程 12 集的 CRD 类型，手写）

import ( // 一个 k8s.io 包
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // TypeMeta、ObjectMeta、ListMeta
) // import 结束

// +genclient // 让 client-gen 为这个类型生成客户端方法
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object // 让 deepcopy-gen 生成 Object 接口的实现

// Foo is a specification for a Foo resource
type Foo struct { // 自定义资源的主类型
	metav1.TypeMeta   `json:",inline"`            // apiVersion/kind
	metav1.ObjectMeta `json:"metadata,omitempty"` // 名字、namespace 等

	Spec   FooSpec   `json:"spec"`   // 期望状态
	Status FooStatus `json:"status"` // 观测状态
} // Foo 结束

// FooSpec is the spec for a Foo resource
type FooSpec struct { // 期望状态
	DeploymentName string `json:"deploymentName"` // 这个 Foo 对应的 Deployment 名字
	Replicas       *int32 `json:"replicas"`       // 期望副本数（指针：nil 表示没设）
} // FooSpec 结束

// FooStatus is the status for a Foo resource
type FooStatus struct { // 观测状态
	AvailableReplicas int32 `json:"availableReplicas"` // 当前可用的副本数
} // FooStatus 结束

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object // List 也要实现 Object

// FooList is a list of Foo resources
type FooList struct { // List 类型
	metav1.TypeMeta `json:",inline"`  // apiVersion/kind
	metav1.ListMeta `json:"metadata"` // resourceVersion 等

	Items []Foo `json:"items"` // 对象数组
} // FooList 结束
