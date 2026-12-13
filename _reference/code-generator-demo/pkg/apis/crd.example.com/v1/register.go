// Package v1 contains API Schema definitions for the crd v1 API group.
package v1 // 与 types.go 同包

import ( // 三个 k8s.io 包
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // AddToGroupVersion
	"k8s.io/apimachinery/pkg/runtime"             // runtime.Scheme、SchemeBuilder
	"k8s.io/apimachinery/pkg/runtime/schema"      // schema.GroupVersion
) // import 结束

// SchemeGroupVersion is group version used to register these objects.
var SchemeGroupVersion = schema.GroupVersion{Group: "crd.example.com", Version: "v1"} // 组.版本

// Kind takes an unqualified kind and returns back a Group qualified GroupKind.
func Kind(kind string) schema.GroupKind { // "Foo" → crd.example.com/Foo
	return SchemeGroupVersion.WithKind(kind).GroupKind() // 拼上组名
} // Kind 结束

// Resource takes an unqualified resource and returns a Group qualified GroupResource.
func Resource(resource string) schema.GroupResource { // "foos" → crd.example.com/foos
	return SchemeGroupVersion.WithResource(resource).GroupResource() // 拼上组名
} // Resource 结束

var ( // 两个注册变量
	// SchemeBuilder initializes a scheme builder.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes) // 收集 addKnownTypes
	// AddToScheme is a global function that registers this API group & version to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme // 对外提供的注册入口
) // var 结束

// Adds the list of known types to Scheme.
func addKnownTypes(scheme *runtime.Scheme) error { // 把本组的类型登记进 scheme
	scheme.AddKnownTypes(SchemeGroupVersion, // 登记这两个类型
		&Foo{},     // 主类型
		&FooList{}, // List 类型
	) // AddKnownTypes 结束
	metav1.AddToGroupVersion(scheme, SchemeGroupVersion) // 登记元数据（List 的 TypeMeta 等）
	return nil                                           // 没有错误
} // addKnownTypes 结束
