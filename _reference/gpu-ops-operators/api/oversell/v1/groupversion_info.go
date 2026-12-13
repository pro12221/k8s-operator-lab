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

// Package v1 contains API Schema definitions for the oversell v1 API group.
// +kubebuilder:object:generate=true // 让 controller-gen 为这个包生成 DeepCopy 代码
// +groupName=oversell.example.com  // 声明这个包属于哪个 API 组
package v1 // 包名 v1：API 版本号就是包名

import ( // 这个文件需要的三个 k8s.io 包
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // AddToGroupVersion
	"k8s.io/apimachinery/pkg/runtime"             // runtime.Scheme
	"k8s.io/apimachinery/pkg/runtime/schema"      // schema.GroupVersion
) // import 结束

var ( // 这个包的四个核心变量
	// SchemeGroupVersion is group version used to register these objects.
	// This name is used by applyconfiguration generators (e.g. controller-gen).
	SchemeGroupVersion = schema.GroupVersion{Group: "oversell.example.com", Version: "v1"} // 组名.版本

	// GroupVersion is an alias for SchemeGroupVersion, for backward compatibility.
	GroupVersion = SchemeGroupVersion // 同一个值的另一个名字（老代码用这个名）

	// SchemeBuilder is used to add go types to the GroupVersionKind scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(func(scheme *runtime.Scheme) error { // 收集"注册函数"的容器
		metav1.AddToGroupVersion(scheme, SchemeGroupVersion) // 把 List 类型等元数据登记进 scheme
		return nil                                           // 没有错误
	}) // 注册函数结束

	// AddToScheme adds the types in this group-version to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme // 把上面收集的函数全部执行一遍的方法
) // var 块结束
