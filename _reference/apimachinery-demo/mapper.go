package main // 与 main.go 同属 package main

import ( // 两个 k8s.io 包
	"k8s.io/apimachinery/pkg/api/meta"       // meta.RESTMapper、RESTScope
	"k8s.io/apimachinery/pkg/runtime/schema" // schema.GroupVersion
) // import 结束

// restmapper 返回一个登记了 Node 和 Pod 的 RESTMapper。
// controller-runtime 在启动时做的是同样的事，只是资源列表来自 DiscoveryClient。
func restmapper() meta.RESTMapper { // 返回接口：只要会做 GVK→GVR 映射就行
	core := schema.GroupVersion{Group: "", Version: "v1"}            // 核心组：组名为空
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core}) // 登记这个组
	mapper.Add(core.WithKind("Node"), meta.RESTScopeRoot)            // Node 是集群级资源
	mapper.Add(core.WithKind("Pod"), meta.RESTScopeNamespace)        // Pod 是 namespace 级资源
	return mapper                                                    // 返回这个映射器
} // restmapper 结束
