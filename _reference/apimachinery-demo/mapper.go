package main

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// restmapper 返回一个登记了 Node 和 Pod 的 RESTMapper。
// controller-runtime 在启动时做的是同样的事，只是资源列表来自 DiscoveryClient。
func restmapper() meta.RESTMapper {
	core := schema.GroupVersion{Group: "", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core})
	mapper.Add(core.WithKind("Node"), meta.RESTScopeRoot)
	mapper.Add(core.WithKind("Pod"), meta.RESTScopeNamespace)
	return mapper
}
