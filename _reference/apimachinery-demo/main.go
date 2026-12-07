// apimachinery：课程第 15 集"api 和 apimachinery 介绍"的演示。
// 展示 TypeMeta 与 ObjectMeta、Scheme（Go 类型与 GVK 的对应）、RESTMapper（GVK 与 GVR 的对应）和编码。
// 运行：go run .
package main

import (
	"bytes"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
)

func main() {
	// ---------- 1) TypeMeta 与 ObjectMeta ----------
	// 每个 Kubernetes 对象的 Go 结构里都有这两部分，对应 YAML 里的 apiVersion/kind 和 metadata。
	node := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-01", Labels: map[string]string{"gpu": "true"}, ResourceVersion: "900"},
		Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
	}
	data, _ := json.Marshal(node)
	fmt.Printf("① 对象序列化成 JSON：\n%s\n\n", data)

	// ---------- 2) Scheme：Go 类型与 GVK 的双向对应 ----------
	scheme := runtime.NewScheme()
	// clientgoscheme 里注册了全部内置资源。
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	// 自定义资源用自己的注册函数，例如 kubebuilder 生成的代码：
	//     utilruntime.Must(oversellv1.AddToScheme(scheme))

	// Go 类型 → GVK
	gvks, _, err := scheme.ObjectKinds(node)
	fmt.Printf("② Go 类型 %T 对应的 GVK：%v（错误：%v）\n", node, gvks, err)

	// GVK → Go 类型
	podGVK := corev1.SchemeGroupVersion.WithKind("Pod")
	obj, err := scheme.New(podGVK)
	fmt.Printf("③ 由 GVK %v 创建的对象类型：%T（错误：%v）\n", podGVK, obj, err)

	// 没有注册过的类型无法识别。
	unknown := schema.GroupVersionKind{Group: "oversell.example.com", Version: "v1", Kind: "OversellPolicy"}
	fmt.Printf("④ 自定义类型 %v 是否已注册：%v\n\n", unknown, scheme.Recognizes(unknown))

	// ---------- 3) RESTMapper：GVK 与 GVR 的对应 ----------
	// 真实程序里的 RESTMapper 通过 DiscoveryClient 从 API Server 获得，这里手工登记两个资源。
	mapper := restmapper()
	nodeGVK := corev1.SchemeGroupVersion.WithKind("Node")
	mapping, err := mapper.RESTMapping(nodeGVK.GroupKind(), nodeGVK.Version)
	fmt.Printf("⑤ GVK %v 对应 GVR %v，作用域 %s\n", nodeGVK, mapping.Resource, mapping.Scope.Name())

	podGVK2 := corev1.SchemeGroupVersion.WithKind("Pod")
	mapping, err = mapper.RESTMapping(podGVK2.GroupKind(), podGVK2.Version)
	fmt.Printf("⑥ GVK %v 对应 GVR %v，作用域 %s\n", podGVK2, mapping.Resource, mapping.Scope.Name())

	// ---------- 4) 编码：序列化时自动补全 apiVersion 和 kind ----------
	plain := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}}
	withoutMeta, _ := json.Marshal(plain)
	fmt.Printf("⑦ 直接用 encoding/json 编码：%s\n", withoutMeta)

	codecs := serializer.NewCodecFactory(scheme)
	encoded := &bytes.Buffer{}
	err = codecs.LegacyCodec(corev1.SchemeGroupVersion).Encode(plain, encoded)
	fmt.Printf("   通过 CodecFactory 编码：%s（错误：%v）\n", encoded.String(), err)
}
