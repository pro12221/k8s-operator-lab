// apimachinery：课程第 15 集"api 和 apimachinery 介绍"的演示。
// 展示 TypeMeta 与 ObjectMeta、Scheme（Go 类型与 GVK 的对应）、RESTMapper（GVK 与 GVR 的对应）和编码。
// 运行：go run .
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"bytes"         // bytes.Buffer：当编码输出容器
	"encoding/json" // json.Marshal：对比"普通 JSON 编码"
	"fmt"           // 输出
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                         // Node、Pod、SchemeGroupVersion
	"k8s.io/apimachinery/pkg/api/resource"              // resource.MustParse：解析 CPU 数量
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"       // TypeMeta、ObjectMeta
	"k8s.io/apimachinery/pkg/runtime"                   // runtime.Scheme：类型注册表
	"k8s.io/apimachinery/pkg/runtime/schema"            // GVK、GVR 的类型
	"k8s.io/apimachinery/pkg/runtime/serializer"        // CodecFactory：按 scheme 编码
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"  // utilruntime.Must
	clientgoscheme "k8s.io/client-go/kubernetes/scheme" // 内置资源的注册函数
) // import 结束

func main() { // 程序入口
	// ---------- 1) TypeMeta 与 ObjectMeta ----------
	// 每个 Kubernetes 对象的 Go 结构里都有这两部分，对应 YAML 里的 apiVersion/kind 和 metadata。
	node := &corev1.Node{ // 复合字面量构造一个节点
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},                                                     // 它是什么（apiVersion/kind）
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-01", Labels: map[string]string{"gpu": "true"}, ResourceVersion: "900"}, // 它是谁
		Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},    // 它的内容
	} // Node 字面量结束
	data, _ := json.Marshal(node)              // 序列化；_ 丢弃错误（这个对象一定能序列化）
	fmt.Printf("① 对象序列化成 JSON：\n%s\n\n", data) // 打印 JSON

	// ---------- 2) Scheme：Go 类型与 GVK 的双向对应 ----------
	scheme := runtime.NewScheme() // 新建一个空的类型注册表
	// clientgoscheme 里注册了全部内置资源。
	utilruntime.Must(clientgoscheme.AddToScheme(scheme)) // Must：注册失败直接 panic
	// 自定义资源用自己的注册函数，例如 kubebuilder 生成的代码：
	//     utilruntime.Must(oversellv1.AddToScheme(scheme))

	// Go 类型 → GVK
	gvks, _, err := scheme.ObjectKinds(node)                      // 查这个对象对应的 GVK（可能有多个）
	fmt.Printf("② Go 类型 %T 对应的 GVK：%v（错误：%v）\n", node, gvks, err) // %T 打印类型

	// GVK → Go 类型
	podGVK := corev1.SchemeGroupVersion.WithKind("Pod")            // 核心组 v1 的 Pod
	obj, err := scheme.New(podGVK)                                 // 按 GVK 造一个空对象
	fmt.Printf("③ 由 GVK %v 创建的对象类型：%T（错误：%v）\n", podGVK, obj, err) // 应该是 *corev1.Pod

	// 没有注册过的类型无法识别。
	unknown := schema.GroupVersionKind{Group: "oversell.example.com", Version: "v1", Kind: "OversellPolicy"} // 一个没注册的 GVK
	fmt.Printf("④ 自定义类型 %v 是否已注册：%v\n\n", unknown, scheme.Recognizes(unknown))                               // false

	// ---------- 3) RESTMapper：GVK 与 GVR 的对应 ----------
	// 真实程序里的 RESTMapper 通过 DiscoveryClient 从 API Server 获得，这里手工登记两个资源。
	mapper := restmapper()                                                                     // mapper.go 里定义的函数
	nodeGVK := corev1.SchemeGroupVersion.WithKind("Node")                                      // Node 的 GVK
	mapping, err := mapper.RESTMapping(nodeGVK.GroupKind(), nodeGVK.Version)                   // 查 Node 的 REST 映射
	fmt.Printf("⑤ GVK %v 对应 GVR %v，作用域 %s\n", nodeGVK, mapping.Resource, mapping.Scope.Name()) // nodes + root

	podGVK2 := corev1.SchemeGroupVersion.WithKind("Pod")                                       // Pod 的 GVK（名字带 2 是因为上面用过 podGVK）
	mapping, err = mapper.RESTMapping(podGVK2.GroupKind(), podGVK2.Version)                    // 查 Pod 的映射（= 复用变量）
	fmt.Printf("⑥ GVK %v 对应 GVR %v，作用域 %s\n", podGVK2, mapping.Resource, mapping.Scope.Name()) // pods + namespace

	// ---------- 4) 编码：序列化时自动补全 apiVersion 和 kind ----------
	plain := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}} // 没填 TypeMeta 的 Pod
	withoutMeta, _ := json.Marshal(plain)                                                   // 普通 JSON：没有 apiVersion/kind
	fmt.Printf("⑦ 直接用 encoding/json 编码：%s\n", withoutMeta)                                  // 输出里没有 apiVersion 和 kind

	codecs := serializer.NewCodecFactory(scheme)                               // 由 scheme 造编解码器工厂
	encoded := &bytes.Buffer{}                                                 // 输出容器
	err = codecs.LegacyCodec(corev1.SchemeGroupVersion).Encode(plain, encoded) // 编码：自动补全 TypeMeta
	fmt.Printf("   通过 CodecFactory 编码：%s（错误：%v）\n", encoded.String(), err)     // 对照 ⑦
} // main 结束
