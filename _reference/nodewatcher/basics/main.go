// basics：课程第 04 集"RESTClient 原理"的四种客户端，按 client-go v0.36 改写。
// 不使用 Informer，直接调用 API Server。运行：go run ./basics -kubeconfig <kind 集群的 kubeconfig 文件>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

func main() {
	var kubeconfig string
	if home := homedir.HomeDir(); home != "" {
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径")
	} else {
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径")
	}
	flag.Parse()

	// rest.Config 里是 API Server 地址、认证信息和限流参数，下面四种客户端都由它创建。
	base, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "读取 kubeconfig 失败:", err)
		os.Exit(1)
	}
	ctx := context.Background()

	// 先用 Clientset 查一个节点名，后面的演示都用它。
	clientset, err := kubernetes.NewForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 clientset 失败:", err)
		os.Exit(1)
	}
	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil || len(nodes.Items) == 0 {
		fmt.Fprintln(os.Stderr, "List 节点失败:", err)
		os.Exit(1)
	}
	nodeName := nodes.Items[0].Name

	// ---------- 1. RESTClient：最基础的客户端，URL 的每一段都要自己拼 ----------
	// 请求的是 GET /api/v1/nodes/{name}，所以 GroupVersion 是核心组 v1，APIPath 是 /api。
	restConfig := rest.CopyConfig(base)
	restConfig.GroupVersion = &corev1.SchemeGroupVersion
	restConfig.NegotiatedSerializer = scheme.Codecs
	restConfig.APIPath = "/api"
	restClient, err := rest.RESTClientFor(restConfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 RESTClient 失败:", err)
		os.Exit(1)
	}
	var node corev1.Node
	if err := restClient.Get().Resource("nodes").Name(nodeName).Do(ctx).Into(&node); err != nil {
		fmt.Fprintln(os.Stderr, "RESTClient Get 失败:", err)
	} else {
		fmt.Printf("1. RESTClient      GET /api/v1/nodes/%s            cpu=%s\n", nodeName, node.Status.Allocatable.Cpu())
	}

	// ---------- 2. Clientset：内置资源的客户端集合，每种资源一个方法 ----------
	// clientset.CoreV1().Nodes().Get 内部拼出同样的 URL，并把响应解码成 *corev1.Node。
	typedNode, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Clientset Get 失败:", err)
	} else {
		fmt.Printf("2. Clientset       CoreV1().Nodes().Get(%q)       cpu=%s\n", nodeName, typedNode.Status.Allocatable.Cpu())
	}

	// ---------- 3. DynamicClient：不依赖 Go 类型，用 GVR 描述资源，可以操作任意资源（包括 CRD） ----------
	dynamicClient, err := dynamic.NewForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 dynamic client 失败:", err)
		os.Exit(1)
	}
	gvr := corev1.SchemeGroupVersion.WithResource("nodes")
	unstructuredNode, err := dynamicClient.Resource(gvr).Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "DynamicClient Get 失败:", err)
	} else {
		fmt.Printf("3. DynamicClient   Resource(nodes).Get(%q)  类型=%s\n", nodeName, unstructuredNode.GroupVersionKind())
	}

	// ---------- 4. DiscoveryClient：查询集群有哪些 API 组、资源和版本 ----------
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建 discovery client 失败:", err)
		os.Exit(1)
	}
	version, err := discoveryClient.ServerVersion()
	if err != nil {
		fmt.Fprintln(os.Stderr, "查询版本失败:", err)
	} else {
		fmt.Printf("4. DiscoveryClient 集群版本 GitVersion=%s\n", version.GitVersion)
	}
	// 每次查询都要访问 API Server，所以通常在它外面再包一层缓存（内存或磁盘）。
	cached := memory.NewMemCacheClient(discoveryClient)
	groups, err := cached.ServerGroups()
	if err != nil {
		fmt.Fprintln(os.Stderr, "查询 API 组失败:", err)
	} else {
		names := make([]string, 0, len(groups.Groups))
		for _, g := range groups.Groups {
			if g.Name == "" {
				names = append(names, `""(核心组)`)
				continue
			}
			names = append(names, g.Name)
		}
		fmt.Printf("   (带内存缓存)     集群共有 %d 个 API 组：%s ...\n", len(names), strings.Join(names[:min(3, len(names))], "、"))
	}

	// ---------- 补充：Clientset 的 List 和 Watch ----------
	fmt.Printf(">>> List：集群里有 %d 个节点；Watch 已建立，修改任意节点即可看到事件（Ctrl+C 退出）\n", len(nodes.Items))
	watcher, err := clientset.CoreV1().Nodes().Watch(ctx, metav1.ListOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Watch 失败:", err)
		os.Exit(1)
	}
	defer watcher.Stop()
	for event := range watcher.ResultChan() {
		// 出错时通道里传来的不是 Node，而是 metav1.Status，所以要做类型判断。
		if n, ok := event.Object.(*corev1.Node); ok {
			fmt.Printf("Watch: %-9s %-24s cpu=%s\n", event.Type, n.Name, n.Status.Allocatable.Cpu())
		} else {
			fmt.Printf("Watch: %-9s %+v\n", event.Type, event.Object)
		}
	}
}
