// basics：课程第 04 集"RESTClient 原理"的四种客户端，按 client-go v0.36 改写。
// 不使用 Informer，直接调用 API Server。运行：go run ./basics -kubeconfig <kind 集群的 kubeconfig 文件>
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context"       // ctx：每个请求都要带
	"flag"          // 解析 -kubeconfig 参数
	"fmt"           // 输出
	"os"            // stderr、退出码
	"path/filepath" // filepath.Join：拼出默认 kubeconfig 路径
	"strings"       // strings.Join：拼接 API 组名字
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                   // Node 对象和核心组的 GroupVersion
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // ListOptions、GetOptions
	"k8s.io/client-go/discovery"                  // DiscoveryClient
	"k8s.io/client-go/discovery/cached/memory"    // 带内存缓存的 DiscoveryClient
	"k8s.io/client-go/dynamic"                    // DynamicClient
	"k8s.io/client-go/kubernetes"                 // Clientset（内置资源的客户端集合）
	"k8s.io/client-go/kubernetes/scheme"          // 编解码器：RESTClient 解码响应用
	"k8s.io/client-go/rest"                       // rest.Config、RESTClient
	"k8s.io/client-go/tools/clientcmd"            // 从 kubeconfig 文件构造 rest.Config
	"k8s.io/client-go/util/homedir"               // 找到用户主目录
) // import 结束

func main() { // 程序入口
	var kubeconfig string                      // kubeconfig 文件路径
	if home := homedir.HomeDir(); home != "" { // if 的初始化语句：能找到主目录就
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径") // 默认 ~/.kube/config
	} else { // 找不到主目录（极少见）
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径") // 默认为空，必须显式传
	} // if 结束
	flag.Parse() // 解析命令行参数

	// rest.Config 里是 API Server 地址、认证信息和限流参数，下面四种客户端都由它创建。
	base, err := clientcmd.BuildConfigFromFlags("", kubeconfig) // 读 kubeconfig → rest.Config
	if err != nil {                                             // 文件不存在或格式不对
		fmt.Fprintln(os.Stderr, "读取 kubeconfig 失败:", err) // 错误写到 stderr
		os.Exit(1)                                        // 退出码 1
	} // if 结束
	ctx := context.Background() // 演示程序用空 ctx

	// 先用 Clientset 查一个节点名，后面的演示都用它。
	clientset, err := kubernetes.NewForConfig(base) // 四种客户端之一：Clientset
	if err != nil {                                 // 构造失败（配置不合法）
		fmt.Fprintln(os.Stderr, "创建 clientset 失败:", err) // 错误写到 stderr
		os.Exit(1)                                       // 退出码 1
	} // if 结束
	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{}) // List 全部节点
	if err != nil || len(nodes.Items) == 0 {                                 // 出错或集群没有节点
		fmt.Fprintln(os.Stderr, "List 节点失败:", err) // 打印原因
		os.Exit(1)                                 // 退出码 1
	} // if 结束
	nodeName := nodes.Items[0].Name // 拿第一个节点的名字给后面用

	// ---------- 1. RESTClient：最基础的客户端，URL 的每一段都要自己拼 ----------
	// 请求的是 GET /api/v1/nodes/{name}，所以 GroupVersion 是核心组 v1，APIPath 是 /api。
	restConfig := rest.CopyConfig(base)                  // 复制一份，避免改到共享的 base
	restConfig.GroupVersion = &corev1.SchemeGroupVersion // 告诉客户端对象的组/版本：v1
	restConfig.NegotiatedSerializer = scheme.Codecs      // 用 client-go 内置的编解码器解码响应
	restConfig.APIPath = "/api"                          // 核心组的路径前缀是 /api（其他组是 /apis）
	restClient, err := rest.RESTClientFor(restConfig)    // 由配置构造 RESTClient
	if err != nil {                                      // 配置缺字段时会在这里报错
		fmt.Fprintln(os.Stderr, "创建 RESTClient 失败:", err) // 打印原因
		os.Exit(1)                                        // 退出码 1
	} // if 结束
	var node corev1.Node                                                                          // 存放解码结果的变量
	if err := restClient.Get().Resource("nodes").Name(nodeName).Do(ctx).Into(&node); err != nil { // 一段一段拼 URL，最后 Into 解码
		fmt.Fprintln(os.Stderr, "RESTClient Get 失败:", err) // 请求失败（网络或 404）
	} else { // 成功
		fmt.Printf("1. RESTClient      GET /api/v1/nodes/%s            cpu=%s\n", nodeName, node.Status.Allocatable.Cpu()) // 打印可分配 CPU
	} // if/else 结束

	// ---------- 2. Clientset：内置资源的客户端集合，每种资源一个方法 ----------
	// clientset.CoreV1().Nodes().Get 内部拼出同样的 URL，并把响应解码成 *corev1.Node。
	typedNode, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{}) // 类型安全的一行调用
	if err != nil {                                                                      // Get 失败
		fmt.Fprintln(os.Stderr, "Clientset Get 失败:", err) // 打印原因
	} else { // 成功：打印与 RESTClient 相同的信息
		fmt.Printf("2. Clientset       CoreV1().Nodes().Get(%q)       cpu=%s\n", nodeName, typedNode.Status.Allocatable.Cpu()) // %q 带引号
	} // if/else 结束

	// ---------- 3. DynamicClient：不依赖 Go 类型，用 GVR 描述资源，可以操作任意资源（包括 CRD） ----------
	dynamicClient, err := dynamic.NewForConfig(base) // 由同一个 rest.Config 构造
	if err != nil {                                  // 构造失败
		fmt.Fprintln(os.Stderr, "创建 dynamic client 失败:", err) // 打印原因
		os.Exit(1)                                            // 退出码 1
	} // if 结束
	gvr := corev1.SchemeGroupVersion.WithResource("nodes")                                       // GVR = 组 + 版本 + 资源复数名
	unstructuredNode, err := dynamicClient.Resource(gvr).Get(ctx, nodeName, metav1.GetOptions{}) // 返回 Unstructured：map 形式的对象
	if err != nil {                                                                              // Get 失败
		fmt.Fprintln(os.Stderr, "DynamicClient Get 失败:", err) // 打印原因
	} else { // 成功
		fmt.Printf("3. DynamicClient   Resource(nodes).Get(%q)  类型=%s\n", nodeName, unstructuredNode.GroupVersionKind()) // 打印对象的 GVK
	} // if/else 结束

	// ---------- 4. DiscoveryClient：查询集群有哪些 API 组、资源和版本 ----------
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(base) // 第四种客户端
	if err != nil {                                                     // 构造失败
		fmt.Fprintln(os.Stderr, "创建 discovery client 失败:", err) // 打印原因
		os.Exit(1)                                              // 退出码 1
	} // if 结束
	version, err := discoveryClient.ServerVersion() // 查集群版本
	if err != nil {                                 // 查询失败
		fmt.Fprintln(os.Stderr, "查询版本失败:", err) // 打印原因
	} else { // 成功
		fmt.Printf("4. DiscoveryClient 集群版本 GitVersion=%s\n", version.GitVersion) // 如 v1.36.4
	} // if/else 结束
	// 每次查询都要访问 API Server，所以通常在它外面再包一层缓存（内存或磁盘）。
	cached := memory.NewMemCacheClient(discoveryClient) // 包一层内存缓存
	groups, err := cached.ServerGroups()                // 查全部 API 组
	if err != nil {                                     // 查询失败
		fmt.Fprintln(os.Stderr, "查询 API 组失败:", err) // 打印原因
	} else { // 成功
		names := make([]string, 0, len(groups.Groups)) // 收集组名
		for _, g := range groups.Groups {              // 遍历每个组
			if g.Name == "" { // 核心组的名字是空字符串
				names = append(names, `""(核心组)`) // 反引号字符串：内部的双引号不用转义
				continue                         // 跳过后面的 append
			} // if 结束
			names = append(names, g.Name) // 普通组：直接加名字
		} // for 结束
		fmt.Printf("   (带内存缓存)     集群共有 %d 个 API 组：%s ...\n", len(names), strings.Join(names[:min(3, len(names))], "、")) // min 是 1.21+ 的内置函数
	} // if/else 结束

	// ---------- 补充：Clientset 的 List 和 Watch ----------
	fmt.Printf(">>> List：集群里有 %d 个节点；Watch 已建立，修改任意节点即可看到事件（Ctrl+C 退出）\n", len(nodes.Items)) // 输出提示
	watcher, err := clientset.CoreV1().Nodes().Watch(ctx, metav1.ListOptions{})              // 建立事件流
	if err != nil {                                                                          // Watch 建立失败
		fmt.Fprintln(os.Stderr, "Watch 失败:", err) // 打印原因
		os.Exit(1)                                // 退出码 1
	} // if 结束
	defer watcher.Stop()                      // 程序退出时关闭事件流
	for event := range watcher.ResultChan() { // range 一个 channel：每来一个事件执行一次循环体
		// 出错时通道里传来的不是 Node，而是 metav1.Status，所以要做类型判断。
		if n, ok := event.Object.(*corev1.Node); ok { // 带检查的断言：ok=false 说明是错误对象
			fmt.Printf("Watch: %-9s %-24s cpu=%s\n", event.Type, n.Name, n.Status.Allocatable.Cpu()) // 正常事件
		} else { // 不是 Node
			fmt.Printf("Watch: %-9s %+v\n", event.Type, event.Object) // %+v 把结构体整个打出来
		} // if/else 结束
	} // for 结束（通道关闭时退出）
} // main 结束
