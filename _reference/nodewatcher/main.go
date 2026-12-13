// nodewatcher：只用 client-go（不用 controller-runtime）实现的最小 Controller。
// 启动后会打印集群里每个 Node 的 allocatable，之后 Node 有任何变化都会被 Watch 到并重新打印。
//
// 注释里的【①】~【⑧】对应第 1 章 1.1 节数据流图里的步骤编号：
//
//	① List + Watch  ② 事件入队  ③ Pop  ④ 写入缓存  ⑤ 回调 EventHandler
//	⑥ key 入队      ⑦ worker 取任务并处理   ⑧ 调谐（读缓存，必要时写 API Server）
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context"       // ctx：停止所有 goroutine
	"flag"          // 解析 -kubeconfig
	"fmt"           // 输出
	"os"            // stderr、退出码
	"os/signal"     // 把 Ctrl+C 变成 ctx 取消
	"path/filepath" // 拼默认 kubeconfig 路径
	"syscall"       // SIGTERM 常量
	"time"          // resync 周期、worker 周期
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"         // Node 对象
	"k8s.io/apimachinery/pkg/util/wait" // wait.UntilWithContext：周期执行
	"k8s.io/client-go/informers"        // SharedInformerFactory
	"k8s.io/client-go/kubernetes"       // Clientset
	"k8s.io/client-go/tools/cache"      // Indexer、EventHandler、WaitForCacheSync
	"k8s.io/client-go/tools/clientcmd"  // 读 kubeconfig
	"k8s.io/client-go/util/homedir"     // 找主目录
	"k8s.io/client-go/util/workqueue"   // 限速队列
) // import 结束

const ( // 常量块
	// fieldIndexReady 是 Indexer 里的一个"索引名"。同一个缓存可以有多个索引，按名字区分。
	fieldIndexReady = "ready" // 索引名
	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 5 // 重试上限
) // 常量块结束

func main() { // 程序入口
	// ---------- 0. 配置：RESTClient 的出厂设置（第 04 集） ----------
	var kubeconfig string                      // kubeconfig 文件路径
	if home := homedir.HomeDir(); home != "" { // 能找到主目录
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径") // 默认 ~/.kube/config
	} else { // 找不到主目录
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径") // 必须显式传
	} // if 结束
	flag.Parse() // 解析命令行

	// rest.Config 里有：API Server 地址、认证信息、限流（默认 QPS 5、Burst 10）、超时。
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig) // 读 kubeconfig → rest.Config
	if err != nil {                                               // 文件不存在或格式不对
		fmt.Fprintf(os.Stderr, "读取 kubeconfig 失败: %v\n", err) // 打印原因
		os.Exit(1)                                            // 退出码 1
	} // if 结束

	// Ctrl+C 时取消这个 ctx，所有 goroutine 借此退出。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM) // 信号 → ctx 取消
	defer stop()                                                                           // 程序退出时恢复默认信号处理

	// ---------- 1. Clientset：每种资源一个 RESTClient ----------
	// clientset 是"所有资源客户端的集合"。CoreV1().Nodes() 返回一个 NodeInterface，
	// 它的 Get/List/Watch 最终都落到同一个 RESTClient 上，只是 URL 路径不同。
	clientSet := kubernetes.NewForConfigOrDie(config) // OrDie：配置出错直接 panic（前面已经检查过）

	// ---------- 2. Informer：①②③④⑤ 都发生在它的内部 ----------
	// factory 对每种资源只创建一个 Informer；再取一次拿到的是同一个对象，所以缓存是共享的（第 08 集）。
	// 30 秒是 resync 周期：即使没有变化，也每隔 30 秒把缓存里的对象重新当成一次更新通知。
	// 它不访问 API Server，作用是让控制器定期把每个节点重新检查一遍（原因见 1.3 节末尾）。
	// 设为 0 表示不做 resync，只有节点变化时才会处理。
	factory := informers.NewSharedInformerFactory(clientSet, 30*time.Second) // 工厂 + resync 周期
	nodeInformer := factory.Core().V1().Nodes().Informer()                   // 取 Node 的 Informer

	// ---------- 3. Indexer：给缓存加一个"按 Ready 状态查"的索引（第 07 集） ----------
	// 索引必须在 Informer 启动之前添加。
	err = nodeInformer.AddIndexers(cache.Indexers{fieldIndexReady: readyIndexFunc}) // 注册索引：名字 → 索引函数
	if err != nil {                                                                 // 重名等原因会失败
		fmt.Fprintf(os.Stderr, "添加索引失败: %v\n", err) // 打印原因
		os.Exit(1)                                  // 退出码 1
	} // if 结束

	// ---------- 4. WorkQueue：带限流的延迟队列（第 09 集），⑦ 会用到 ----------
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()) // 默认限速器
	defer queue.ShutDown()                                                                              // 退出前关闭队列

	// ---------- 5. EventHandler：⑤ 回调，⑥ 把"对象事件"翻译成"入队一个 key" ----------
	_, err = nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{ // 三种事件各一个回调
		AddFunc:    func(obj interface{}) { enqueueNode(obj, queue) },          // 新增
		UpdateFunc: func(_, newObj interface{}) { enqueueNode(newObj, queue) }, // 更新：只关心新版本，_ 丢弃旧版本
		DeleteFunc: func(obj interface{}) { enqueueNode(obj, queue) },          // 删除
	}) // 结构体字面量结束
	if err != nil { // 注册失败
		fmt.Fprintf(os.Stderr, "注册 EventHandler 失败: %v\n", err) // 打印原因
		os.Exit(1)                                              // 退出码 1
	} // if 结束

	// ---------- 启动：① Reflector 开始 ListAndWatch ----------
	// Start 是非阻塞的：它为每个 Informer 启动 goroutine，运行 Reflector 和消费循环。
	factory.Start(ctx.Done()) // 传入 Done 通道：ctx 取消时 Informer 停止
	// WaitForCacheSync：阻塞直到第一批数据（List 的结果）已经写进缓存，否则 ⑧ 里的查询可能查不到。
	if !cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced) { // 返回 false 表示 ctx 先取消了
		fmt.Fprintln(os.Stderr, "等待缓存同步失败（ctx 已取消）") // 打印原因
		os.Exit(1)                                   // 退出码 1
	} // if 结束
	fmt.Println(">>> Node 缓存已同步，开始监听变化（Ctrl+C 退出）") // 输出提示

	// ---------- 6. Worker：⑦ 从队列取 key，⑧ 交给 reconcile ----------
	// 带 ctx 的周期执行函数是 wait.UntilWithContext（旧教程里的 wait.UntilContextCancel 已被移除）。
	go wait.UntilWithContext(ctx, func(ctx context.Context) { // 每秒启动一轮（上一轮结束后再启动）
		for processNext(ctx, queue, nodeInformer.GetIndexer()) { // 循环直到队列空了或关闭
		} // for 结束
	}, time.Second) // 周期 1 秒：上一轮结束后隔 1 秒再启动下一轮

	<-ctx.Done()              // 阻塞等待 Ctrl+C 或 SIGTERM
	fmt.Println(">>> 收到退出信号") // 打印退出信息
} // main 结束

// enqueueNode 是 ⑥：把一个对象变成队列里的一个 key（Node 是集群级资源，key 就是名字）。
// 入队的是"名字"而不是对象本身：处理时永远从缓存取最新版本，避免用到过期对象。
func enqueueNode(obj interface{}, queue workqueue.TypedRateLimitingInterface[string]) { // 泛型接口：队列里是 string
	// 删除事件有时拿到的是"墓碑"（Indexer 里已经没有原对象了），要把真正的对象取出来。
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok { // 带检查的断言：是墓碑吗
		obj = tombstone.Obj // 换成墓碑里包着的原对象
	} // if 结束
	key, err := cache.MetaNamespaceKeyFunc(obj) // 从对象取出 key："namespace/name" 或名字
	if err != nil {                             // 对象类型不对时会失败
		fmt.Fprintf(os.Stderr, "生成 key 失败: %v\n", err) // 打印原因
		return                                         // 这个事件无法入队，只能丢弃
	} // if 结束
	queue.Add(key) // 入队（重复 key 自动去重）
} // enqueueNode 结束

// processNext 是 ⑦：取出下一个 key，交给 reconcile；失败则限速重试。
// 返回 false 表示队列已关闭，worker 应该退出。
func processNext(ctx context.Context, queue workqueue.TypedRateLimitingInterface[string], indexer cache.Indexer) bool { // 返回值告诉调用方要不要继续
	key, quit := queue.Get() // 取一个 key；quit=true 表示队列已关闭
	if quit {                // 队列关闭
		return false // 让 worker 退出
	} // if 结束
	// Done 必须调用，告诉队列"这个 key 我处理完了"，否则它会被认为仍在处理中而无法再次入队。
	defer queue.Done(key) // 无论成功失败都要 Done

	err := reconcile(ctx, key, indexer) // 真正的处理
	switch {                            // 无表达式的 switch：按条件分支
	case err != nil: // 失败
		// 失败：AddRateLimited 按指数退避（5ms 起、最大 1000s）决定这个 key 多久之后能再次被取出。
		if queue.NumRequeues(key) < maxRetries { // 还没超过重试上限
			fmt.Printf("!! 处理 %s 失败（第 %d 次），稍后重试: %v\n", key, queue.NumRequeues(key)+1, err) // 打印第几次重试
			queue.AddRateLimited(key)                                                        // 限速重新入队
			return true                                                                      // 继续处理下一个
		} // if 结束
		fmt.Printf("!! 处理 %s 连续失败 %d 次，放弃: %v\n", key, maxRetries, err) // 超过上限：放弃
	case queue.NumRequeues(key) > 0: // 成功，而且之前失败过
		fmt.Printf("++ 处理 %s 成功（之前重试过 %d 次）\n", key, queue.NumRequeues(key)) // 打印重试了几次
	} // switch 结束
	// 成功或放弃：Forget 清掉这个 key 的失败计数，下次失败重新从 5ms 开始退避。
	queue.Forget(key) // 清失败计数
	return true       // 继续处理下一个
} // processNext 结束

// reconcile 是 ⑧"调谐"：只读本地缓存（Indexer），不请求 API Server。
// 真正的控制器在这里比较"当前状态"和"期望状态"，不一致时才通过 clientset 去写 API Server。
func reconcile(ctx context.Context, key string, indexer cache.Indexer) error { // ctx 暂时没用到，但保留以便以后写 API Server
	obj, exists, err := indexer.GetByKey(key) // 直接查缓存，不发网络请求
	if err != nil {                           // 查询出错
		return fmt.Errorf("查缓存失败: %w", err) // %w 包装错误：上层可以用 errors.Is 判断
	} // if 结束
	if !exists { // 缓存里没有了
		// 缓存里没有了：说明 Node 已被删除。队列里的 key 对应的对象可能已不存在，这是正常现象。
		fmt.Printf("-- Node %s 已删除\n", key) // 打印删除信息
		return nil                          // 不是错误
	} // if 结束
	node, ok := obj.(*corev1.Node) // 断言回节点类型
	if !ok {                       // 类型不对（缓存被别的代码写过）
		return fmt.Errorf("缓存里的对象类型不对: %T", obj) // %T 打印类型名
	} // if 结束

	allocatable := node.Status.Allocatable        // 节点的可分配资源
	ready := "Unknown"                            // 默认 Unknown
	for _, cond := range node.Status.Conditions { // 找 Ready 条件
		if cond.Type == corev1.NodeReady { // 找到了
			ready = string(cond.Status) // 用它的状态
		} // if 结束
	} // for 结束
	fmt.Printf("== Node %-22s Ready=%-7s cpu=%-6s memory=%-12s pods=%-4s resourceVersion=%s\n", // 打印一行摘要
		node.Name, ready, allocatable.Cpu().String(), allocatable.Memory().String(), allocatable.Pods().String(), node.ResourceVersion) // 打印节点的关键信息
	// v1.36：Store.LastStoreSyncResourceVersion() 返回本地缓存见过的最新 resourceVersion。
	// 把它和自己写 API Server 之后拿到的 resourceVersion 比较，就能判断"缓存是否已经看到我的写入"。
	fmt.Printf("   [缓存最新 resourceVersion=%s]\n", indexer.LastStoreSyncResourceVersion()) // 打印缓存版本

	// 按索引查询：代价只和结果数量有关，不用遍历整个缓存。
	readyNodes, err := indexer.ByIndex(fieldIndexReady, string(corev1.ConditionTrue)) // 查所有 Ready 的节点
	if err != nil {                                                                   // 索引没注册等原因
		return fmt.Errorf("按索引查询失败: %w", err) // %w 包装错误
	} // if 结束
	names := make([]string, 0, len(readyNodes)) // 收集节点名
	for _, item := range readyNodes {           // 遍历查到的节点
		names = append(names, item.(*corev1.Node).Name) // 断言后取名字
	} // for 结束
	fmt.Printf("   [索引 %s=True] 共 %d 个: %v\n", fieldIndexReady, len(readyNodes), names) // 打印索引查询结果
	return nil                                                                          // 处理成功
} // reconcile 结束

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在索引里应该出现的索引值。
// 这里把 Node 放进 "ready" 索引下索引值为 "True"/"False"/"Unknown" 的桶里。
func readyIndexFunc(obj interface{}) ([]string, error) { // 签名由 cache.IndexFunc 规定
	node, ok := obj.(*corev1.Node) // 带检查的断言：必须是 Node
	if !ok {                       // 不是 Node：报错而不是 panic
		return nil, fmt.Errorf("期望 *corev1.Node，实际是 %T", obj) // %T 打印实际类型
	} // if 结束
	status := string(corev1.ConditionUnknown)     // 默认 Unknown
	for _, cond := range node.Status.Conditions { // 找 Ready 条件
		if cond.Type == corev1.NodeReady { // 找到了
			status = string(cond.Status) // 用它的状态做索引值
		} // if 结束
	} // for 结束
	return []string{status}, nil // 一个节点只属于一个桶
} // readyIndexFunc 结束
