// nodewatcher：只用 client-go（不用 controller-runtime）实现的最小 Controller。
// 启动后会打印集群里每个 Node 的 allocatable，之后 Node 有任何变化都会被 Watch 到并重新打印。
//
// 注释里的【①】~【⑧】对应第 1 章 1.1 节数据流图里的步骤编号：
//
//	① List + Watch  ② 事件入队  ③ Pop  ④ 写入缓存  ⑤ 回调 EventHandler
//	⑥ key 入队      ⑦ worker 取任务并处理   ⑧ 调谐（读缓存，必要时写 API Server）
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/client-go/util/workqueue"
)

const (
	// fieldIndexReady 是 Indexer 里的一个"索引名"。同一个缓存可以有多个索引，按名字区分。
	fieldIndexReady = "ready"
	// maxRetries 是同一个 key 处理失败多少次后放弃。
	maxRetries = 5
)

func main() {
	// ---------- 0. 配置：RESTClient 的出厂设置（第 04 集） ----------
	var kubeconfig string
	if home := homedir.HomeDir(); home != "" {
		flag.StringVar(&kubeconfig, "kubeconfig", filepath.Join(home, ".kube", "config"), "kubeconfig 路径")
	} else {
		flag.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig 路径")
	}
	flag.Parse()

	// rest.Config 里有：API Server 地址、认证信息、限流（默认 QPS 5、Burst 10）、超时。
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "读取 kubeconfig 失败: %v\n", err)
		os.Exit(1)
	}

	// Ctrl+C 时取消这个 ctx，所有 goroutine 借此退出。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// ---------- 1. Clientset：每种资源一个 RESTClient ----------
	// clientset 是"所有资源客户端的集合"。CoreV1().Nodes() 返回一个 NodeInterface，
	// 它的 Get/List/Watch 最终都落到同一个 RESTClient 上，只是 URL 路径不同。
	clientSet := kubernetes.NewForConfigOrDie(config)

	// ---------- 2. Informer：①②③④⑤ 都发生在它的内部 ----------
	// factory 对每种资源只创建一个 Informer；再取一次拿到的是同一个对象，所以缓存是共享的（第 08 集）。
	// 30 秒是 resync 周期：即使没有变化，也每隔 30 秒把缓存里的对象重新当成一次更新通知。
	// 生产环境通常设 0（不做 resync），靠 List 和 Watch 保证最终一致。
	factory := informers.NewSharedInformerFactory(clientSet, 30*time.Second)
	nodeInformer := factory.Core().V1().Nodes().Informer()

	// ---------- 3. Indexer：给缓存加一个"按 Ready 状态查"的索引（第 07 集） ----------
	// 索引必须在 Informer 启动之前添加。
	err = nodeInformer.AddIndexers(cache.Indexers{fieldIndexReady: readyIndexFunc})
	if err != nil {
		fmt.Fprintf(os.Stderr, "添加索引失败: %v\n", err)
		os.Exit(1)
	}

	// ---------- 4. WorkQueue：带限流的延迟队列（第 09 集），⑦ 会用到 ----------
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	// ---------- 5. EventHandler：⑤ 回调，⑥ 把"对象事件"翻译成"入队一个 key" ----------
	_, err = nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj interface{}) { enqueueNode(obj, queue) },
		UpdateFunc: func(_, newObj interface{}) { enqueueNode(newObj, queue) },
		DeleteFunc: func(obj interface{}) { enqueueNode(obj, queue) },
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "注册 EventHandler 失败: %v\n", err)
		os.Exit(1)
	}

	// ---------- 启动：① Reflector 开始 ListAndWatch ----------
	// Start 是非阻塞的：它为每个 Informer 启动 goroutine，运行 Reflector 和消费循环。
	factory.Start(ctx.Done())
	// WaitForCacheSync：阻塞直到第一批数据（List 的结果）已经写进缓存，否则 ⑧ 里的查询可能查不到。
	if !cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced) {
		fmt.Fprintln(os.Stderr, "等待缓存同步失败（ctx 已取消）")
		os.Exit(1)
	}
	fmt.Println(">>> Node 缓存已同步，开始监听变化（Ctrl+C 退出）")

	// ---------- 6. Worker：⑦ 从队列取 key，⑧ 交给 reconcile ----------
	// 带 ctx 的周期执行函数是 wait.UntilWithContext（旧教程里的 wait.UntilContextCancel 已被移除）。
	go wait.UntilWithContext(ctx, func(ctx context.Context) {
		for processNext(ctx, queue, nodeInformer.GetIndexer()) {
		}
	}, time.Second)

	<-ctx.Done()
	fmt.Println(">>> 收到退出信号")
}

// enqueueNode 是 ⑥：把一个对象变成队列里的一个 key（Node 是集群级资源，key 就是名字）。
// 入队的是"名字"而不是对象本身：处理时永远从缓存取最新版本，避免用到过期对象。
func enqueueNode(obj interface{}, queue workqueue.TypedRateLimitingInterface[string]) {
	// 删除事件有时拿到的是"墓碑"（Indexer 里已经没有原对象了），要把真正的对象取出来。
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		fmt.Fprintf(os.Stderr, "生成 key 失败: %v\n", err)
		return
	}
	queue.Add(key)
}

// processNext 是 ⑦：取出下一个 key，交给 reconcile；失败则限速重试。
// 返回 false 表示队列已关闭，worker 应该退出。
func processNext(ctx context.Context, queue workqueue.TypedRateLimitingInterface[string], indexer cache.Indexer) bool {
	key, quit := queue.Get()
	if quit {
		return false
	}
	// Done 必须调用，告诉队列"这个 key 我处理完了"，否则它会被认为仍在处理中而无法再次入队。
	defer queue.Done(key)

	err := reconcile(ctx, key, indexer)
	switch {
	case err != nil:
		// 失败：AddRateLimited 按指数退避（5ms 起、最大 1000s）决定这个 key 多久之后能再次被取出。
		if queue.NumRequeues(key) < maxRetries {
			fmt.Printf("!! 处理 %s 失败（第 %d 次），稍后重试: %v\n", key, queue.NumRequeues(key)+1, err)
			queue.AddRateLimited(key)
			return true
		}
		fmt.Printf("!! 处理 %s 连续失败 %d 次，放弃: %v\n", key, maxRetries, err)
	case queue.NumRequeues(key) > 0:
		fmt.Printf("++ 处理 %s 成功（之前重试过 %d 次）\n", key, queue.NumRequeues(key))
	}
	// 成功或放弃：Forget 清掉这个 key 的失败计数，下次失败重新从 5ms 开始退避。
	queue.Forget(key)
	return true
}

// reconcile 是 ⑧"调谐"：只读本地缓存（Indexer），不请求 API Server。
// 真正的控制器在这里比较"当前状态"和"期望状态"，不一致时才通过 clientset 去写 API Server。
func reconcile(ctx context.Context, key string, indexer cache.Indexer) error {
	obj, exists, err := indexer.GetByKey(key) // 直接查缓存，不发网络请求
	if err != nil {
		return fmt.Errorf("查缓存失败: %w", err)
	}
	if !exists {
		// 缓存里没有了：说明 Node 已被删除。队列里的 key 对应的对象可能已不存在，这是正常现象。
		fmt.Printf("-- Node %s 已删除\n", key)
		return nil
	}
	node, ok := obj.(*corev1.Node)
	if !ok {
		return fmt.Errorf("缓存里的对象类型不对: %T", obj)
	}

	allocatable := node.Status.Allocatable
	ready := "Unknown"
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			ready = string(cond.Status)
		}
	}
	fmt.Printf("== Node %-22s Ready=%-7s cpu=%-6s memory=%-12s pods=%-4s resourceVersion=%s\n",
		node.Name, ready, allocatable.Cpu().String(), allocatable.Memory().String(), allocatable.Pods().String(), node.ResourceVersion)
	// v1.36：Store.LastStoreSyncResourceVersion() 返回本地缓存见过的最新 resourceVersion。
	// 把它和自己写 API Server 之后拿到的 resourceVersion 比较，就能判断"缓存是否已经看到我的写入"。
	fmt.Printf("   [缓存最新 resourceVersion=%s]\n", indexer.LastStoreSyncResourceVersion())

	// 按索引查询：代价只和结果数量有关，不用遍历整个缓存。
	readyNodes, err := indexer.ByIndex(fieldIndexReady, string(corev1.ConditionTrue))
	if err != nil {
		return fmt.Errorf("按索引查询失败: %w", err)
	}
	names := make([]string, 0, len(readyNodes))
	for _, item := range readyNodes {
		names = append(names, item.(*corev1.Node).Name)
	}
	fmt.Printf("   [索引 %s=True] 共 %d 个: %v\n", fieldIndexReady, len(readyNodes), names)
	return nil
}

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在索引里应该出现的索引值。
// 这里把 Node 放进 "ready" 索引下索引值为 "True"/"False"/"Unknown" 的桶里。
func readyIndexFunc(obj interface{}) ([]string, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("期望 *corev1.Node，实际是 %T", obj)
	}
	status := string(corev1.ConditionUnknown)
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			status = string(cond.Status)
		}
	}
	return []string{status}, nil
}
