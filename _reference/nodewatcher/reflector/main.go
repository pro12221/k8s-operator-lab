// reflector：用假的 API Server 驱动一个 Reflector，观察它往队列里放了什么。对应教程第 05 集。
//
// 运行：go run ./reflector            经典路径：先 List，再从 List 返回的 resourceVersion 开始 Watch
//
//	go run ./reflector -watchlist  v1.36 的默认路径：用一条 watch 流拿到全量数据（不调用 List）
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context" // context.WithCancel：用来停止 Reflector 的 goroutine
	"flag"    // flag.Bool / flag.Parse：解析 -watchlist 命令行参数
	"fmt"     // Printf / Println：输出
	"os"      // os.Setenv：设置特性门控的环境变量
	"strconv" // strconv.FormatBool：bool 转字符串
	"strings" // strings.Join：把事件列表拼成一行
	"time"    // time.Sleep / time.Second：控制演示节奏
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                // corev1.Node：期望的对象类型
	clientfeatures "k8s.io/client-go/features" // clientfeatures.FeatureGates：读取特性门控
	"k8s.io/client-go/tools/cache"             // Reflector、Indexer、DeltaFIFO 都在这个包里
	// 第三组：本仓库自己的包
	"nodewatcher/internal/fakeapi" // 假 API Server
) // import 结束

func main() { // 程序入口
	watchList := flag.Bool("watchlist", false, "使用 v1.36 默认的流式 List（watch-list）代替 List+Watch") // 定义 -watchlist 参数，默认 false
	flag.Parse()                                                                               // 解析命令行；之后才能读 *watchList

	// 本演示把 Reflector 接在 DeltaFIFO 上，因为 DeltaFIFO 能清楚地展示"聚合"；真实的 Informer 在 v0.36
	// 默认接的是 RealFIFO（见 deltas 演示的第 5 部分）。WatchListClient 默认开启，这里按参数决定走哪条路径。
	// client-go v0.36 的特性门控只能通过环境变量 KUBE_FEATURE_<名称> 修改，并且必须在第一次读取之前设置。
	if err := os.Setenv("KUBE_FEATURE_WatchListClient", strconv.FormatBool(*watchList)); err != nil { // if 的初始化语句 + 条件判断
		panic(err) // 设置环境变量失败就崩溃
	} // if 结束

	gates := clientfeatures.FeatureGates()                                                                                      // 读取当前生效的门控（第一次调用会读上面设置的环境变量）
	fmt.Printf("client-go 的特性门控：InOrderInformers=%v（1.36 已锁定） AtomicFIFO=%v UnlockWhileProcessingFIFO=%v WatchListClient=%v\n", // 打印门控状态
		gates.Enabled(clientfeatures.InOrderInformers), gates.Enabled(clientfeatures.AtomicFIFO), // 逐个查询四个门控
		gates.Enabled(clientfeatures.UnlockWhileProcessingFIFO), gates.Enabled(clientfeatures.WatchListClient)) // 四个门控的当前值

	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false)) // 创建"集群"：三个初始节点
	store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})                             // 本地缓存（Indexer），用对象名做 key
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true})     // 事件队列；KnownObjects 让 resync 能看到缓存

	// NewReflectorWithOptions 的四个参数与教程一致：ListerWatcher、期望类型、存放事件的队列、resync 周期。
	reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo, // &corev1.Node{} 只是用来确定期望的类型
		cache.ReflectorOptions{ResyncPeriod: 3 * time.Second}) // 每 3 秒把缓存里的对象重新排队一次

	ctx, cancel := context.WithCancel(context.Background()) // WithCancel 返回可取消的 ctx 和 cancel 函数
	defer cancel()                                          // main 返回时停止 Reflector
	go reflector.RunWithContext(ctx)                        // RunWithContext 在自己的 goroutine 里循环执行 ListAndWatch

	// 取事件的函数：Pop 取出一个 key 的一列事件，把它们应用到缓存上，再打印出来。
	pop := func() { // 匿名函数赋给变量 pop，后面像普通函数一样调用
		_, err := fifo.Pop(func(obj interface{}, _ bool) error { // Pop 的回调：拿到一个 key 的一列事件；interface{} 是任意类型
			deltas := obj.(cache.Deltas) // 类型断言：obj 实际是 cache.Deltas
			for _, d := range deltas {   // 逐个应用这列事件
				switch d.Type { // 按事件类型决定对缓存做什么
				case cache.Sync, cache.Replaced, cache.Added, cache.Updated: // 这四种都要"存在就更新，不存在就新增"
					if _, exists, _ := store.Get(d.Object); exists { // Get 返回三个值，只要第二个（是否存在）
						_ = store.Update(d.Object) // 已存在：更新；_ 丢弃 Update 的返回值
					} else { // 缓存里还没有这个对象
						_ = store.Add(d.Object) // 不存在：新增
					} // if 结束
				case cache.Deleted: // 删除事件：从缓存里删掉
					_ = store.Delete(d.Object) // 删除；_ 丢弃返回值
				} // switch 结束
			} // for 结束
			fmt.Printf("   Pop -> %v\n", describe(deltas)) // 打印这一列事件
			return nil                                     // 回调返回 nil 表示处理成功
		}) // Pop 的回调函数结束
		if err != nil { // Pop 本身出错就崩溃
			panic(err) // 演示程序出错就直接崩溃
		} // if 结束
	} // pop 定义结束
	popN := func(n int) { // 调 n 次 pop：把队列里排队的 key 都取干净
		for i := 0; i < n; i++ { // 循环 n 次
			pop() // 取一个 key 的整列事件
		} // for 结束
	} // popN 定义结束

	fmt.Println("① Reflector 启动，取得全量数据之后：")               // 输出小节的标题行
	time.Sleep(500 * time.Millisecond)                    // 等 Reflector 完成首次同步
	popN(3)                                               // 把队列取空
	fmt.Printf("   HasSynced() = %v\n", fifo.HasSynced()) // 首次同步完成后为 true

	fmt.Println("② API Server 上发生：node-a 连续被修改 3 次，新增 node-d，删除 node-b") // 演示变更
	for i := 1; i <= 3; i++ {                                            // 循环变量 i 只在 for 里可见
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} }) // 每次改一个注解，形成 3 个版本号
	} // for 结束
	api.AddNode(fakeapi.Node("node-d", true)) // 新增节点
	api.DeleteNode("node-b")                  // 删除节点
	time.Sleep(500 * time.Millisecond)        // 给 Reflector 时间收到这 5 个事件
	popN(3)                                   // 队列里有三个 key：node-a（三个事件聚合在一起）、node-d、node-b

	fmt.Println("③ 等待 resync 周期（3 秒）过去：") // 观察 resync
	time.Sleep(3 * time.Second)           // 等满一个 resync 周期
	popN(3)                               // 取出 resync 放进队列的 Sync 事件

	fmt.Println("④ 模拟 watch 断开并且 resourceVersion 过期（410 Gone），Reflector 会重新 List：") // 演示错误恢复
	api.ExpireWatch()                                                               // 让假服务器发一条 410
	time.Sleep(3 * time.Second)                                                     // 等 Reflector 重试（重新 List 或重新发 watch）
	popN(3)                                                                         // 取出恢复后产生的初始事件
	fmt.Printf("   重新 List 之后缓存里的 key = %v\n", store.ListKeys())                    // 缓存内容应保持完整
	cancel()                                                                        // 停止 Reflector 的 goroutine

	lists, watches, opts := api.Stats()                               // 读取服务器的统计
	fmt.Printf("⑤ 统计：List 被调用 %d 次，Watch 被调用 %d 次\n", lists, watches) // 输出统计
	for i, o := range opts {                                          // 遍历每次 Watch 请求的参数
		sendInitial := "false"                                  // 默认显示 false
		if o.SendInitialEvents != nil && *o.SendInitialEvents { // *bool 先判空再取值
			sendInitial = "true" // 这次请求要求先推全量
		} // if 结束
		fmt.Printf("   Watch #%d 的参数：resourceVersion=%q sendInitialEvents=%s resourceVersionMatch=%s allowWatchBookmarks=%v\n", // 打印这次请求的参数
			i+1, o.ResourceVersion, sendInitial, o.ResourceVersionMatch, o.AllowWatchBookmarks) // 打印这次请求的全部关键参数
	} // for 结束
} // main 结束

// describe 把一列事件打印成 "[Replaced rv=1] node-a" 这样的形式。
func describe(deltas cache.Deltas) string { // 独立的辅助函数：main 的可读性靠它保证
	parts := make([]string, 0, len(deltas)) // 每个事件一段文字
	name := ""                              // 这一列事件的 key（节点名）
	for _, d := range deltas {              // 逐个事件处理
		switch obj := d.Object.(type) { // 带变量的类型 switch：obj 在每个 case 里自动是对应的类型
		case *corev1.Node: // 正常情况：对象是节点
			name = obj.Name                                                             // 记下节点名
			parts = append(parts, fmt.Sprintf("%s rv=%s", d.Type, obj.ResourceVersion)) // "Replaced rv=1"
		case cache.DeletedFinalStateUnknown: // 删除事件但本地没见过这个对象时的包装类型
			name = obj.Key                                                             // 只有 key 可用
			parts = append(parts, fmt.Sprintf("%s(DeletedFinalStateUnknown)", d.Type)) // 标明这是未知对象的删除
		default: // 兜底：只打印事件类型
			parts = append(parts, string(d.Type)) // 类型转字符串后直接加入列表
		} // switch 结束
	} // for 结束
	return fmt.Sprintf("[%s] %s", strings.Join(parts, ", "), name) // "[Replaced rv=1] node-a"
} // describe 结束
