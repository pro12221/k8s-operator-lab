// shared：一个 Informer 被多个"控制器"共用时发生什么。对应教程第 08 集。
//
// 运行：go run ./shared
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context" // context.WithCancel：停止 Informer 的 goroutine
	"fmt"     // Printf：输出
	"time"    // time.Sleep / time.Duration：控制演示节奏
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"    // corev1.Node：Informer 期望的对象类型
	"k8s.io/client-go/tools/cache" // SharedIndexInformer、EventHandler
	// 第三组：本仓库自己的包
	"nodewatcher/internal/fakeapi" // 假 API Server
) // import 结束

func main() { // 程序入口
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false)) // "集群"：三个节点

	// 整个进程只为 Node 建这一个 Informer，也就是只有一条 List/Watch、一份缓存。
	informer := cache.NewSharedIndexInformer(api.ListerWatcher(), &corev1.Node{}, 0, cache.Indexers{}) // 第 3 个参数 0 = 不做 resync

	// 两个"控制器"各自注册 EventHandler。控制器 B 的回调故意睡 200 毫秒，模拟处理很慢。
	_, _ = informer.AddEventHandler(handler("控制器A", 0))                    // 控制器 A：回调立即返回
	_, _ = informer.AddEventHandler(handler("控制器B", 200*time.Millisecond)) // 控制器 B：每个事件先睡 200 毫秒

	ctx, cancel := context.WithCancel(context.Background()) // 可取消的 ctx
	defer cancel()                                          // main 返回时停止 Informer
	go informer.RunWithContext(ctx)                         // Informer 在自己的 goroutine 里跑

	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) { // 阻塞等待首次同步完成；Done() 在 cancel 时关闭
		panic("等待缓存同步失败") // 同步失败就崩溃
	} // if 结束
	fmt.Printf(">>> 缓存已同步：缓存里有 %d 个对象，缓存见过的最新 resourceVersion = %s\n", // 输出同步结果
		len(informer.GetIndexer().ListKeys()), informer.GetIndexer().LastStoreSyncResourceVersion()) // Printf 的参数在下一行继续

	// 迟到的控制器 C：Informer 已经启动，缓存里已经有数据。
	fmt.Println(">>> 控制器 C 在 Informer 启动之后才注册：")        // 输出小节的标题行
	_, _ = informer.AddEventHandler(handler("控制器C", 0)) // 迟到者会立刻收到缓存里现有对象的 Add（来自初始列表）
	time.Sleep(300 * time.Millisecond)                  // 给 C 时间收完初始数据

	// 连续修改 node-a 五次。观察：A 立刻收到全部事件，B 按自己的节奏慢慢消化，互不影响。
	fmt.Println(">>> 连续修改 node-a 五次：") // 输出小节的标题行
	for i := 1; i <= 5; i++ {          // 循环变量 i 是外层的
		i := i                                                                                                   // 内层遮蔽：让闭包捕获每次循环自己的 i（否则五个闭包共享同一个变量）
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} }) // 每次改一个注解
	} // for 结束
	time.Sleep(1500 * time.Millisecond) // 等 B 把积压的事件消化完
	cancel()                            // 停止 Informer
} // main 结束

// handler 返回一个 EventHandler。每个事件先睡 delay，再打印自己看到了什么。
// 打印对象地址是为了说明：几个控制器拿到的是缓存里的同一个对象，而不是各自的副本。
func handler(name string, delay time.Duration) cache.ResourceEventHandler { // 返回接口值，实际是下面的结构体
	return cache.ResourceEventHandlerDetailedFuncs{ // 三个字段各是一个函数（回调）
		AddFunc: func(obj interface{}, isInInitialList bool) { // 新对象：interface{} 里实际是 *corev1.Node
			time.Sleep(delay)                                                                                                         // 模拟这个控制器处理得慢
			node := obj.(*corev1.Node)                                                                                                // 类型断言取出节点
			fmt.Printf("[%s] Add    %-7s rv=%-3s 来自初始列表=%-5v 对象地址=%p\n", name, node.Name, node.ResourceVersion, isInInitialList, obj) // %p 打印对象地址
		}, // AddFunc 结束
		UpdateFunc: func(oldObj, newObj interface{}) { // 更新事件：新旧两个对象
			time.Sleep(delay)                                                                                                                 // 同样的延迟
			old, node := oldObj.(*corev1.Node), newObj.(*corev1.Node)                                                                         // 一次断言两个
			fmt.Printf("[%s] Update %-7s rv=%-3s->%-3s        对象地址=%p\n", name, node.Name, old.ResourceVersion, node.ResourceVersion, newObj) // rv 从几变成几
		}, // UpdateFunc 结束
		DeleteFunc: func(obj interface{}) { // 删除事件
			time.Sleep(delay)                                                               // 同样的延迟
			node := obj.(*corev1.Node)                                                      // 断言取出节点
			fmt.Printf("[%s] Delete %-7s rv=%-3s\n", name, node.Name, node.ResourceVersion) // 删除事件只有新对象
		}, // DeleteFunc 结束
	} // 结构体字面量结束
} // handler 结束
