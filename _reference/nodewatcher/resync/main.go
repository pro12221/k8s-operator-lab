// resync：resync 的作用。事件只在对象变化时产生；resync 让控制器每隔一个周期
// 把缓存里的对象重新检查一遍，哪怕对象没有任何变化。对应教程第 05 集。
//
// 运行：go run ./resync
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"context" // context.WithCancel：停止 Reflector 的 goroutine
	"fmt"     // Printf / Println：输出
	"time"    // time.Sleep / time.Since：控制演示节奏
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"    // corev1.Node：期望的对象类型
	"k8s.io/client-go/tools/cache" // Reflector、Indexer、DeltaFIFO
	// 第三组：本仓库自己的包
	"nodewatcher/internal/fakeapi" // 假 API Server
) // import 结束

// monitoring 表示「集群之外的东西」。假设控制器要为每个节点在监控系统里登记一个目标。
// 监控系统不在 Watch 的范围里，它的变化不会产生任何事件。这里用一个 map 代表它。
type monitoring map[string]bool // 给 map 类型起名字：key 是节点名，value 是"目标是否存在"

// reconcile 是控制器对「一个节点」要做的事：保证这个节点的监控目标存在。
func (m monitoring) reconcile(node string, event cache.DeltaType, at string) { // 给 map 类型定义方法（Go 允许）
	if m[node] { // map 取值：key 不存在时得到零值 false，所以可以直接当 bool 用
		fmt.Printf("%s 收到 %-8s 检查 %-7s：监控目标存在，不需要处理\n", at, event, node) // 幂等：已经做过就不重复做
		return                                                           // 已存在：不做任何事，这就是幂等
	} // if 结束
	m[node] = true                                                  // 在"监控系统"里登记目标
	fmt.Printf("%s 收到 %-8s 检查 %-7s：监控目标不存在，创建它\n", at, event, node) // 不存在：创建它
} // reconcile 结束

func main() { // 程序入口：同一个实验跑两遍，只有 resync 周期不同
	fmt.Println("========== 第一遍：resync 周期为 0（不做 resync） ==========") // 第一遍的标题
	run(0)                                                           // run 是下面的实验函数；0 表示不做 resync
	fmt.Println()                                                    // 空行分隔两遍实验
	fmt.Println("========== 第二遍：resync 周期为 2 秒 ==========")          // 第二遍的标题
	run(2 * time.Second)                                             // 每 2 秒重新检查一遍缓存
} // main 结束

// run 启动一个 Reflector，模拟「监控目标被手工删除」，然后观察控制器能不能自己恢复。
func run(resyncPeriod time.Duration) { // 参数就是这一次实验的 resync 周期
	started := time.Now()                                                                                           // 记下实验开始的时间
	api := fakeapi.NewServer(fakeapi.Node("node-a", true))                                                          // "集群"里只有一个 Ready 的 node-a
	store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})                         // 本地缓存
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true}) // 事件队列
	reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo,                           // Reflector：List/Watch → 队列
		cache.ReflectorOptions{ResyncPeriod: resyncPeriod}) // 本实验唯一变化的参数

	ctx, cancel := context.WithCancel(context.Background()) // 可取消的 ctx
	defer cancel()                                          // run 返回时停止 Reflector
	go reflector.RunWithContext(ctx)                        // Reflector 在自己的 goroutine 里跑

	mon := monitoring{} // "监控系统"：一开始没有任何目标
	// at 返回「启动之后过了多久」，精确到 0.5 秒。
	at := func() string { return time.Since(started).Round(500 * time.Millisecond).String() } // 匿名函数赋给变量

	// process 取出一列事件，应用到缓存上，然后对每个节点做一次检查。
	// 队列是空的时候，Pop 会一直等。
	process := func() { // 和 reflector 演示的 pop 相同，多了一步 reconcile
		_, err := fifo.Pop(func(obj interface{}, _ bool) error { // 回调：一个 key 的一列事件
			for _, d := range obj.(cache.Deltas) { // 断言 + 遍历
				switch d.Type { // 先把事件应用到缓存
				case cache.Sync, cache.Replaced, cache.Added, cache.Updated: // 存在就更新，不存在就新增
					if _, exists, _ := store.Get(d.Object); exists { // Get 的第二个返回值表示是否存在
						_ = store.Update(d.Object) // 已存在：更新
					} else { // 缓存里还没有这个对象
						_ = store.Add(d.Object) // 不存在：新增
					} // if 结束
				case cache.Deleted: // 删除事件
					_ = store.Delete(d.Object) // 从缓存里删掉
				} // switch 结束
				if node, ok := d.Object.(*corev1.Node); ok { // 带检查的类型断言：ok=false 时不做 reconcile
					mon.reconcile(node.Name, d.Type, at()) // 对这个节点执行一次"保证监控目标存在"
				} // if 结束
			} // for 结束
			return nil // 处理成功
		}) // Pop 的回调函数结束
		if err != nil { // Pop 本身出错就崩溃
			panic(err) // 演示程序出错就直接崩溃
		} // if 结束
	} // process 定义结束

	process() // 启动时的全量数据：监控目标被创建出来

	delete(mon, "node-a")                                             // 模拟有人在监控系统里手工删除目标——map 操作不经过 fakeapi，不会产生任何事件
	fmt.Printf("%s 有人在监控系统里手工删除了 node-a 的目标。节点本身没有变化，不会产生事件\n", at()) // 关键：集群无变化

	if resyncPeriod == 0 { // 第一遍：不做 resync
		time.Sleep(5 * time.Second)                              // 干等 5 秒：期间不会有任何事件
		fmt.Printf("%s 结果：监控目标%s\n", at(), state(mon, "node-a")) // 预期：不存在（没有事件就不会有修复）
	} else { // 第二遍：有 resync
		for i := 0; i < 2; i++ { // 等两个 resync 周期
			time.Sleep(resyncPeriod) // 周期一到，Reflector 把缓存里的 node-a 重新排队
			process()                // 取出 Sync 事件并 reconcile
		} // for 结束
		fmt.Printf("%s 结果：监控目标%s\n", at(), state(mon, "node-a")) // 预期：存在（resync 修复了它）
	} // if 结束
	cancel() // 停止 Reflector
} // run 结束

func state(m monitoring, node string) string { // 辅助函数：把"目标是否存在"翻译成中文
	if m[node] { // map 取零值当 bool 用
		return "存在" // 目标已登记
	} // if 结束
	return "不存在" // 目标未登记
} // state 结束
