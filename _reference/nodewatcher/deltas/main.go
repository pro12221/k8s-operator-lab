// deltas：直接操作 DeltaFIFO，观察它如何"按 key 聚合事件"。对应教程第 06 集。
//
// 运行：go run ./deltas
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"fmt"  // Printf / Println：输出
	"time" // time.NewTimer：判断队列何时空闲
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                   // corev1.Node：队列里的对象类型
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // ObjectMeta：构造节点时用
	"k8s.io/client-go/tools/cache"                // DeltaFIFO、RealFIFO、Indexer
) // import 结束

func main() { // 程序入口
	// ---------- 第 1 部分：同一个 key 的多次变化排成一列，一次 Pop 全部取走 ----------
	store := newStore()         // 先有一个缓存
	fifo := newDeltaFIFO(store) // 再有一个与缓存关联的队列

	fmt.Println("① 依次压入 5 个事件：node-a 改了 3 次，node-b 新增 1 次，node-a 又改 1 次") // 演示聚合
	fifo.Add(node("node-a", "10"))                                        // node-a 的第 1 个事件
	fifo.Update(node("node-a", "11"))                                     // node-a 的第 2 个
	fifo.Update(node("node-a", "12"))                                     // node-a 的第 3 个
	fifo.Add(node("node-b", "13"))                                        // node-b 新增
	fifo.Update(node("node-a", "14"))                                     // node-a 的第 4 个

	fmt.Println("② Pop 的结果（每次取走一个 key 的整列事件）：") // 观察聚合结果
	popAll(fifo, store)                         // 取空队列并打印

	// ---------- 第 2 部分：删除事件的去重，以及"没见过的对象"的删除会被忽略 ----------
	fmt.Println("③ 新增 node-a 后连续删除两次，再删除一个从没出现过的 node-x") // 演示删除的去重
	fifo = newDeltaFIFO(store)                            // 换一个新队列（重新赋值给同一个变量）
	fifo.Add(node("node-a", "20"))                        // node-a 新增
	fifo.Delete(node("node-a", "21"))                     // 第一次删除
	fifo.Delete(node("node-a", "21"))                     // 第二次删除：应该被去重
	fifo.Delete(node("node-x", "22"))                     // 缓存里没有 node-x，这次删除不会被排队
	fmt.Println("④ Pop 的结果：")                             // 观察结果
	popAll(fifo, store)                                   // 取空队列并打印

	// ---------- 第 3 部分：Replace（初次 List 和重新 List 都走这里） ----------
	fmt.Println("⑤ 缓存里有 a、b、c 三个对象，Replace 传入的新列表只有 b、c")                                           // 演示 Replace 的"补删除"
	store = newStore()                                                                              // 换一个新缓存
	_ = store.Add(node("node-a", "30"))                                                             // 手动放三个对象进缓存
	_ = store.Add(node("node-b", "31"))                                                             // 第二个
	_ = store.Add(node("node-c", "32"))                                                             // 第三个
	fifo = newDeltaFIFO(store)                                                                      // 新队列
	fmt.Printf("⑥ 第一批数据压入前，HasSynced() = %v\n", fifo.HasSynced())                                   // false：还没收到第一批数据
	_ = fifo.Replace([]interface{}{node("node-b", "40"), node("node-c", "41")}, "41")               // Replace = 全量数据；[]interface{} 装任意对象
	fmt.Printf("   Replace 之后、还没消费，HasSynced() = %v\n", fifo.HasSynced())                           // true：数据已经到了（但还没被取走）
	fmt.Println("⑦ Pop 的结果（node-a 不在新列表里，收到的是带墓碑的 Deleted）：")                                       // node-a 消失了
	popAll(fifo, store)                                                                             // 取空队列并打印
	fmt.Printf("⑧ 第一批数据消费完，HasSynced() = %v；缓存里剩下的 key = %v\n", fifo.HasSynced(), store.ListKeys()) // 缓存与全量数据一致

	// ---------- 第 4 部分：Resync（定时把缓存里的对象重新投递一遍） ----------
	fmt.Println("⑨ 调用 Resync()：") // 演示手动触发 resync
	_ = fifo.Resync()             // 把缓存里每个对象重新排队一次
	fmt.Println("⑩ Pop 的结果：")     // 观察 Sync 事件
	popAll(fifo, store)           // 取空队列并打印

	// ---------- 第 5 部分：v1.36 默认 Informer 实际使用的 RealFIFO ----------
	fmt.Println("⑪ 同样是 Replace，换成 RealFIFO（v0.36 默认 Informer 使用的队列，开启原子事件）：") // 对比两种队列
	real := cache.NewRealFIFOWithOptions(cache.RealFIFOOptions{               // RealFIFO 的选项
		AtomicEvents:          true, // 一个 Replaced 事件携带全量对象
		UnlockWhileProcessing: true, // 回调执行时不占着队列的锁
		EmitDeltaTypeBookmark: true, // Bookmark 也是一种事件类型
	}) // 选项结束
	_ = real.Replace([]interface{}{node("node-b", "50"), node("node-c", "51")}, "51") // 一次 Replace 只产生一个事件
	_ = real.Add(node("node-d", "52"))                                                // 每个操作各自一个事件
	_ = real.Update(node("node-d", "53"))                                             // node-d 的更新
	_ = real.Delete(node("node-d", "53"))                                             // node-d 的删除
	_ = real.Bookmark("54")                                                           // Bookmark 事件
	_ = real.Resync()                                                                 // RealFIFO 的 resync 只产生一个 SyncAll 事件
	fmt.Println("⑫ Pop 的结果（Replace 和 Resync 各自只产生一个事件，其余每个操作一个事件）：")                  // 对比结果
	popAll(real, nil)                                                                 // store 传 nil：只观察队列，不更新缓存
} // main 结束

// newStore 返回 Indexer，DeltaFIFO 通过 KnownObjects 知道"缓存里已经有哪些对象"。
func newStore() cache.Indexer { // 辅助函数：几处都要新建缓存
	return cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{}) // key 函数：从对象取出名字
} // newStore 结束

// newDeltaFIFO 创建一个 DeltaFIFO，并把它和缓存 store 关联起来。
func newDeltaFIFO(store cache.Indexer) *cache.DeltaFIFO { // 返回具体类型 *DeltaFIFO（不是接口）
	return cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{ // 选项结构体
		KnownObjects:          store, // 让队列能看到缓存
		EmitDeltaTypeReplaced: true,  // 全量数据用 Replaced 类型（而不是 Added）
	}) // 选项结束
} // newDeltaFIFO 结束

func node(name, rv string) *corev1.Node { // 构造只有名字和版本号的节点
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv}} // 复合字面量
} // node 结束

// popAll 取出队列里当前积压的全部条目。队列空闲超过 idle 就关闭它并返回，
// 所以每个部分都使用新建的队列。取出事件的同时把它应用到缓存 store 上，
// 这正是 Informer 内部 processDeltas 所做的事（store 为 nil 时只观察队列）。
func popAll(q interface { // 参数是匿名接口：只要会 Pop 和 Close 就行，DeltaFIFO 和 RealFIFO 都可以传
	Pop(cache.PopProcessFunc) (interface{}, error) // 取一个条目
	Close()                                        // 关闭队列（Pop 会随之返回错误）
}, store cache.Indexer) { // 匿名接口参数结束；store 是第二个参数
	idle := 300 * time.Millisecond // 队列空闲多久算"取干净了"
	timer := time.NewTimer(idle)   // 空闲计时器
	done := make(chan struct{})    // 后台 goroutine 结束的信号
	var lines []string             // 收集要打印的行
	go func() {                    // 后台 goroutine 负责不停 Pop
		defer close(done) // 结束时关掉信号通道
		for {             // 循环取
			_, err := q.Pop(func(obj interface{}, _ bool) error { // 回调：处理一个条目
				deltas := obj.(cache.Deltas) // 断言成一列事件
				if store != nil {            // 传了缓存就应用（Informer 的 processDeltas 做的事）
					applyToStore(deltas, store) // 应用到缓存
				} // if 结束
				lines = append(lines, formatDeltas(deltas)) // 记录这一行输出
				return nil                                  // 处理成功
			}) // Pop 的回调结束
			if err != nil { // 队列被 Close 时 Pop 返回错误， goroutine 结束
				return // 退出 goroutine
			} // if 结束
			timer.Reset(idle) // 又取到了数据：空闲计时重新开始
		} // for 结束
	}() // 启动 goroutine
	<-timer.C            // 等"空闲超过 idle"
	q.Close()            // 关闭队列，后台 goroutine 会退出
	<-done               // 等后台 goroutine 真正结束
	if len(lines) == 0 { // 一次都没取到
		fmt.Println("   （队列为空）") // 打印占位
	} // if 结束
	for _, line := range lines { // 逐行打印
		fmt.Println("   " + line) // 前面加缩进
	} // for 结束
} // popAll 结束

// applyToStore 把一列事件按时间顺序应用到缓存上：与 client-go 的 processDeltas 逻辑一致。
func applyToStore(deltas cache.Deltas, store cache.Indexer) { // 事件列表 + 目标缓存
	for _, d := range deltas { // 逐个事件
		switch d.Type { // 按类型决定操作
		case cache.Sync, cache.Replaced, cache.Added, cache.Updated: // 这四种都是"写入"
			if _, exists, _ := store.Get(d.Object); exists { // 已存在
				_ = store.Update(d.Object) // 更新
			} else { // 不存在
				_ = store.Add(d.Object) // 新增
			} // if 结束
		case cache.Deleted: // 删除
			_ = store.Delete(d.Object) // 从缓存删掉
		} // switch 结束
	} // for 结束
} // applyToStore 结束

// formatDeltas 把一次 Pop 取到的内容打印成一行，例如 "[Updated rv=11, Updated rv=12] node-a"。
func formatDeltas(deltas cache.Deltas) string { // 参数：一列事件
	if len(deltas) == 1 { // 只有一个事件：可能是 ReplacedAll、Bookmark、SyncAll 这三种"整批"事件
		switch obj := deltas[0].Object.(type) { // 带变量的类型 switch：检查这一个事件的对象
		case cache.ReplacedAllInfo: // 一次 Replace 的全量对象
			names := make([]string, 0, len(obj.Objects)) // 收集对象名
			for _, o := range obj.Objects {              // 遍历全量对象
				names = append(names, o.(*corev1.Node).Name) // 断言回节点取名字
			} // for 结束
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[ReplacedAll rv=%s 对象=%v]", obj.ResourceVersion, names) // 整批事件带版本号和对象列表
		case cache.BookmarkInfo: // Bookmark 事件
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[Bookmark rv=%s]", obj.ResourceVersion) // 只带版本号
		case cache.SyncAllInfo: // RealFIFO 的 resync：一个 SyncAll 事件
			return "一次 Pop 取到 1 个事件：[SyncAll]" // 不带任何对象
		} // switch 结束
	} // if 结束

	types := make([]string, 0, len(deltas)) // 每个事件一段文字
	name := ""                              // key（节点名）
	for _, d := range deltas {              // 遍历这一列事件
		types = append(types, string(d.Type)) // 先放事件类型
		switch obj := d.Object.(type) {       // 再看对象是什么
		case *corev1.Node: // 正常的节点对象
			name = obj.Name                                     // 记下 key
			types[len(types)-1] += " rv=" + obj.ResourceVersion // 给最后一段补上版本号
		case cache.DeletedFinalStateUnknown: // 未知对象的删除
			name = obj.Key                                      // 只有 key
			types[len(types)-1] += "(DeletedFinalStateUnknown)" // 标明是墓碑
		} // switch 结束
	} // for 结束
	return fmt.Sprintf("一次 Pop 取到 %d 个事件：%v  key=%s", len(deltas), types, name) // 拼成一行
} // formatDeltas 结束
