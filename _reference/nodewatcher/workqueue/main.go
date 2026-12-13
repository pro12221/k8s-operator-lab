// workqueue：观察通用队列的去重、限速队列的指数退避。对应教程第 09 集。
//
// 运行：go run ./workqueue
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"fmt"  // Printf / Println：输出
	"time" // time.Now / time.Since：测量等待时间
	// 第二组：k8s.io
	"k8s.io/client-go/util/workqueue" // 通用队列和限速队列
) // import 结束

func main() { // 程序入口
	// 限速队列 = 通用队列 + 延迟队列 + 限速器。DefaultTypedControllerRateLimiter 是 controller-runtime
	// 和所有内置控制器共用的默认限速器。
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()) // [string]：队列里放的是字符串 key
	defer queue.ShutDown()                                                                              // main 返回时关闭队列

	// ---------- 第 1 部分：同一个 key 重复 Add 不会重复排队 ----------
	fmt.Println("① 连续 Add 三次 node-a")                                // 输出小节的标题行
	queue.Add("node-a")                                              // 第一次：进入队列
	queue.Add("node-a")                                              // 第二次：只在 dirty 集合里记一下
	queue.Add("node-a")                                              // 第三次：同上
	fmt.Printf("   队列长度 = %d（后两次 Add 被 dirty 集合挡住了）\n", queue.Len()) // 长度仍是 1

	// ---------- 第 2 部分：处理过程中又收到同一个 key ----------
	item, _ := queue.Get()                                                            // 取出一个 key；第二个返回值是"队列是否已关闭"，这里不关心
	fmt.Printf("② Get 取出 %s，队列长度 = %d（它从 dirty 移到了 processing）\n", item, queue.Len()) // 取出后长度为 0
	queue.Add("node-a")                                                               // 处理期间又收到同一个 key
	fmt.Printf("   处理期间又 Add 了一次 node-a，队列长度 = %d（只记进 dirty，不重复排队）\n", queue.Len())   // 不会立刻回到队列
	queue.Done("node-a")                                                              // 告诉队列：这个 key 处理完了
	fmt.Printf("③ Done 之后，队列长度 = %d（dirty 里还有它，于是被重新排回队列）\n", queue.Len())            // dirty 里的 key 重新排队
	_, _ = queue.Get()                                                                // 把重新排队的 key 取出来
	queue.Done("node-a")                                                              // 再次标记处理完，把它清干净

	// ---------- 第 3 部分：同一个 key 连续失败时的指数退避 ----------
	fmt.Println("④ 让 node-a 连续失败 6 次，观察每次重试前的等待时间：") // 演示限速器
	queue.Add("node-a")                              // 重新入队
	for round := 1; round <= 7; round++ {            // 模拟 7 次处理（前 6 次失败）
		started := time.Now()                               // 记录取出前等了多久
		item, _ := queue.Get()                              // 第二个返回值是"队列是否已关闭"，这里不关心
		fmt.Printf("   第 %d 次处理 %-8s 之前已重试 %d 次  等待了 %v\n", // 输出这一轮的失败次数和等待时长
			round, item, queue.NumRequeues(item), time.Since(started).Round(time.Millisecond)) // NumRequeues 是这个 key 失败过的次数
		if round < 7 { // 前 6 次：模拟处理失败
			queue.AddRateLimited(item) // 处理失败：由限速器决定多久之后才能再次被取出
		} // if 结束
		queue.Done(item) // 无论成败都要 Done，否则这个 key 会卡在 processing
	} // for 结束

	// ---------- 第 4 部分：Forget 让失败计数归零 ----------
	fmt.Println("⑤ 调用 Forget(node-a) 之后再失败一次：")                                           // 演示 Forget
	queue.Forget(item)                                                                    // 清掉失败计数，指数退避从头开始
	queue.AddRateLimited(item)                                                            // 再失败一次
	queue.Done(item)                                                                      // 标记处理完
	started := time.Now()                                                                 // 测这次要等多久
	_, _ = queue.Get()                                                                    // 取出（等待时间由限速器决定）
	fmt.Printf("   等待了 %v（又回到了第一次失败时的间隔）\n", time.Since(started).Round(time.Millisecond)) // 间隔回到初始值
	queue.Done(item)                                                                      // 清干净

	// ---------- 第 5 部分：令牌桶限制的是"整体"的重试速度 ----------
	// 换一个全新的队列，让令牌桶从满的 100 个令牌开始。
	queue.ShutDown()                                                                                   // 关掉第一个队列
	queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()) // 换一个全新的队列（重新赋值给同一个变量）
	defer queue.ShutDown()                                                                             // 这个队列也要关闭

	fmt.Println("⑥ 让 104 个不同的 key 在同一时刻各失败一次，记录每个 key 多久之后能被取出：") // 演示令牌桶的整体限速
	batchStart := time.Now()                                      // 批次开始时间
	for i := 0; i < 104; i++ {                                    // 104 个不同的 key
		queue.AddRateLimited(fmt.Sprintf("node-%03d", i)) // %03d：补零到 3 位，node-000…node-103
	} // for 结束
	pickedAt := map[string]time.Duration{} // key → 它被取出的时刻（相对批次开始）
	for len(pickedAt) < 104 {              // 直到 104 个 key 全部被取出
		got, _ := queue.Get()                  // 取出一个（延迟到期的 key 会按到期顺序出现）
		pickedAt[got] = time.Since(batchStart) // 记录时刻
		queue.Forget(got)                      // 清掉失败计数（这些 key 只失败一次）
		queue.Done(got)                        // 标记处理完
	} // for 结束
	for _, key := range []string{"node-000", "node-099", "node-100", "node-101", "node-102", "node-103"} { // 挑几个有代表性的 key
		fmt.Printf("   %-8s 在失败之后 %v 被取出\n", key, pickedAt[key].Round(10*time.Millisecond)) // 前 100 个几乎立刻，后 4 个要等令牌
	} // for 结束
} // main 结束
