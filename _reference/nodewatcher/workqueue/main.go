// workqueue：观察通用队列的去重、限速队列的指数退避。对应教程第 09 集。
//
// 运行：go run ./workqueue
package main

import (
	"fmt"
	"time"

	"k8s.io/client-go/util/workqueue"
)

func main() {
	// 限速队列 = 通用队列 + 延迟队列 + 限速器。DefaultTypedControllerRateLimiter 是 controller-runtime
	// 和所有内置控制器共用的默认限速器。
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	// ---------- 第 1 部分：同一个 key 重复 Add 不会重复排队 ----------
	fmt.Println("① 连续 Add 三次 node-a")
	queue.Add("node-a")
	queue.Add("node-a")
	queue.Add("node-a")
	fmt.Printf("   队列长度 = %d（后两次 Add 被 dirty 集合挡住了）\n", queue.Len())

	// ---------- 第 2 部分：处理过程中又收到同一个 key ----------
	item, _ := queue.Get()
	fmt.Printf("② Get 取出 %s，队列长度 = %d（它从 dirty 移到了 processing）\n", item, queue.Len())
	queue.Add("node-a")
	fmt.Printf("   处理期间又 Add 了一次 node-a，队列长度 = %d（只记进 dirty，不重复排队）\n", queue.Len())
	queue.Done("node-a")
	fmt.Printf("③ Done 之后，队列长度 = %d（dirty 里还有它，于是被重新排回队列）\n", queue.Len())
	_, _ = queue.Get()
	queue.Done("node-a")

	// ---------- 第 3 部分：同一个 key 连续失败时的指数退避 ----------
	fmt.Println("④ 让 node-a 连续失败 6 次，观察每次重试前的等待时间：")
	queue.Add("node-a")
	for round := 1; round <= 7; round++ {
		started := time.Now()
		item, _ := queue.Get()
		fmt.Printf("   第 %d 次处理 %-8s 之前已重试 %d 次  等待了 %v\n",
			round, item, queue.NumRequeues(item), time.Since(started).Round(time.Millisecond))
		if round < 7 {
			queue.AddRateLimited(item) // 处理失败：由限速器决定多久之后才能再次被取出
		}
		queue.Done(item)
	}

	// ---------- 第 4 部分：Forget 让失败计数归零 ----------
	fmt.Println("⑤ 调用 Forget(node-a) 之后再失败一次：")
	queue.Forget(item)
	queue.AddRateLimited(item)
	queue.Done(item)
	started := time.Now()
	_, _ = queue.Get()
	fmt.Printf("   等待了 %v（又回到了第一次失败时的间隔）\n", time.Since(started).Round(time.Millisecond))
	queue.Done(item)

	// ---------- 第 5 部分：令牌桶限制的是"整体"的重试速度 ----------
	// 换一个全新的队列，让令牌桶从满的 100 个令牌开始。
	queue.ShutDown()
	queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()

	fmt.Println("⑥ 让 104 个不同的 key 在同一时刻各失败一次，记录每个 key 多久之后能被取出：")
	batchStart := time.Now()
	for i := 0; i < 104; i++ {
		queue.AddRateLimited(fmt.Sprintf("node-%03d", i))
	}
	pickedAt := map[string]time.Duration{}
	for len(pickedAt) < 104 {
		got, _ := queue.Get()
		pickedAt[got] = time.Since(batchStart)
		queue.Forget(got)
		queue.Done(got)
	}
	for _, key := range []string{"node-000", "node-099", "node-100", "node-101", "node-102", "node-103"} {
		fmt.Printf("   %-8s 在失败之后 %v 被取出\n", key, pickedAt[key].Round(10*time.Millisecond))
	}
}
