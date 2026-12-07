// shared：一个 Informer 被多个"控制器"共用时发生什么。对应教程第 08 集。
//
// 运行：go run ./shared
package main

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"nodewatcher/internal/fakeapi"
)

func main() {
	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false))

	// 整个进程只为 Node 建这一个 Informer，也就是只有一条 List/Watch、一份缓存。
	informer := cache.NewSharedIndexInformer(api.ListerWatcher(), &corev1.Node{}, 0, cache.Indexers{})

	// 两个"控制器"各自注册 EventHandler。控制器 B 的回调故意睡 200 毫秒，模拟处理很慢。
	_, _ = informer.AddEventHandler(handler("控制器A", 0))
	_, _ = informer.AddEventHandler(handler("控制器B", 200*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go informer.RunWithContext(ctx)

	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		panic("等待缓存同步失败")
	}
	fmt.Printf(">>> 缓存已同步：缓存里有 %d 个对象，缓存见过的最新 resourceVersion = %s\n",
		len(informer.GetIndexer().ListKeys()), informer.GetIndexer().LastStoreSyncResourceVersion())

	// 迟到的控制器 C：Informer 已经启动，缓存里已经有数据。
	fmt.Println(">>> 控制器 C 在 Informer 启动之后才注册：")
	_, _ = informer.AddEventHandler(handler("控制器C", 0))
	time.Sleep(300 * time.Millisecond)

	// 连续修改 node-a 五次。观察：A 立刻收到全部事件，B 按自己的节奏慢慢消化，互不影响。
	fmt.Println(">>> 连续修改 node-a 五次：")
	for i := 1; i <= 5; i++ {
		i := i
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} })
	}
	time.Sleep(1500 * time.Millisecond)
	cancel()
}

// handler 返回一个 EventHandler。每个事件先睡 delay，再打印自己看到了什么。
// 打印对象地址是为了说明：几个控制器拿到的是缓存里的同一个对象，而不是各自的副本。
func handler(name string, delay time.Duration) cache.ResourceEventHandler {
	return cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj interface{}, isInInitialList bool) {
			time.Sleep(delay)
			node := obj.(*corev1.Node)
			fmt.Printf("[%s] Add    %-7s rv=%-3s 来自初始列表=%-5v 对象地址=%p\n", name, node.Name, node.ResourceVersion, isInInitialList, obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			time.Sleep(delay)
			old, node := oldObj.(*corev1.Node), newObj.(*corev1.Node)
			fmt.Printf("[%s] Update %-7s rv=%-3s->%-3s        对象地址=%p\n", name, node.Name, old.ResourceVersion, node.ResourceVersion, newObj)
		},
		DeleteFunc: func(obj interface{}) {
			time.Sleep(delay)
			node := obj.(*corev1.Node)
			fmt.Printf("[%s] Delete %-7s rv=%-3s\n", name, node.Name, node.ResourceVersion)
		},
	}
}
