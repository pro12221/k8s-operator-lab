// reflector：用假的 API Server 驱动一个 Reflector，观察它往队列里放了什么。对应教程第 05 集。
//
// 运行：go run ./reflector            经典路径：先 List，再从 List 返回的 resourceVersion 开始 Watch
//
//	go run ./reflector -watchlist  v1.36 的默认路径：用一条 watch 流拿到全量数据（不调用 List）
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	clientfeatures "k8s.io/client-go/features"
	"k8s.io/client-go/tools/cache"

	"nodewatcher/internal/fakeapi"
)

func main() {
	watchList := flag.Bool("watchlist", false, "使用 v1.36 默认的流式 List（watch-list）代替 List+Watch")
	flag.Parse()

	// 本演示把 Reflector 接在 DeltaFIFO 上，因为 DeltaFIFO 能清楚地展示"聚合"；真实的 Informer 在 v0.36
	// 默认接的是 RealFIFO（见 deltas 演示的第 5 部分）。WatchListClient 默认开启，这里按参数决定走哪条路径。
	// client-go v0.36 的特性门控只能通过环境变量 KUBE_FEATURE_<名称> 修改，并且必须在第一次读取之前设置。
	if err := os.Setenv("KUBE_FEATURE_WatchListClient", strconv.FormatBool(*watchList)); err != nil {
		panic(err)
	}

	gates := clientfeatures.FeatureGates()
	fmt.Printf("client-go 的特性门控：InOrderInformers=%v（1.36 已锁定） AtomicFIFO=%v UnlockWhileProcessingFIFO=%v WatchListClient=%v\n",
		gates.Enabled(clientfeatures.InOrderInformers), gates.Enabled(clientfeatures.AtomicFIFO),
		gates.Enabled(clientfeatures.UnlockWhileProcessingFIFO), gates.Enabled(clientfeatures.WatchListClient))

	api := fakeapi.NewServer(fakeapi.Node("node-a", true), fakeapi.Node("node-b", true), fakeapi.Node("node-c", false))
	store := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{KnownObjects: store, EmitDeltaTypeReplaced: true})

	// NewReflectorWithOptions 的四个参数与教程一致：ListerWatcher、期望类型、存放事件的队列、resync 周期。
	reflector := cache.NewReflectorWithOptions(api.ListerWatcher(), &corev1.Node{}, fifo,
		cache.ReflectorOptions{ResyncPeriod: 3 * time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go reflector.RunWithContext(ctx) // RunWithContext 在自己的 goroutine 里循环执行 ListAndWatch

	// 取事件的函数：Pop 取出一个 key 的一列事件，把它们应用到缓存上，再打印出来。
	pop := func() {
		_, err := fifo.Pop(func(obj interface{}, _ bool) error {
			deltas := obj.(cache.Deltas)
			for _, d := range deltas {
				switch d.Type {
				case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
					if _, exists, _ := store.Get(d.Object); exists {
						_ = store.Update(d.Object)
					} else {
						_ = store.Add(d.Object)
					}
				case cache.Deleted:
					_ = store.Delete(d.Object)
				}
			}
			fmt.Printf("   Pop -> %v\n", describe(deltas))
			return nil
		})
		if err != nil {
			panic(err)
		}
	}
	popN := func(n int) {
		for i := 0; i < n; i++ {
			pop()
		}
	}

	fmt.Println("① Reflector 启动，取得全量数据之后：")
	time.Sleep(500 * time.Millisecond)
	popN(3)
	fmt.Printf("   HasSynced() = %v\n", fifo.HasSynced())

	fmt.Println("② API Server 上发生：node-a 连续被修改 3 次，新增 node-d，删除 node-b")
	for i := 1; i <= 3; i++ {
		api.Modify("node-a", func(n *corev1.Node) { n.Annotations = map[string]string{"touch": fmt.Sprint(i)} })
	}
	api.AddNode(fakeapi.Node("node-d", true))
	api.DeleteNode("node-b")
	time.Sleep(500 * time.Millisecond)
	popN(3) // 队列里有三个 key：node-a（三个事件聚合在一起）、node-d、node-b

	fmt.Println("③ 等待 resync 周期（3 秒）过去：")
	time.Sleep(3 * time.Second)
	popN(3)

	fmt.Println("④ 模拟 watch 断开并且 resourceVersion 过期（410 Gone），Reflector 会重新 List：")
	api.ExpireWatch()
	time.Sleep(3 * time.Second)
	popN(3)
	fmt.Printf("   重新 List 之后缓存里的 key = %v\n", store.ListKeys())
	cancel()

	lists, watches, opts := api.Stats()
	fmt.Printf("⑤ 统计：List 被调用 %d 次，Watch 被调用 %d 次\n", lists, watches)
	for i, o := range opts {
		sendInitial := "false"
		if o.SendInitialEvents != nil && *o.SendInitialEvents {
			sendInitial = "true"
		}
		fmt.Printf("   Watch #%d 的参数：resourceVersion=%q sendInitialEvents=%s resourceVersionMatch=%s allowWatchBookmarks=%v\n",
			i+1, o.ResourceVersion, sendInitial, o.ResourceVersionMatch, o.AllowWatchBookmarks)
	}
}

// describe 把一列事件打印成 "[Replaced rv=1] node-a" 这样的形式。
func describe(deltas cache.Deltas) string {
	parts := make([]string, 0, len(deltas))
	name := ""
	for _, d := range deltas {
		switch obj := d.Object.(type) {
		case *corev1.Node:
			name = obj.Name
			parts = append(parts, fmt.Sprintf("%s rv=%s", d.Type, obj.ResourceVersion))
		case cache.DeletedFinalStateUnknown:
			name = obj.Key
			parts = append(parts, fmt.Sprintf("%s(DeletedFinalStateUnknown)", d.Type))
		default:
			parts = append(parts, string(d.Type))
		}
	}
	return fmt.Sprintf("[%s] %s", strings.Join(parts, ", "), name)
}
