// deltas：直接操作 DeltaFIFO，观察它如何"按 key 聚合事件"。对应教程第 06 集。
//
// 运行：go run ./deltas
package main

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func main() {
	// ---------- 第 1 部分：同一个 key 的多次变化排成一列，一次 Pop 全部取走 ----------
	store := newStore()
	fifo := newDeltaFIFO(store)

	fmt.Println("① 依次压入 5 个事件：node-a 改了 3 次，node-b 新增 1 次，node-a 又改 1 次")
	fifo.Add(node("node-a", "10"))
	fifo.Update(node("node-a", "11"))
	fifo.Update(node("node-a", "12"))
	fifo.Add(node("node-b", "13"))
	fifo.Update(node("node-a", "14"))

	fmt.Println("② Pop 的结果（每次取走一个 key 的整列事件）：")
	popAll(fifo, store)

	// ---------- 第 2 部分：删除事件的去重，以及"没见过的对象"的删除会被忽略 ----------
	fmt.Println("③ 新增 node-a 后连续删除两次，再删除一个从没出现过的 node-x")
	fifo = newDeltaFIFO(store)
	fifo.Add(node("node-a", "20"))
	fifo.Delete(node("node-a", "21"))
	fifo.Delete(node("node-a", "21"))
	fifo.Delete(node("node-x", "22")) // 缓存里没有 node-x，这次删除不会被排队
	fmt.Println("④ Pop 的结果：")
	popAll(fifo, store)

	// ---------- 第 3 部分：Replace（初次 List 和重新 List 都走这里） ----------
	fmt.Println("⑤ 缓存里有 a、b、c 三个对象，Replace 传入的新列表只有 b、c")
	store = newStore()
	_ = store.Add(node("node-a", "30"))
	_ = store.Add(node("node-b", "31"))
	_ = store.Add(node("node-c", "32"))
	fifo = newDeltaFIFO(store)
	fmt.Printf("⑥ 第一批数据压入前，HasSynced() = %v\n", fifo.HasSynced())
	_ = fifo.Replace([]interface{}{node("node-b", "40"), node("node-c", "41")}, "41")
	fmt.Printf("   Replace 之后、还没消费，HasSynced() = %v\n", fifo.HasSynced())
	fmt.Println("⑦ Pop 的结果（node-a 不在新列表里，收到的是带墓碑的 Deleted）：")
	popAll(fifo, store)
	fmt.Printf("⑧ 第一批数据消费完，HasSynced() = %v；缓存里剩下的 key = %v\n", fifo.HasSynced(), store.ListKeys())

	// ---------- 第 4 部分：Resync（定时把缓存里的对象重新投递一遍） ----------
	fmt.Println("⑨ 调用 Resync()：")
	_ = fifo.Resync()
	fmt.Println("⑩ Pop 的结果：")
	popAll(fifo, store)

	// ---------- 第 5 部分：v1.36 默认 Informer 实际使用的 RealFIFO ----------
	fmt.Println("⑪ 同样是 Replace，换成 RealFIFO（v0.36 默认 Informer 使用的队列，开启原子事件）：")
	real := cache.NewRealFIFOWithOptions(cache.RealFIFOOptions{
		AtomicEvents:          true,
		UnlockWhileProcessing: true,
		EmitDeltaTypeBookmark: true,
	})
	_ = real.Replace([]interface{}{node("node-b", "50"), node("node-c", "51")}, "51")
	_ = real.Add(node("node-d", "52"))
	_ = real.Update(node("node-d", "53"))
	_ = real.Delete(node("node-d", "53"))
	_ = real.Bookmark("54")
	_ = real.Resync()
	fmt.Println("⑫ Pop 的结果（Replace 和 Resync 各自只产生一个事件，其余每个操作一个事件）：")
	popAll(real, nil)
}

// newStore 返回 Indexer，DeltaFIFO 通过 KnownObjects 知道"缓存里已经有哪些对象"。
func newStore() cache.Indexer {
	return cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
}

// newDeltaFIFO 创建一个 DeltaFIFO，并把它和缓存 store 关联起来。
func newDeltaFIFO(store cache.Indexer) *cache.DeltaFIFO {
	return cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{
		KnownObjects:          store,
		EmitDeltaTypeReplaced: true,
	})
}

func node(name, rv string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv}}
}

// popAll 取出队列里当前积压的全部条目。队列空闲超过 idle 就关闭它并返回，
// 所以每个部分都使用新建的队列。取出事件的同时把它应用到缓存 store 上，
// 这正是 Informer 内部 processDeltas 所做的事（store 为 nil 时只观察队列）。
func popAll(q interface {
	Pop(cache.PopProcessFunc) (interface{}, error)
	Close()
}, store cache.Indexer) {
	idle := 300 * time.Millisecond
	timer := time.NewTimer(idle)
	done := make(chan struct{})
	var lines []string
	go func() {
		defer close(done)
		for {
			_, err := q.Pop(func(obj interface{}, _ bool) error {
				deltas := obj.(cache.Deltas)
				if store != nil {
					applyToStore(deltas, store)
				}
				lines = append(lines, formatDeltas(deltas))
				return nil
			})
			if err != nil {
				return
			}
			timer.Reset(idle)
		}
	}()
	<-timer.C
	q.Close()
	<-done
	if len(lines) == 0 {
		fmt.Println("   （队列为空）")
	}
	for _, line := range lines {
		fmt.Println("   " + line)
	}
}

// applyToStore 把一列事件按时间顺序应用到缓存上：与 client-go 的 processDeltas 逻辑一致。
func applyToStore(deltas cache.Deltas, store cache.Indexer) {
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
}

// formatDeltas 把一次 Pop 取到的内容打印成一行，例如 "[Updated rv=11, Updated rv=12] node-a"。
func formatDeltas(deltas cache.Deltas) string {
	if len(deltas) == 1 {
		switch obj := deltas[0].Object.(type) {
		case cache.ReplacedAllInfo:
			names := make([]string, 0, len(obj.Objects))
			for _, o := range obj.Objects {
				names = append(names, o.(*corev1.Node).Name)
			}
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[ReplacedAll rv=%s 对象=%v]", obj.ResourceVersion, names)
		case cache.BookmarkInfo:
			return fmt.Sprintf("一次 Pop 取到 1 个事件：[Bookmark rv=%s]", obj.ResourceVersion)
		case cache.SyncAllInfo:
			return "一次 Pop 取到 1 个事件：[SyncAll]"
		}
	}

	types := make([]string, 0, len(deltas))
	name := ""
	for _, d := range deltas {
		types = append(types, string(d.Type))
		switch obj := d.Object.(type) {
		case *corev1.Node:
			name = obj.Name
			types[len(types)-1] += " rv=" + obj.ResourceVersion
		case cache.DeletedFinalStateUnknown:
			name = obj.Key
			types[len(types)-1] += "(DeletedFinalStateUnknown)"
		}
	}
	return fmt.Sprintf("一次 Pop 取到 %d 个事件：%v  key=%s", len(deltas), types, name)
}
