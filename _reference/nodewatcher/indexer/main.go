// indexer：观察 Indexer 内部的三张表，以及"按字段查询"为什么快。对应教程第 07 集。
//
// 运行：go run ./indexer
package main

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在"ready"索引下应该出现的索引值。
func readyIndexFunc(obj interface{}) ([]string, error) {
	node := obj.(*corev1.Node)
	status := string(corev1.ConditionUnknown)
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			status = string(cond.Status)
		}
	}
	return []string{status}, nil
}

// nodeNameIndexFunc 按 Pod 的 spec.nodeName 建索引，第 4 章的 GPU Defragmenter 用的就是它。
func nodeNameIndexFunc(obj interface{}) ([]string, error) {
	return []string{obj.(*corev1.Pod).Spec.NodeName}, nil
}

// gpuIndexFunc 给"申请了 GPU 的 Pod"建索引：申请了的索引值是 true，否则是 false。
func gpuIndexFunc(obj interface{}) ([]string, error) {
	pod := obj.(*corev1.Pod)
	for i := range pod.Spec.Containers {
		if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok {
			return []string{"true"}, nil
		}
	}
	return []string{"false"}, nil
}

func main() {
	// ---------- 第 1 部分：三张表长什么样 ----------
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{"ready": readyIndexFunc})
	for _, n := range []*corev1.Node{node("gpu-01", true), node("gpu-02", true), node("gpu-03", false)} {
		_ = indexer.Add(n)
	}

	fmt.Println("① 放入 3 个节点之后，索引里的内容：")
	showIndex(indexer, "ready")

	// ---------- 第 2 部分：对象变化时，索引如何跟着变 ----------
	fmt.Println("② gpu-02 变成 NotReady，调用 indexer.Update()：")
	changed := node("gpu-02", false)
	changed.ResourceVersion = "8"
	_ = indexer.Update(changed)
	showIndex(indexer, "ready")

	fmt.Println("③ 删除 gpu-03，调用 indexer.Delete()：")
	_ = indexer.Delete(node("gpu-03", false))
	showIndex(indexer, "ready")

	// ---------- 第 3 部分：按索引查询与全量遍历的对比 ----------
	fmt.Println("④ 放入 5 万个 Pod：分布在 20 个节点上，其中 20 个申请了 GPU。每种查法重复 20 次取平均：")
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		"spec.nodeName": nodeNameIndexFunc,
		"requests-gpu":  gpuIndexFunc,
		"namespace":     cache.MetaNamespaceIndexFunc,
	})
	for i := 0; i < 50000; i++ {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%05d", i), Namespace: "default"},
			Spec:       corev1.PodSpec{NodeName: fmt.Sprintf("node-%02d", i%20)},
		}
		if i%2500 == 0 { // 每个节点上一个
			pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			}}}
		}
		_ = pods.Add(pod)
	}

	// 查询条件一：某个节点上的 Pod，命中 2500 个（占 5%）。
	byIndex := average(20, func() {
		got, err := pods.ByIndex("spec.nodeName", "node-07")
		if err != nil || len(got) != 2500 {
			panic(fmt.Sprint(len(got), err))
		}
	})
	byScan := average(20, func() {
		var n int
		for _, item := range pods.List() {
			if item.(*corev1.Pod).Spec.NodeName == "node-07" {
				n++
			}
		}
		if n != 2500 {
			panic(n)
		}
	})
	fmt.Printf("   查询 node-07 上的 Pod（命中 2500 个）\n")
	fmt.Printf("     ByIndex(\"spec.nodeName\", \"node-07\")  平均每次 %v\n", byIndex)
	fmt.Printf("     List() 之后逐个比较 spec.nodeName    平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex))

	// 查询条件二：申请了 GPU 的 Pod，只命中 20 个（占 0.04%）。
	byIndex = average(20, func() {
		got, err := pods.ByIndex("requests-gpu", "true")
		if err != nil || len(got) != 20 {
			panic(fmt.Sprint(len(got), err))
		}
	})
	byScan = average(20, func() {
		var n int
		for _, item := range pods.List() {
			pod := item.(*corev1.Pod)
			for i := range pod.Spec.Containers {
				if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok {
					n++
					break
				}
			}
		}
		if n != 20 {
			panic(n)
		}
	})
	fmt.Printf("   查询申请了 GPU 的 Pod（命中 20 个）\n")
	fmt.Printf("     ByIndex(\"requests-gpu\", \"true\")      平均每次 %v\n", byIndex)
	fmt.Printf("     List() 之后逐个检查 requests           平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex))

	// 内置的 namespace 索引同样可用。
	inBatch, _ := pods.ByIndex("namespace", "default")
	fmt.Printf("   ByIndex(\"namespace\", \"default\")        查到 %d 个\n", len(inBatch))

	// ---------- 第 4 部分：查询没有注册过的索引会报错 ----------
	_, err := pods.ByIndex("status.phase", "Running")
	fmt.Printf("⑤ 查询没有注册的索引：%v\n", err)
}

// average 运行 f 共 n 次，返回平均耗时。
func average(n int, f func()) time.Duration {
	var total time.Duration
	for i := 0; i < n; i++ {
		started := time.Now()
		f()
		total += time.Since(started)
	}
	return total / time.Duration(n)
}

// showIndex 打印某个索引下所有的"索引值 -> 对象 key 集合"。
func showIndex(indexer cache.Indexer, name string) {
	for _, value := range indexer.ListIndexFuncValues(name) {
		keys, _ := indexer.IndexKeys(name, value)
		fmt.Printf("   indices[%q][%q] = %v\n", name, value, keys)
	}
	fmt.Printf("   items 里的 key = %v\n", indexer.ListKeys())
}

func node(name string, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}},
	}
}
