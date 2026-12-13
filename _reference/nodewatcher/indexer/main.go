// indexer：观察 Indexer 内部的三张表，以及"按字段查询"为什么快。对应教程第 07 集。
//
// 运行：go run ./indexer
package main // 可执行程序的入口包

import ( // 第一组：标准库
	"fmt"  // Printf：输出
	"time" // time.Now / time.Since：测量耗时
	// 第二组：k8s.io
	corev1 "k8s.io/api/core/v1"                   // Node、Pod
	"k8s.io/apimachinery/pkg/api/resource"        // resource.MustParse：解析 "1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1" // ObjectMeta
	"k8s.io/client-go/tools/cache"                // Indexer 及各种 IndexFunc
) // import 结束

// readyIndexFunc 是 IndexFunc：输入一个对象，输出它在"ready"索引下应该出现的索引值。
func readyIndexFunc(obj interface{}) ([]string, error) { // 签名由 cache.IndexFunc 规定
	node := obj.(*corev1.Node)                    // 断言回节点类型
	status := string(corev1.ConditionUnknown)     // 默认 Unknown：条件列表里没有 Ready 时
	for _, cond := range node.Status.Conditions { // 遍历节点的所有条件
		if cond.Type == corev1.NodeReady { // 找到 Ready 条件
			status = string(cond.Status) // 用它的状态（True/False）做索引值
		} // if 结束
	} // for 结束
	return []string{status}, nil // 一个对象只属于一个索引值；nil 表示没有出错
} // readyIndexFunc 结束

// nodeNameIndexFunc 按 Pod 的 spec.nodeName 建索引，第 4 章的 GPU Defragmenter 用的就是它。
func nodeNameIndexFunc(obj interface{}) ([]string, error) { // 签名同样是 cache.IndexFunc
	return []string{obj.(*corev1.Pod).Spec.NodeName}, nil // 断言 + 取字段，一行完成
} // nodeNameIndexFunc 结束

// gpuIndexFunc 给"申请了 GPU 的 Pod"建索引：申请了的索引值是 true，否则是 false。
func gpuIndexFunc(obj interface{}) ([]string, error) { // 索引值是人为定义的：这里只用 true/false 两个
	pod := obj.(*corev1.Pod)             // 断言回 Pod
	for i := range pod.Spec.Containers { // 遍历每个容器（只要下标）
		if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok { // map 取值的 ok 写法：申请了 GPU
			return []string{"true"}, nil // 索引值 true
		} // if 结束
	} // for 结束
	return []string{"false"}, nil // 没有任何容器申请 GPU：索引值 false
} // gpuIndexFunc 结束

func main() { // 程序入口
	// ---------- 第 1 部分：三张表长什么样 ----------
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{"ready": readyIndexFunc})      // key 函数 + 一个叫 "ready" 的索引
	for _, n := range []*corev1.Node{node("gpu-01", true), node("gpu-02", true), node("gpu-03", false)} { // 三个节点
		_ = indexer.Add(n) // 逐个放进缓存；_ 丢弃 Add 的返回值
	} // for 结束

	fmt.Println("① 放入 3 个节点之后，索引里的内容：") // 输出小节的标题行
	showIndex(indexer, "ready")         // 打印这张索引表

	// ---------- 第 2 部分：对象变化时，索引如何跟着变 ----------
	fmt.Println("② gpu-02 变成 NotReady，调用 indexer.Update()：") // 演示更新
	changed := node("gpu-02", false)                         // 新版本的对象
	changed.ResourceVersion = "8"                            // 手动给个版本号
	_ = indexer.Update(changed)                              // 更新：索引自动跟着搬家
	showIndex(indexer, "ready")                              // 再打印一次：gpu-02 搬到了 False

	fmt.Println("③ 删除 gpu-03，调用 indexer.Delete()：") // 演示删除
	_ = indexer.Delete(node("gpu-03", false))       // 删除后从索引表里消失
	showIndex(indexer, "ready")                     // 再打印一次

	// ---------- 第 3 部分：按索引查询与全量遍历的对比 ----------
	fmt.Println("④ 放入 5 万个 Pod：分布在 20 个节点上，其中 20 个申请了 GPU。每种查法重复 20 次取平均：") // 演示性能
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{    // 三个索引一起注册
		"spec.nodeName": nodeNameIndexFunc,            // 按所在节点建索引
		"requests-gpu":  gpuIndexFunc,                 // 按是否申请 GPU 建索引
		"namespace":     cache.MetaNamespaceIndexFunc, // 内置的：按 namespace 建索引
	}) // 三个索引注册结束
	for i := 0; i < 50000; i++ { // 造 5 万个 Pod
		pod := &corev1.Pod{ // 复合字面量造 Pod
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%05d", i), Namespace: "default"}, // %05d 补零
			Spec:       corev1.PodSpec{NodeName: fmt.Sprintf("node-%02d", i%20)},                  // %02d：20 个节点轮流
		} // Pod 字面量结束
		if i%2500 == 0 { // 每个节点上一个
			pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{ // 给这个容器申请 GPU
				Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}, // 申请 1 块
			}}} // 三层括号：容器列表 → 容器字面量 → Resources 结构结束
		} // if 结束
		_ = pods.Add(pod) // 放进缓存
	} // for 结束

	// 查询条件一：某个节点上的 Pod，命中 2500 个（占 5%）。
	byIndex := average(20, func() { // 走索引查 20 次取平均
		got, err := pods.ByIndex("spec.nodeName", "node-07") // 索引查询：O(命中数)
		if err != nil || len(got) != 2500 {                  // 结果必须正好 2500 个
			panic(fmt.Sprint(len(got), err)) // 不对就崩溃
		} // if 结束
	}) // 匿名函数传给 average 结束
	byScan := average(20, func() { // 全量遍历查 20 次取平均
		var n int                          // 计数
		for _, item := range pods.List() { // 取出全部 5 万个
			if item.(*corev1.Pod).Spec.NodeName == "node-07" { // 逐个比较字段
				n++ // 命中
			} // if 结束
		} // for 结束
		if n != 2500 { // 结果必须一致
			panic(n) // 不对就崩溃
		} // if 结束
	}) // 匿名函数结束
	fmt.Printf("   查询 node-07 上的 Pod（命中 2500 个）\n")                                                                   // 输出标题
	fmt.Printf("     ByIndex(\"spec.nodeName\", \"node-07\")  平均每次 %v\n", byIndex)                                    // 索引耗时
	fmt.Printf("     List() 之后逐个比较 spec.nodeName    平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex)) // 遍历耗时和倍数

	// 查询条件二：申请了 GPU 的 Pod，只命中 20 个（占 0.04%）。
	byIndex = average(20, func() { // 走索引（注意 = 不是 :=，复用上面的变量）
		got, err := pods.ByIndex("requests-gpu", "true") // 索引查询
		if err != nil || len(got) != 20 {                // 命中 20 个
			panic(fmt.Sprint(len(got), err)) // 不对就崩溃
		} // if 结束
	}) // 匿名函数结束
	byScan = average(20, func() { // 全量遍历
		var n int                          // 计数
		for _, item := range pods.List() { // 全部 5 万个
			pod := item.(*corev1.Pod)            // 断言
			for i := range pod.Spec.Containers { // 检查每个容器
				if _, ok := pod.Spec.Containers[i].Resources.Requests["nvidia.com/gpu"]; ok { // 申请了 GPU
					n++   // 计数
					break // 一个 Pod 只数一次
				} // if 结束
			} // for 结束
		} // for 结束
		if n != 20 { // 结果必须一致
			panic(n) // 不对就崩溃
		} // if 结束
	}) // 匿名函数结束
	fmt.Printf("   查询申请了 GPU 的 Pod（命中 20 个）\n")                                                                         // 输出标题
	fmt.Printf("     ByIndex(\"requests-gpu\", \"true\")      平均每次 %v\n", byIndex)                                      // 索引耗时
	fmt.Printf("     List() 之后逐个检查 requests           平均每次 %v，是索引的 %.0f 倍\n", byScan, float64(byScan)/float64(byIndex)) // 倍数更悬殊

	// 内置的 namespace 索引同样可用。
	inBatch, _ := pods.ByIndex("namespace", "default")                                  // 内置索引查询；_ 丢弃错误
	fmt.Printf("   ByIndex(\"namespace\", \"default\")        查到 %d 个\n", len(inBatch)) // 全部 5 万个

	// ---------- 第 4 部分：查询没有注册过的索引会报错 ----------
	_, err := pods.ByIndex("status.phase", "Running") // 这个索引没注册过
	fmt.Printf("⑤ 查询没有注册的索引：%v\n", err)               // 打印报错信息
} // main 结束

// average 运行 f 共 n 次，返回平均耗时。
func average(n int, f func()) time.Duration { // f 是无参函数：由调用方定义要测的操作
	var total time.Duration  // 累计耗时
	for i := 0; i < n; i++ { // 循环 n 次
		started := time.Now()        // 开始计时
		f()                          // 执行一次
		total += time.Since(started) // 累加
	} // for 结束
	return total / time.Duration(n) // 平均值
} // average 结束

// showIndex 打印某个索引下所有的"索引值 -> 对象 key 集合"。
func showIndex(indexer cache.Indexer, name string) { // name 是索引的名字（如 "ready"）
	for _, value := range indexer.ListIndexFuncValues(name) { // 这个索引下的所有索引值
		keys, _ := indexer.IndexKeys(name, value)                  // 属于这个索引值的全部 key
		fmt.Printf("   indices[%q][%q] = %v\n", name, value, keys) // %q 打印带引号的字符串
	} // for 结束
	fmt.Printf("   items 里的 key = %v\n", indexer.ListKeys()) // 三张表之外的 items 表
} // showIndex 结束

func node(name string, ready bool) *corev1.Node { // 构造节点的辅助函数
	status := corev1.ConditionFalse // 默认 NotReady
	if ready {                      // ready 为 true 时改成 Ready
		status = corev1.ConditionTrue // ConditionTrue = Ready
	} // if 结束
	return &corev1.Node{ // 复合字面量
		ObjectMeta: metav1.ObjectMeta{Name: name},                                                                   // 只有名字
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}}, // 只有 Ready 条件
	} // Node 字面量结束
} // node 结束
