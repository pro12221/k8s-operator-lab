/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package defrag // 碎片整理的规划逻辑（纯计算，不发 API 请求）

import "sort" // sort.SliceStable：稳定排序

// podView is what the planner needs to know about one GPU pod.
type podView struct { // 规划器眼中的一个 Pod
	Namespace string // 所在 namespace
	Name      string // Pod 名
	GPUs      int64  // 申请了几块 GPU

	// Terminating pods are on their way out, so they need no eviction.
	Terminating bool // 已经在删除中：不需要再驱逐

	// Permanent pods cannot be evicted, for example because they have no owner that
	// would recreate them. A node with a permanent pod is never drained.
	Permanent bool // 不可驱逐（例如没有属主）
} // podView 结束

func (p podView) key() string { return p.Namespace + "/" + p.Name } // key = "namespace/name"

// nodeView is what the planner needs to know about one GPU node.
type nodeView struct { // 规划器眼中的一个节点
	Name  string    // 节点名
	Total int64     // GPU 总数
	Pods  []podView // 上面跑的 GPU Pod
} // nodeView 结束

// used returns the number of GPUs requested by the pods on the node. Terminating pods still count:
// until they are gone their GPUs are not free.
func (n nodeView) used() int64 { // 已用的 GPU 数
	var sum int64              // 累计
	for _, p := range n.Pods { // 遍历每个 Pod
		sum += p.GPUs // 累加它申请的 GPU
	} // for 结束
	return sum // 返回合计
} // used 结束

func (n nodeView) usage() float64 { // 使用率 = 已用 / 总数
	if n.Total == 0 { // 没有分母
		return 0 // 按 0 算
	} // if 结束
	return float64(n.used()) / float64(n.Total) // 浮点除法
} // usage 结束

// gpuPlan is the outcome of planDefrag.
type gpuPlan struct { // 规划结果
	// Stranded is the number of GPUs that sit idle on fragmented nodes.
	Stranded int64 // 当前搁浅的 GPU 数

	// StrandedAfter is the Stranded count once every planned drain has completed.
	StrandedAfter int64 // 计划执行完后的搁浅数

	// Total is the number of GPUs on all selected nodes.
	Total int64 // 全部节点的 GPU 总数

	// Drains maps a node name to the pods that should leave it, in eviction order.
	Drains map[string][]podView // 节点名 → 要赶走的 Pod 列表
} // gpuPlan 结束

// planDefrag decides which fragmented nodes to empty. It is a pure function: it makes no API calls,
// which is what makes it easy to unit test.
//
// A node is fragmented when it runs GPU pods but its usage is below the threshold. Its idle GPUs are
// counted as "stranded". The planner walks the fragmented nodes from the emptiest to the busiest and
// empties each one whose pods all fit into the remaining headroom of the other nodes.
func planDefrag(nodes []nodeView, threshold float64, maxPerNode int32) gpuPlan { // 参数：节点视图、阈值、单节点驱逐上限
	var total, stranded int64 // GPU 总数、搁浅数
	var fragmented []nodeView // 碎片化节点的列表
	for _, n := range nodes { // 先做统计
		total += n.Total                            // 累计总数
		if n.usage() > 0 && n.usage() < threshold { // 有 Pod 在跑但低于阈值 = 碎片化
			fragmented = append(fragmented, n) // 记入列表
			stranded += n.Total - n.used()     // 它的空闲 GPU 算搁浅
		} // if 结束
	} // for 结束

	plan := gpuPlan{Drains: map[string][]podView{}, Stranded: stranded, StrandedAfter: stranded, Total: total} // 初始化结果
	if total == 0 {                                                                                            // 集群里没有 GPU
		return plan // 直接返回空计划
	} // if 结束

	// Empty the emptiest nodes first: they free the most GPUs for the fewest evictions.
	sort.SliceStable(fragmented, func(i, j int) bool { // 稳定排序：从最空到最忙
		if fragmented[i].usage() != fragmented[j].usage() { // 使用率不同
			return fragmented[i].usage() < fragmented[j].usage() // 使用率小的在前
		} // if 结束
		return fragmented[i].Name < fragmented[j].Name // 相同时按名字排序，保证结果稳定
	}) // 排序结束

	headroom := make(map[string]int64, len(nodes)) // 每个节点的剩余容量
	for _, n := range nodes {                      // 遍历每个节点
		headroom[n.Name] = n.Total - n.used() // 总数 - 已用
	} // for 结束

	for _, src := range fragmented { // 逐个考虑碎片化节点
		movable := make([]podView, 0, len(src.Pods)) // 可搬走的 Pod
		permanent := false                           // 有没有不可驱逐的 Pod
		for _, p := range src.Pods {                 // 分类
			switch { // 三种情况
			case p.Terminating: // 正在删除：跳过，不用管
			case p.Permanent: // 不可驱逐
				permanent = true // 记下标记
			default: // 普通可驱逐 Pod
				movable = append(movable, p) // 加入可搬列表
			} // switch 结束
		} // for 结束
		if permanent { // 有不可驱逐的 Pod
			continue // 这个节点永远空不出来：跳过
		} // if 结束
		sort.SliceStable(movable, func(i, j int) bool { // 大 Pod 排前面：先搬大的更容易塞满
			if movable[i].GPUs != movable[j].GPUs { // GPU 数不同
				return movable[i].GPUs > movable[j].GPUs // 大的在前
			} // if 结束
			return movable[i].key() < movable[j].key() // 相同时按名字稳定
		}) // 排序结束

		// Try the move on a copy first: if the pods do not fit anywhere else, this node is left alone.
		sim := make(map[string]int64, len(headroom)) // 复制一份剩余容量
		for name, free := range headroom {           // 复制每个条目
			sim[name] = free // 复制
		} // for 结束
		if !placeAll(sim, src.Name, movable) { // 模拟搬移：放不下
			continue // 放弃这个节点
		} // if 结束
		headroom = sim                     // 模拟成功：采纳这份新容量
		stranded -= src.Total - src.used() // 这个节点不再搁浅
		plan.StrandedAfter = stranded      // 更新预测值

		take := min(int(maxPerNode), len(movable)) // 单节点驱逐上限（min 是内置函数）
		plan.Drains[src.Name] = movable[:take]     // 记入计划（超过上限的留给下一轮）
	} // for 结束

	plan.StrandedAfter = stranded // 修正：上面已同步更新，这里再兜底一次
	return plan                   // 返回最终计划
} // planDefrag 结束

// placeAll moves every pod into the node with the smallest headroom that still fits it, which is
// what packs the cluster. It reports false as soon as one pod has nowhere to go.
func placeAll(headroom map[string]int64, exclude string, pods []podView) bool { // 尽量塞满：挑剩余容量最小的能装下的节点
	for _, p := range pods { // 逐个 Pod 安置
		best := ""                         // 最佳目标节点
		for name, free := range headroom { // 遍历所有节点
			if name == exclude || free < p.GPUs { // 排除来源节点和装不下的
				continue // 看下一个节点
			} // if 结束
			if best == "" || free < headroom[best] || (free == headroom[best] && name < best) { // 剩余更少（或相同但名字更小）的更优
				best = name // 更新最佳
			} // if 结束
		} // for 结束
		if best == "" { // 一个能装下的都没有
			return false // 失败：整个搬移方案作废
		} // if 结束
		headroom[best] -= p.GPUs // 扣减目标节点的剩余容量
	} // for 结束
	return true // 全部安置成功
} // placeAll 结束
