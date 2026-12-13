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

package defrag // 与 plan.go 同包：直接测内部函数

import ( // 标准库
	"reflect" // reflect.DeepEqual：比较结果
	"testing" // 测试框架
) // import 结束

func TestPlanDefrag(t *testing.T) { // 表驱动测试
	tests := []struct { // 每行一个用例
		name              string              // 用例名
		nodes             []nodeView          // 输入的节点视图
		threshold         float64             // 碎片阈值
		maxPerNode        int32               // 单节点驱逐上限
		wantDrains        map[string][]string // 期望的驱逐计划（pod 用 key 表示）
		wantStranded      int64               // 期望的当前搁浅数
		wantStrandedAfter int64               // 期望的执行后搁浅数
	}{ // 用例列表开始
		{ // 用例 1 开始
			name:       "empties the node that uses the fewest GPUs", // 用例 1：优先清空最空的节点
			threshold:  0.5,                                          // 阈值 50%
			maxPerNode: 1,                                            // 单节点最多驱逐 1 个
			nodes: []nodeView{ // 两个节点
				{Name: "a", Total: 4, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 1}}}, // a：4 块 GPU 只用 1 块 → 碎片
				{Name: "b", Total: 4, Pods: []podView{ // b：4 块用 3 块 → 也碎片但更满
					{Namespace: "ns", Name: "p2", GPUs: 1}, // p2：1 块
					{Namespace: "ns", Name: "p3", GPUs: 1}, // p3：1 块
					{Namespace: "ns", Name: "p4", GPUs: 1}, // p4：1 块
				}}, // b 的 Pod 列表结束
			}, // 节点列表结束
			wantDrains:        map[string][]string{"a": {"ns/p1"}}, // 只清空 a：p1 搬到 b
			wantStranded:      3,                                   // a 的 3 块空闲算搁浅
			wantStrandedAfter: 0,                                   // 搬走后归零
		}, // 期望值结束
		{ // 用例 2 开始
			name:       "leaves a node alone when its pods fit nowhere else", // 用例 2：放不下就不动
			threshold:  0.5,                                                  // 阈值 50%
			maxPerNode: 10,                                                   // 上限放宽
			nodes: []nodeView{ // 节点列表开始
				{Name: "a", Total: 8, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 2}}}, // a：8 块用 2 块 → 碎片
				{Name: "b", Total: 2, Pods: []podView{{Namespace: "ns", Name: "p2", GPUs: 2}}}, // b：2 块全占满
			}, // 节点列表结束
			wantDrains:        map[string][]string{}, // p1 放不进 b（b 剩 0）：没有计划
			wantStranded:      6,                     // a 的 6 块搁浅
			wantStrandedAfter: 6,                     // 计划执行后仍搁浅
		}, // 期望值结束
		{ // 用例 3 开始
			name:       "ignores free nodes and fully used nodes", // 用例 3：空节点和满节点都不算碎片
			threshold:  0.5,                                       // 阈值 50%
			maxPerNode: 1,                                         // 上限 1
			nodes: []nodeView{ // 节点列表开始
				{Name: "free", Total: 4}, // 空节点：使用率 0，不算碎片
				{Name: "full", Total: 2, Pods: []podView{ // 满节点：使用率 100%
					{Namespace: "ns", Name: "p1", GPUs: 1}, // p1：1 块
					{Namespace: "ns", Name: "p2", GPUs: 1}, // p2：1 块
				}}, // 满节点的 Pod 结束
			}, // 节点列表结束
			wantDrains:        map[string][]string{}, // 没有碎片节点
			wantStranded:      0,                     // 没有搁浅
			wantStrandedAfter: 0,                     // 执行后也是 0
		}, // 期望值结束
		{ // 用例 4 开始
			name:       "evicts at most maxPerNode pods from one node", // 用例 4：驱逐上限生效
			threshold:  0.5,                                            // 阈值 50%
			maxPerNode: 2,                                              // 单节点最多 2 个
			nodes: []nodeView{ // 节点列表开始
				{Name: "a", Total: 8, Pods: []podView{ // a：8 块用 3 块 → 碎片
					{Namespace: "ns", Name: "p3", GPUs: 1}, // p3：1 块
					{Namespace: "ns", Name: "p1", GPUs: 1}, // p1：1 块
					{Namespace: "ns", Name: "p2", GPUs: 1}, // p2：1 块
				}}, // a 的 Pod 列表结束
				{Name: "b", Total: 8, Pods: []podView{ // b：8 块用 5 块 → 也碎片
					{Namespace: "ns", Name: "p5", GPUs: 1}, // p5：1 块
					{Namespace: "ns", Name: "p6", GPUs: 1}, // p6：1 块
					{Namespace: "ns", Name: "p7", GPUs: 1}, // p7：1 块
					{Namespace: "ns", Name: "p8", GPUs: 1}, // p8：1 块
					{Namespace: "ns", Name: "p9", GPUs: 1}, // p9：1 块
				}}, // b 的 Pod 列表结束
			}, // 节点列表结束
			wantDrains:        map[string][]string{"a": {"ns/p1", "ns/p2"}}, // a 本轮只驱逐 2 个（上限），p3 留给下一轮
			wantStranded:      5,                                            // a 空 5 + b 空 3 = 8？不：a 空 5、b 空 3，但 b 更满后清，先只算 a
			wantStrandedAfter: 0,                                            // 两轮都完成后归零
		}, // 期望值结束
		{ // 用例 5 开始
			name:       "does not evict pods that are already terminating", // 用例 5：正在删除的 Pod 不再驱逐
			threshold:  0.5,                                                // 阈值 50%
			maxPerNode: 1,                                                  // 上限 1
			nodes: []nodeView{ // 节点列表开始
				{Name: "a", Total: 4, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 1, Terminating: true}}}, // p1 正在删
				{Name: "b", Total: 4, Pods: []podView{ // b：4 块用 3 块
					{Namespace: "ns", Name: "p2", GPUs: 1}, // p2：1 块
					{Namespace: "ns", Name: "p3", GPUs: 1}, // p3：1 块
					{Namespace: "ns", Name: "p4", GPUs: 1}, // p4：1 块
				}}, // b 的 Pod 列表结束
			}, // 节点列表结束
			wantDrains:        map[string][]string{"a": {}}, // a 进计划但没有可驱逐的 Pod（空列表也要占位）
			wantStranded:      3,                            // a 的空闲算搁浅
			wantStrandedAfter: 0,                            // p1 删完后 a 就空了
		}, // 期望值结束
	} // 用例列表结束

	for _, tc := range tests { // 逐用例执行
		t.Run(tc.name, func(t *testing.T) { // 子测试：每个用例独立报告
			plan := planDefrag(tc.nodes, tc.threshold, tc.maxPerNode) // 调用被测函数
			got := map[string][]string{}                              // 把结果转成同样的形状
			for node, pods := range plan.Drains {                     // 遍历计划
				got[node] = []string{}     // 初始化
				for _, pod := range pods { // 每个 Pod 取 key
					got[node] = append(got[node], pod.key()) // 转成 "namespace/name"
				} // for 结束
			} // for 结束
			if !reflect.DeepEqual(got, tc.wantDrains) { // 驱逐计划必须完全一致
				t.Errorf("drains = %v, want %v", got, tc.wantDrains) // 报告差异
			} // if 结束
			if plan.Stranded != tc.wantStranded || plan.StrandedAfter != tc.wantStrandedAfter { // 搁浅数必须一致
				t.Errorf("stranded = %d -> %d, want %d -> %d", // 报告差异
					plan.Stranded, plan.StrandedAfter, tc.wantStranded, tc.wantStrandedAfter) // 参数在下一行
			} // if 结束
		}) // 子测试结束
	} // for 结束
} // TestPlanDefrag 结束
