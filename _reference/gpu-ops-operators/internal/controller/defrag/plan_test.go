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

package defrag

import (
	"reflect"
	"testing"
)

func TestPlanDefrag(t *testing.T) {
	tests := []struct {
		name              string
		nodes             []nodeView
		threshold         float64
		maxPerNode        int32
		wantDrains        map[string][]string
		wantStranded      int64
		wantStrandedAfter int64
	}{
		{
			name:       "empties the node that uses the fewest GPUs",
			threshold:  0.5,
			maxPerNode: 1,
			nodes: []nodeView{
				{Name: "a", Total: 4, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 1}}},
				{Name: "b", Total: 4, Pods: []podView{
					{Namespace: "ns", Name: "p2", GPUs: 1},
					{Namespace: "ns", Name: "p3", GPUs: 1},
					{Namespace: "ns", Name: "p4", GPUs: 1},
				}},
			},
			wantDrains:        map[string][]string{"a": {"ns/p1"}},
			wantStranded:      3,
			wantStrandedAfter: 0,
		},
		{
			name:       "leaves a node alone when its pods fit nowhere else",
			threshold:  0.5,
			maxPerNode: 10,
			nodes: []nodeView{
				{Name: "a", Total: 8, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 2}}},
				{Name: "b", Total: 2, Pods: []podView{{Namespace: "ns", Name: "p2", GPUs: 2}}},
			},
			wantDrains:        map[string][]string{},
			wantStranded:      6,
			wantStrandedAfter: 6,
		},
		{
			name:       "ignores free nodes and fully used nodes",
			threshold:  0.5,
			maxPerNode: 1,
			nodes: []nodeView{
				{Name: "free", Total: 4},
				{Name: "full", Total: 2, Pods: []podView{
					{Namespace: "ns", Name: "p1", GPUs: 1},
					{Namespace: "ns", Name: "p2", GPUs: 1},
				}},
			},
			wantDrains:        map[string][]string{},
			wantStranded:      0,
			wantStrandedAfter: 0,
		},
		{
			name:       "evicts at most maxPerNode pods from one node",
			threshold:  0.5,
			maxPerNode: 2,
			nodes: []nodeView{
				{Name: "a", Total: 8, Pods: []podView{
					{Namespace: "ns", Name: "p3", GPUs: 1},
					{Namespace: "ns", Name: "p1", GPUs: 1},
					{Namespace: "ns", Name: "p2", GPUs: 1},
				}},
				{Name: "b", Total: 8, Pods: []podView{
					{Namespace: "ns", Name: "p5", GPUs: 1},
					{Namespace: "ns", Name: "p6", GPUs: 1},
					{Namespace: "ns", Name: "p7", GPUs: 1},
					{Namespace: "ns", Name: "p8", GPUs: 1},
					{Namespace: "ns", Name: "p9", GPUs: 1},
				}},
			},
			wantDrains:        map[string][]string{"a": {"ns/p1", "ns/p2"}},
			wantStranded:      5,
			wantStrandedAfter: 0,
		},
		{
			name:       "does not evict pods that are already terminating",
			threshold:  0.5,
			maxPerNode: 1,
			nodes: []nodeView{
				{Name: "a", Total: 4, Pods: []podView{{Namespace: "ns", Name: "p1", GPUs: 1, Terminating: true}}},
				{Name: "b", Total: 4, Pods: []podView{
					{Namespace: "ns", Name: "p2", GPUs: 1},
					{Namespace: "ns", Name: "p3", GPUs: 1},
					{Namespace: "ns", Name: "p4", GPUs: 1},
				}},
			},
			wantDrains:        map[string][]string{"a": {}},
			wantStranded:      3,
			wantStrandedAfter: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan := planDefrag(tc.nodes, tc.threshold, tc.maxPerNode)
			got := map[string][]string{}
			for node, pods := range plan.Drains {
				got[node] = []string{}
				for _, pod := range pods {
					got[node] = append(got[node], pod.key())
				}
			}
			if !reflect.DeepEqual(got, tc.wantDrains) {
				t.Errorf("drains = %v, want %v", got, tc.wantDrains)
			}
			if plan.Stranded != tc.wantStranded || plan.StrandedAfter != tc.wantStrandedAfter {
				t.Errorf("stranded = %d -> %d, want %d -> %d",
					plan.Stranded, plan.StrandedAfter, tc.wantStranded, tc.wantStrandedAfter)
			}
		})
	}
}
