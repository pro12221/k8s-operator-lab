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

import "sort"

// podView is what the planner needs to know about one GPU pod.
type podView struct {
	Namespace string
	Name      string
	GPUs      int64

	// Terminating pods are on their way out, so they need no eviction.
	Terminating bool

	// Permanent pods cannot be evicted, for example because they have no owner that
	// would recreate them. A node with a permanent pod is never drained.
	Permanent bool
}

func (p podView) key() string { return p.Namespace + "/" + p.Name }

// nodeView is what the planner needs to know about one GPU node.
type nodeView struct {
	Name  string
	Total int64
	Pods  []podView
}

// used returns the number of GPUs requested by the pods on the node. Terminating pods still count:
// until they are gone their GPUs are not free.
func (n nodeView) used() int64 {
	var sum int64
	for _, p := range n.Pods {
		sum += p.GPUs
	}
	return sum
}

func (n nodeView) usage() float64 {
	if n.Total == 0 {
		return 0
	}
	return float64(n.used()) / float64(n.Total)
}

// gpuPlan is the outcome of planDefrag.
type gpuPlan struct {
	// Stranded is the number of GPUs that sit idle on fragmented nodes.
	Stranded int64

	// StrandedAfter is the Stranded count once every planned drain has completed.
	StrandedAfter int64

	// Total is the number of GPUs on all selected nodes.
	Total int64

	// Drains maps a node name to the pods that should leave it, in eviction order.
	Drains map[string][]podView
}

// planDefrag decides which fragmented nodes to empty. It is a pure function: it makes no API calls,
// which is what makes it easy to unit test.
//
// A node is fragmented when it runs GPU pods but its usage is below the threshold. Its idle GPUs are
// counted as "stranded". The planner walks the fragmented nodes from the emptiest to the busiest and
// empties each one whose pods all fit into the remaining headroom of the other nodes.
func planDefrag(nodes []nodeView, threshold float64, maxPerNode int32) gpuPlan {
	var total, stranded int64
	var fragmented []nodeView
	for _, n := range nodes {
		total += n.Total
		if n.usage() > 0 && n.usage() < threshold {
			fragmented = append(fragmented, n)
			stranded += n.Total - n.used()
		}
	}

	plan := gpuPlan{Drains: map[string][]podView{}, Stranded: stranded, StrandedAfter: stranded, Total: total}
	if total == 0 {
		return plan
	}

	// Empty the emptiest nodes first: they free the most GPUs for the fewest evictions.
	sort.SliceStable(fragmented, func(i, j int) bool {
		if fragmented[i].usage() != fragmented[j].usage() {
			return fragmented[i].usage() < fragmented[j].usage()
		}
		return fragmented[i].Name < fragmented[j].Name
	})

	headroom := make(map[string]int64, len(nodes))
	for _, n := range nodes {
		headroom[n.Name] = n.Total - n.used()
	}

	for _, src := range fragmented {
		movable := make([]podView, 0, len(src.Pods))
		permanent := false
		for _, p := range src.Pods {
			switch {
			case p.Terminating:
			case p.Permanent:
				permanent = true
			default:
				movable = append(movable, p)
			}
		}
		if permanent {
			continue
		}
		sort.SliceStable(movable, func(i, j int) bool {
			if movable[i].GPUs != movable[j].GPUs {
				return movable[i].GPUs > movable[j].GPUs
			}
			return movable[i].key() < movable[j].key()
		})

		// Try the move on a copy first: if the pods do not fit anywhere else, this node is left alone.
		sim := make(map[string]int64, len(headroom))
		for name, free := range headroom {
			sim[name] = free
		}
		if !placeAll(sim, src.Name, movable) {
			continue
		}
		headroom = sim
		stranded -= src.Total - src.used()
		plan.StrandedAfter = stranded

		take := min(int(maxPerNode), len(movable))
		plan.Drains[src.Name] = movable[:take]
	}

	plan.StrandedAfter = stranded
	return plan
}

// placeAll moves every pod into the node with the smallest headroom that still fits it, which is
// what packs the cluster. It reports false as soon as one pod has nowhere to go.
func placeAll(headroom map[string]int64, exclude string, pods []podView) bool {
	for _, p := range pods {
		best := ""
		for name, free := range headroom {
			if name == exclude || free < p.GPUs {
				continue
			}
			if best == "" || free < headroom[best] || (free == headroom[best] && name < best) {
				best = name
			}
		}
		if best == "" {
			return false
		}
		headroom[best] -= p.GPUs
	}
	return true
}
