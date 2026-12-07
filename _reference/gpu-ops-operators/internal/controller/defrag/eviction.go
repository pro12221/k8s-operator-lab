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
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Evicter issues policy/v1 Eviction requests. It is an interface so that tests can supply a fake.
type Evicter interface {
	Evict(ctx context.Context, eviction *policyv1.Eviction) error
}

// kubeEvicter calls the real Eviction API through a typed clientset.
type kubeEvicter struct {
	client kubernetes.Interface
}

// NewEvicter returns an Evicter backed by the Eviction API (policy/v1).
func NewEvicter(clientSet kubernetes.Interface) Evicter {
	return kubeEvicter{client: clientSet}
}

// Evict posts to /api/v1/namespaces/{namespace}/pods/{name}/eviction.
func (e kubeEvicter) Evict(ctx context.Context, eviction *policyv1.Eviction) error {
	return e.client.PolicyV1().Evictions(eviction.Namespace).Evict(ctx, eviction)
}

// gpuRequest returns the GPUs a pod reserves on its node: the larger of the largest init-container
// request and the sum of the regular container requests, which is how the scheduler counts resources.
func gpuRequest(pod *corev1.Pod, gpuName corev1.ResourceName) int64 {
	var sum, initMax int64
	for i := range pod.Spec.InitContainers {
		if q, ok := pod.Spec.InitContainers[i].Resources.Requests[gpuName]; ok {
			initMax = max(initMax, q.Value())
		}
	}
	for i := range pod.Spec.Containers {
		if q, ok := pod.Spec.Containers[i].Resources.Requests[gpuName]; ok {
			sum += q.Value()
		}
	}
	return max(sum, initMax)
}

// evictable reports whether evicting the pod helps: it must be running, not already terminating,
// and owned by a controller that recreates pods. A bare Pod would simply stay gone, and a DaemonSet
// Pod would come back on the same node.
func evictable(pod *corev1.Pod) bool {
	if pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return false
	}
	switch owner.Kind {
	case "ReplicaSet", "StatefulSet", "Job":
		return true
	}
	return false
}

// interesting is the event filter. Every Node event is relevant, but only Pods that request an
// extended resource are, which keeps ordinary pod churn out of the work queue.
func interesting(obj client.Object) bool {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return true
	}
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range containers {
			for name := range containers[i].Resources.Requests {
				if strings.Contains(string(name), "/") {
					return true
				}
			}
		}
	}
	return false
}
