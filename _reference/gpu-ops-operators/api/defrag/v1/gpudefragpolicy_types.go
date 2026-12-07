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

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// DrainAnnotation marks a node that the policy with that name has cordoned in order to empty it.
	DrainAnnotation = "defrag.example.com/drain"

	// Finalizer keeps the policy object alive until the controller has uncordoned every node it cordoned.
	Finalizer = "defrag.example.com/cleanup"
)

// GPUDefragPolicySpec defines the desired state of GPUDefragPolicy.
type GPUDefragPolicySpec struct {
	// nodeSelector selects the GPU nodes this policy looks at. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=10
	NodeSelector map[string]string `json:"nodeSelector"`

	// gpuResourceName is the extended resource that counts as one GPU.
	// +kubebuilder:validation:Required
	// +kubebuilder:default="nvidia.com/gpu"
	// +kubebuilder:validation:Pattern=`^[a-z0-9.-]+/[a-z0-9.-]+$`
	GPUResourceName string `json:"gpuResourceName"`

	// fragmentationThresholdPercent is the GPU usage percentage below which a node with at
	// least one GPU pod counts as fragmented. 50 means "a node that uses less than half of its GPUs".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	FragmentationThresholdPercent int32 `json:"fragmentationThresholdPercent"`

	// dryRun computes and reports the plan but never cordons a node or calls the Eviction API.
	// +optional
	// +kubebuilder:default=true
	DryRun *bool `json:"dryRun,omitempty"`

	// eviction controls real evictions. Pods are only evicted when dryRun is false
	// and eviction.enabled is true.
	// +optional
	Eviction EvictionConfig `json:"eviction,omitempty"`
}

// EvictionConfig is the second, independent switch for real evictions.
type EvictionConfig struct {
	// enabled is the master switch for real evictions.
	// +optional
	// +kubebuilder:default=false
	Enabled *bool `json:"enabled,omitempty"`

	// maxPerNode is the maximum number of pods evicted from one node in a single reconcile.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	MaxPerNode *int32 `json:"maxPerNode,omitempty"`
}

// GPUDefragPolicyStatus defines the observed state of GPUDefragPolicy.
type GPUDefragPolicyStatus struct {
	// observedGeneration is the most recent generation seen by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// fragmentPercent is the percentage of all GPUs on the selected nodes that sit idle on
	// fragmented nodes. 0 means every GPU is either busy or on a completely free node.
	// +optional
	FragmentPercent int32 `json:"fragmentPercent"`

	// projectedPercent is the fragmentPercent once the current plan has been carried out.
	// +optional
	ProjectedPercent int32 `json:"projectedPercent"`

	// nodes is the per-node GPU view of the last reconcile.
	// +listType=map
	// +listMapKey=name
	// +optional
	Nodes []NodeFragmentStatus `json:"nodes,omitempty"`

	// evictions lists the pods that were evicted, or that would be evicted in dryRun mode.
	// +listType=map
	// +listMapKey=pod
	// +optional
	Evictions []EvictionRecord `json:"evictions,omitempty"`

	// conditions represent the current state of the GPUDefragPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// NodeFragmentStatus is the GPU view of one node.
type NodeFragmentStatus struct {
	// name is the node name.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// gpuTotal is the number of GPUs advertised by the node.
	// +kubebuilder:validation:Minimum=0
	GPUTotal int64 `json:"gpuTotal"`

	// gpuUsed is the number of GPUs requested by the GPU pods on the node.
	// +kubebuilder:validation:Minimum=0
	GPUUsed int64 `json:"gpuUsed"`

	// gpuFree is gpuTotal minus gpuUsed.
	// +kubebuilder:validation:Minimum=0
	GPUFree int64 `json:"gpuFree"`

	// usagePercent is gpuUsed divided by gpuTotal, as a percentage.
	// +optional
	UsagePercent int32 `json:"usagePercent"`

	// fragmented is true when the node has GPU pods but its usage is below the threshold.
	// +optional
	Fragmented bool `json:"fragmented"`

	// draining is true when the policy has cordoned this node in order to empty it.
	// +optional
	Draining bool `json:"draining"`
}

// EvictionRecord is the outcome for one pod in the last reconcile.
type EvictionRecord struct {
	// pod is "namespace/name".
	// +kubebuilder:validation:Required
	Pod string `json:"pod"`

	// node is the node the pod was running on.
	// +kubebuilder:validation:Required
	Node string `json:"node"`

	// phase is Planned (reported only), Evicted, or Blocked (a PodDisruptionBudget said no).
	// +kubebuilder:validation:Enum=Planned;Evicted;Blocked
	Phase string `json:"phase"`

	// message explains the phase.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,path=gpudefragpolicies,shortName=gdp
// +kubebuilder:printcolumn:name="Threshold",type=integer,JSONPath=`.spec.fragmentationThresholdPercent`
// +kubebuilder:printcolumn:name="DryRun",type=boolean,JSONPath=`.spec.dryRun`
// +kubebuilder:printcolumn:name="Fragment",type=integer,JSONPath=`.status.fragmentPercent`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedPercent`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// GPUDefragPolicy is the Schema for the gpudefragpolicies API.
type GPUDefragPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of GPUDefragPolicy
	// +required
	Spec GPUDefragPolicySpec `json:"spec"`

	// status defines the observed state of GPUDefragPolicy
	// +optional
	Status GPUDefragPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// GPUDefragPolicyList contains a list of GPUDefragPolicy.
type GPUDefragPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []GPUDefragPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &GPUDefragPolicy{}, &GPUDefragPolicyList{})
		return nil
	})
}
