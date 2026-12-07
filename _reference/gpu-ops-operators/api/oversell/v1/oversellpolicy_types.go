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
	// CPUResourceName is the extended resource that carries the oversold CPU.
	// Unit: millicores. 4000 means "4 cores' worth of CPU beyond the physical allocatable".
	CPUResourceName = "oversell.example.com/cpu"

	// MemoryResourceName is the extended resource that carries the oversold memory. Unit: bytes.
	MemoryResourceName = "oversell.example.com/memory"

	// PolicyAnnotation marks a node as managed by the OversellPolicy with that name.
	PolicyAnnotation = "oversell.example.com/policy"

	// BaselineAnnotation records the physical allocatable (JSON) that the oversold values were computed from.
	BaselineAnnotation = "oversell.example.com/baseline"

	// Finalizer keeps the policy object alive until the controller has undone its changes on every node.
	Finalizer = "oversell.example.com/cleanup"
)

// Baseline is the physical allocatable that the oversold values of a node were computed from.
// The controller stores it as JSON in BaselineAnnotation.
type Baseline struct {
	// cpu is the physical allocatable CPU, for example "4".
	// +kubebuilder:validation:Required
	CPU string `json:"cpu"`

	// memory is the physical allocatable memory, for example "16256008192".
	// +kubebuilder:validation:Required
	Memory string `json:"memory"`
}

// OversellPolicySpec defines the desired state of OversellPolicy.
// The CEL rule below rejects policies that would oversell control-plane nodes.
// +kubebuilder:validation:XValidation:rule="!('node-role.kubernetes.io/control-plane' in self.nodeSelector)",message="overselling control-plane nodes is not allowed"
type OversellPolicySpec struct {
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=10
	NodeSelector map[string]string `json:"nodeSelector"`

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage of
	// the physical allocatable CPU. 100 advertises an extra `oversell.example.com/cpu` amount
	// equal to the physical CPU (twice the CPU in total); 0 advertises nothing.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	CPUOvercommit int32 `json:"cpuOvercommit"`

	// memoryOvercommit is the extra memory advertised on each selected node, as a percentage
	// of the physical allocatable memory, with the same meaning as cpuOvercommit.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	MemoryOvercommit int32 `json:"memoryOvercommit"`
}

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct {
	// observedGeneration is the most recent generation seen by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional
	MatchedNodes int32 `json:"matchedNodes"`

	// oversoldNodes is the number of matched nodes that currently carry the oversold resources.
	// +optional
	OversoldNodes int32 `json:"oversoldNodes"`

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,path=oversellpolicies,shortName=osp
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit`
// +kubebuilder:printcolumn:name="Memory-Extra",type=integer,JSONPath=`.spec.memoryOvercommit`
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Oversold",type=integer,JSONPath=`.status.oversoldNodes`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API.
type OversellPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of OversellPolicy
	// +required
	Spec OversellPolicySpec `json:"spec"`

	// status defines the observed state of OversellPolicy
	// +optional
	Status OversellPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// OversellPolicyList contains a list of OversellPolicy.
type OversellPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []OversellPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &OversellPolicy{}, &OversellPolicyList{})
		return nil
	})
}
