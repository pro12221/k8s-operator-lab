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

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// OversellPolicySpec defines the desired state of OversellPolicy.
type OversellPolicySpec struct {
	// nodeSelector selects the nodes this policy applies to. Every label must match.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinProperties=1
	NodeSelector map[string]string `json:"nodeSelector"`

	// cpuOvercommit is the extra CPU advertised on each selected node, as a percentage
	// of the physical allocatable CPU.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=900
	CPUOvercommit int32 `json:"cpuOvercommit"`
}

// OversellPolicyStatus defines the observed state of OversellPolicy.
type OversellPolicyStatus struct {
	// matchedNodes is the number of nodes that match spec.nodeSelector.
	// +optional
	MatchedNodes int32 `json:"matchedNodes"`

	// conditions represent the current state of the OversellPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="CPU-Extra",type=integer,JSONPath=`.spec.cpuOvercommit`
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=`.status.matchedNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// OversellPolicy is the Schema for the oversellpolicies API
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

// OversellPolicyList contains a list of OversellPolicy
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
