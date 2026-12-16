// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package v1beta1 contains API Schema definitions for the controlplane v1beta1 API group.
//
// It is served for the objects and manifests written in it, and holds the types alone: everything
// else about the kinds lives in v1beta2, the version the provider stores and works with.
//
// +kubebuilder:object:generate=true
// +groupName=controlplane.cluster.x-k8s.io
// +k8s:conversion-gen=github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2
package v1beta1
