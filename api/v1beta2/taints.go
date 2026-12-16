// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta2

import (
	"strings"

	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation/field"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/features"
)

// validateMachineTaints holds the taints of a machine template to the rules Cluster API holds the
// taints of a Machine to, so that a control plane is never admitted with taints its Machines
// would be refused. Cluster API keeps its own check in an internal package
// (internal/util/taints); this follows it.
func validateMachineTaints(taints []clusterv1.MachineTaint, taintsPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	if len(taints) > 0 && !features.Gates.Enabled(features.MachineTaintPropagation) {
		allErrs = append(allErrs, field.Forbidden(taintsPath, "taints are not allowed to be set when the feature gate MachineTaintPropagation is disabled"))
	}

	for i, taint := range taints {
		keyPath := taintsPath.Index(i).Child("key")

		switch {
		// Cluster API and its providers keep these for themselves.
		case taint.Key == clusterv1.NodeUninitializedTaint.Key, taint.Key == clusterv1.NodeOutdatedRevisionTaint.Key:
			allErrs = append(allErrs, field.Invalid(keyPath, taint.Key, "taint key is not allowed"))
		// The node and the node lifecycle controller keep these, except for the one a person sets.
		case strings.HasPrefix(taint.Key, "node.kubernetes.io/") && taint.Key != "node.kubernetes.io/out-of-service":
			allErrs = append(allErrs, field.Invalid(keyPath, taint.Key, "taint key must not have the prefix node.kubernetes.io/, except for node.kubernetes.io/out-of-service"))
		// The cloud controller manager and the kubelet keep these.
		case strings.HasPrefix(taint.Key, "node.cloudprovider.kubernetes.io/"):
			allErrs = append(allErrs, field.Invalid(keyPath, taint.Key, "taint key must not have the prefix node.cloudprovider.kubernetes.io/"))
		case taint.Key == "node-role.kubernetes.io/master":
			allErrs = append(allErrs, field.Invalid(keyPath, taint.Key, "taint is deprecated since 1.24 and should not be used anymore"))
		}

		for _, msg := range content.IsLabelKey(taint.Key) {
			allErrs = append(allErrs, field.Invalid(keyPath, taint.Key, msg))
		}
	}

	return allErrs
}
