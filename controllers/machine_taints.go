// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// taintsFieldManager is the field manager that owns the taints a TalosControlPlane puts on its
// Machines, and nothing else.
//
// The taints of a Machine are a list whose entries have separate owners: the control plane adds
// and removes its own and leaves alone what a person or another controller put there. Server-side
// apply does exactly that for a manager that applies the taints and nothing but the taints. The
// provider's main manager (ssa.ManagerName) applies whole Machines when it updates them in place,
// so the taints cannot be its: applied with a Machine they would all become its own, and applied
// without the Machine they would take the rest of the Machine out of its hands.
const taintsFieldManager = "capi-taloscontrolplane-taints"

// reconcileMachineTaints makes the taints of the control plane's machine template the taints this
// provider owns on the Machine, and writes the Machine as the API server returned it back into
// machine. The Machine controller of Cluster API then puts them on the node.
func (r *TalosControlPlaneReconciler) reconcileMachineTaints(ctx context.Context, tcp *controlplanev1.TalosControlPlane, machine *clusterv1.Machine) error {
	desired := tcp.Spec.MachineTemplate.Spec.Taints

	if machineTaintsApplied(machine, desired) {
		return nil
	}

	apply := &unstructured.Unstructured{}
	apply.SetAPIVersion(clusterv1.GroupVersion.String())
	apply.SetKind("Machine")
	apply.SetNamespace(machine.Namespace)
	apply.SetName(machine.Name)
	// An apply creates what it does not find. With the UID it finds this Machine or fails.
	apply.SetUID(machine.UID)

	if len(desired) > 0 {
		taints := make([]any, 0, len(desired))

		for i := range desired {
			taint, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&desired[i])
			if err != nil {
				return fmt.Errorf("failed to encode taint %s for %s: %w", desired[i].Key, klog.KObj(machine), err)
			}

			taints = append(taints, taint)
		}

		if err := unstructured.SetNestedSlice(apply.Object, taints, "spec", "taints"); err != nil {
			return fmt.Errorf("failed to encode the taints for %s: %w", klog.KObj(machine), err)
		}
	}

	if err := r.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(taintsFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("failed to apply the taints to %s: %w", klog.KObj(machine), err)
	}

	applied := &clusterv1.Machine{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(apply.Object, applied); err != nil {
		return fmt.Errorf("failed to decode %s after applying its taints: %w", klog.KObj(machine), err)
	}

	*machine = *applied

	return nil
}

// machineTaintsApplied reports whether the taints this provider owns on the Machine are the
// desired ones, each with the desired value and propagation, so that nothing has to be written.
func machineTaintsApplied(machine *clusterv1.Machine, desired []clusterv1.MachineTaint) bool {
	owned, wholeList, err := ownedMachineTaints(machine)
	if err != nil {
		// Applying is right whatever is owned; it only costs a request.
		return false
	}

	if wholeList {
		// The list is owned as one value, which is how an API without the Machine's schema keeps
		// it: what is on the Machine has to be what is desired, entry for entry.
		return equality.Semantic.DeepEqual(machine.Spec.Taints, desired)
	}

	if len(owned) != len(desired) {
		return false
	}

	for _, taint := range desired {
		if !slices.Contains(owned, machineTaintKey{Key: taint.Key, Effect: taint.Effect}) {
			return false
		}

		if !slices.Contains(machine.Spec.Taints, taint) {
			return false
		}
	}

	return true
}

// machineTaintKey is what tells one taint of a Machine from another.
type machineTaintKey struct {
	Key    string             `json:"key"`
	Effect corev1.TaintEffect `json:"effect"`
}

// ownedMachineTaints reads which taints of the Machine taintsFieldManager owns out of the
// Machine's managed fields. wholeList says that it owns the list as one value instead of entries
// of it.
//
// Managed fields are a set of field paths written as nested JSON objects ("FieldsV1"): a field is
// "f:<name>", and an entry of a list with keys is "k:" followed by its keys as a JSON object.
func ownedMachineTaints(machine *clusterv1.Machine) (owned []machineTaintKey, wholeList bool, err error) {
	for _, entry := range machine.ManagedFields {
		if entry.Manager != taintsFieldManager || entry.Operation != metav1.ManagedFieldsOperationApply || entry.Subresource != "" || entry.FieldsV1 == nil {
			continue
		}

		var fields struct {
			Spec struct {
				Taints map[string]json.RawMessage `json:"f:taints"`
			} `json:"f:spec"`
		}

		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			return nil, false, fmt.Errorf("failed to read the managed fields of %s: %w", klog.KObj(machine), err)
		}

		if fields.Spec.Taints == nil {
			continue
		}

		for path := range fields.Spec.Taints {
			keys, isEntry := strings.CutPrefix(path, "k:")
			if !isEntry {
				continue
			}

			var key machineTaintKey

			if err := json.Unmarshal([]byte(keys), &key); err != nil {
				return nil, false, fmt.Errorf("failed to read the managed fields of %s: %w", klog.KObj(machine), err)
			}

			owned = append(owned, key)
		}

		if len(owned) == 0 {
			wholeList = true
		}
	}

	return owned, wholeList, nil
}
