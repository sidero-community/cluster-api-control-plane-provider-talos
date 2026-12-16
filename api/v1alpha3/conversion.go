// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1alpha3

import (
	"errors"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apimachineryconversion "k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	"sigs.k8s.io/controller-runtime/pkg/conversion"

	cabptv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	cpv1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// apiVersionGetter resolves a contract-versioned apiGroup/kind to a fully qualified apiVersion.
// The controller is expected to inject a getter at startup using SetAPIVersionGetter; the default
// implementation fails so misconfiguration is caught early.
var apiVersionGetter = func(_ schema.GroupKind) (string, error) {
	return "", errors.New("apiVersionGetter not set")
}

// SetAPIVersionGetter wires the function used to resolve a contract-versioned reference back to a
// fully qualified apiVersion when down-converting to v1alpha3.
func SetAPIVersionGetter(f func(gk schema.GroupKind) (string, error)) {
	apiVersionGetter = f
}

// ConvertTo converts this TalosControlPlane to the Hub version (v1beta2).
func (src *TalosControlPlane) ConvertTo(dstRaw conversion.Hub) error {
	dst := dstRaw.(*cpv1beta2.TalosControlPlane)
	if err := Convert_v1alpha3_TalosControlPlane_To_v1beta2_TalosControlPlane(src, dst, nil); err != nil {
		return err
	}

	if src.Spec.InfrastructureTemplate.Name != "" {
		infraRef, err := convertToContractVersionedObjectReference(&src.Spec.InfrastructureTemplate)
		if err != nil {
			return err
		}
		dst.Spec.MachineTemplate.Spec.InfrastructureRef = *infraRef
	}

	// Manually restore data.
	restored := &cpv1beta2.TalosControlPlane{}
	ok, err := utilconversion.UnmarshalData(src, restored)
	if err != nil {
		return err
	}

	// Recover intent for bool values converted to *bool.
	initialization := cpv1beta2.TalosControlPlaneInitializationStatus{}
	var restoredControlPlaneInitialized *bool
	if ok {
		restoredControlPlaneInitialized = restored.Status.Initialization.ControlPlaneInitialized
	}
	clusterv1.Convert_bool_To_Pointer_bool(src.Status.Initialized, ok, restoredControlPlaneInitialized, &initialization.ControlPlaneInitialized)
	if !reflect.DeepEqual(initialization, cpv1beta2.TalosControlPlaneInitializationStatus{}) {
		dst.Status.Initialization = initialization
	}

	// Recover intent for the counters converted to *int32: v1alpha3 cannot tell a count of zero
	// from a count that was never reported, so zero stays zero only when the hub said so.
	var restoredReplicas, restoredReadyReplicas *int32
	if ok {
		restoredReplicas = restored.Status.Replicas
		restoredReadyReplicas = restored.Status.ReadyReplicas
	}
	clusterv1.Convert_int32_To_Pointer_int32(src.Status.Replicas, ok, restoredReplicas, &dst.Status.Replicas)
	clusterv1.Convert_int32_To_Pointer_int32(src.Status.ReadyReplicas, ok, restoredReadyReplicas, &dst.Status.ReadyReplicas)

	// Recover hub-only fields preserved via the data annotation.
	if ok {
		dst.Spec.MachineNamingStrategy = restored.Spec.MachineNamingStrategy
		// The bootstrap provider's v1alpha3 spec has no imageFactory, so the embedded block
		// only survives a round trip through the stash.
		dst.Spec.ControlPlaneConfig.ControlPlaneConfig.ImageFactory = restored.Spec.ControlPlaneConfig.ControlPlaneConfig.ImageFactory
		// Nor has it restrictJoin.
		dst.Spec.ControlPlaneConfig.ControlPlaneConfig.RestrictJoin = restored.Spec.ControlPlaneConfig.ControlPlaneConfig.RestrictJoin
		dst.Spec.MachineTemplate.ObjectMeta = restored.Spec.MachineTemplate.ObjectMeta
		dst.Spec.MachineTemplate.Spec.ReadinessGates = restored.Spec.MachineTemplate.Spec.ReadinessGates
		dst.Spec.MachineTemplate.Spec.Deletion = restored.Spec.MachineTemplate.Spec.Deletion
		dst.Spec.MachineTemplate.Spec.Taints = restored.Spec.MachineTemplate.Spec.Taints
		dst.Spec.Remediation = restored.Spec.Remediation
		dst.Status.AvailableReplicas = restored.Status.AvailableReplicas
		dst.Status.UpToDateReplicas = restored.Status.UpToDateReplicas
		dst.Status.LastRemediation = restored.Status.LastRemediation
		dst.Status.BootstrappedMachine = restored.Status.BootstrappedMachine
		// v1alpha3 reports one version only, the oldest; the breakdown by version lives in the hub.
		dst.Status.Versions = restored.Status.Versions
	}

	return nil
}

// ConvertFrom converts from the Hub version (v1beta2) to this version (v1alpha3).
func (dst *TalosControlPlane) ConvertFrom(srcRaw conversion.Hub) error {
	src := srcRaw.(*cpv1beta2.TalosControlPlane)
	if err := Convert_v1beta2_TalosControlPlane_To_v1alpha3_TalosControlPlane(src, dst, nil); err != nil {
		return err
	}

	if src.Spec.MachineTemplate.Spec.InfrastructureRef.IsDefined() {
		infraRef, err := convertToObjectReference(&src.Spec.MachineTemplate.Spec.InfrastructureRef, src.Namespace)
		if err != nil {
			return err
		}
		dst.Spec.InfrastructureTemplate = *infraRef
	}

	// Preserve Hub data on down-conversion.
	return utilconversion.MarshalData(src, dst)
}

func (src *TalosControlPlaneList) ConvertTo(dstRaw conversion.Hub) error {
	dst := dstRaw.(*cpv1beta2.TalosControlPlaneList)
	return Convert_v1alpha3_TalosControlPlaneList_To_v1beta2_TalosControlPlaneList(src, dst, nil)
}

func (dst *TalosControlPlaneList) ConvertFrom(srcRaw conversion.Hub) error {
	src := srcRaw.(*cpv1beta2.TalosControlPlaneList)
	return Convert_v1beta2_TalosControlPlaneList_To_v1alpha3_TalosControlPlaneList(src, dst, nil)
}

// Convert_v1alpha3_TalosConfigSpec_To_v1beta1_TalosConfigSpec converts the bootstrap provider's
// embedded machine configuration spec from its v1alpha3 shape to its v1beta1 shape.
//
// This provider's own v1alpha3 API embeds the bootstrap provider's v1alpha3 spec, and the hub
// embeds the v1beta1 one, as this provider's v1beta1 does. The two shapes carry
// identical fields — v1beta1 adds only documentation and a generateType enum marker — but they are
// distinct named types in distinct packages, so conversion-gen cannot infer the mapping and asks
// for it to be spelled out here.
func Convert_v1alpha3_TalosConfigSpec_To_v1beta1_TalosConfigSpec(in *cabptv1alpha3.TalosConfigSpec, out *cabptv1beta1.TalosConfigSpec, _ apimachineryconversion.Scope) error {
	out.TalosVersion = in.TalosVersion
	out.GenerateType = in.GenerateType
	out.Data = in.Data
	out.StrategicPatches = in.StrategicPatches
	out.Hostname.Source = cabptv1beta1.HostnameSource(in.Hostname.Source)

	out.ConfigPatches = nil
	if in.ConfigPatches != nil {
		out.ConfigPatches = make([]cabptv1beta1.ConfigPatches, len(in.ConfigPatches))
		for i := range in.ConfigPatches {
			out.ConfigPatches[i] = cabptv1beta1.ConfigPatches{
				Op:    in.ConfigPatches[i].Op,
				Path:  in.ConfigPatches[i].Path,
				Value: in.ConfigPatches[i].Value,
			}
		}
	}

	return nil
}

// Convert_v1beta1_TalosConfigSpec_To_v1alpha3_TalosConfigSpec is the inverse. It is lossy in two
// fields: v1beta1 imageFactory (the Talos Image Factory schematic) and restrictJoin have no
// v1alpha3 counterpart and are dropped here; TalosControlPlane.ConvertTo restores them from the
// conversion-data annotation.
func Convert_v1beta1_TalosConfigSpec_To_v1alpha3_TalosConfigSpec(in *cabptv1beta1.TalosConfigSpec, out *cabptv1alpha3.TalosConfigSpec, _ apimachineryconversion.Scope) error {
	out.TalosVersion = in.TalosVersion
	out.GenerateType = in.GenerateType
	out.Data = in.Data
	out.StrategicPatches = in.StrategicPatches
	out.Hostname.Source = cabptv1alpha3.HostnameSource(in.Hostname.Source)

	out.ConfigPatches = nil
	if in.ConfigPatches != nil {
		out.ConfigPatches = make([]cabptv1alpha3.ConfigPatches, len(in.ConfigPatches))
		for i := range in.ConfigPatches {
			out.ConfigPatches[i] = cabptv1alpha3.ConfigPatches{
				Op:    in.ConfigPatches[i].Op,
				Path:  in.ConfigPatches[i].Path,
				Value: in.ConfigPatches[i].Value,
			}
		}
	}

	return nil
}

// Convert_v1alpha3_TalosControlPlaneSpec_To_v1beta2_TalosControlPlaneSpec wraps the autogenerated
// converter. The InfrastructureTemplate ↔ MachineTemplate.Spec.InfrastructureRef remap is handled
// in ConvertTo because it requires access to the cluster-wide apiVersion getter.
func Convert_v1alpha3_TalosControlPlaneSpec_To_v1beta2_TalosControlPlaneSpec(in *TalosControlPlaneSpec, out *cpv1beta2.TalosControlPlaneSpec, s apimachineryconversion.Scope) error {
	return autoConvert_v1alpha3_TalosControlPlaneSpec_To_v1beta2_TalosControlPlaneSpec(in, out, s)
}

// Convert_v1beta2_TalosControlPlaneSpec_To_v1alpha3_TalosControlPlaneSpec wraps the autogenerated
// converter. MachineTemplate / MachineNamingStrategy / Remediation hub data is restored via the
// round-trip annotation in ConvertFrom.
func Convert_v1beta2_TalosControlPlaneSpec_To_v1alpha3_TalosControlPlaneSpec(in *cpv1beta2.TalosControlPlaneSpec, out *TalosControlPlaneSpec, s apimachineryconversion.Scope) error {
	return autoConvert_v1beta2_TalosControlPlaneSpec_To_v1alpha3_TalosControlPlaneSpec(in, out, s)
}

func Convert_v1alpha3_TalosControlPlaneStatus_To_v1beta2_TalosControlPlaneStatus(in *TalosControlPlaneStatus, out *cpv1beta2.TalosControlPlaneStatus, s apimachineryconversion.Scope) error {
	if err := autoConvert_v1alpha3_TalosControlPlaneStatus_To_v1beta2_TalosControlPlaneStatus(in, out, s); err != nil {
		return err
	}

	// Reset conditions from autogenerated conversions
	// NOTE: v1beta1 contract conditions should not automatically be converted into v1beta2 contract conditions.
	out.Conditions = nil

	// Retrieve new conditions (v1beta2) from the v1beta2 field.
	if in.V1Beta2 != nil {
		out.Conditions = in.V1Beta2.Conditions
	}

	// Move initialization to ControlPlaneInitialized; ConvertTo refines the bool intent against
	// the restored hub data.
	if in.Initialized {
		out.Initialization.ControlPlaneInitialized = new(true)
	}

	return nil
}

func Convert_v1beta2_TalosControlPlaneStatus_To_v1alpha3_TalosControlPlaneStatus(in *cpv1beta2.TalosControlPlaneStatus, out *TalosControlPlaneStatus, s apimachineryconversion.Scope) error {
	if err := autoConvert_v1beta2_TalosControlPlaneStatus_To_v1alpha3_TalosControlPlaneStatus(in, out, s); err != nil {
		return err
	}

	// The generated conversion derives the old-shape conditions from the v1beta2 ones; the other
	// legacy fields are derived from the v1beta2 status below.
	out.Ready = ptr.Deref(in.ReadyReplicas, 0) > 0
	out.UnavailableReplicas = ptr.Deref(in.Replicas, 0) - ptr.Deref(in.ReadyReplicas, 0)
	out.FailureReason = nil
	out.FailureMessage = nil

	// Initialized always derives from Initialization.ControlPlaneInitialized; this keeps the
	// legacy v1alpha3 surface consistent with the v1beta2 source of truth even when the
	// v1beta1 deprecated holder is absent (e.g. fresh hub objects that never round-tripped).
	out.Initialized = ptr.Deref(in.Initialization.ControlPlaneInitialized, false)

	// Move new conditions (v1beta2) to the v1beta2 field.
	if in.Conditions == nil {
		return nil
	}
	out.V1Beta2 = &TalosControlPlaneV1Beta2Status{}
	out.V1Beta2.Conditions = in.Conditions

	return nil
}

// Implement local conversion func because conversion-gen is not aware of conversion func in other
// packages (see https://github.com/kubernetes/code-generator/issues/94).

func Convert_v1alpha3_Condition_To_v1_Condition(in *Condition, out *metav1.Condition, _ apimachineryconversion.Scope) error {
	*out = metav1.Condition{
		Type:               string(in.Type),
		Status:             metav1.ConditionStatus(in.Status),
		LastTransitionTime: in.LastTransitionTime,
		Reason:             in.Reason,
		Message:            in.Message,
	}

	return nil
}

// Convert_v1_Condition_To_v1alpha3_Condition derives an old-shape condition; severity has no
// v1beta2 equivalent and stays empty.
func Convert_v1_Condition_To_v1alpha3_Condition(in *metav1.Condition, out *Condition, _ apimachineryconversion.Scope) error {
	*out = Condition{
		Type:               ConditionType(in.Type),
		Status:             corev1.ConditionStatus(in.Status),
		LastTransitionTime: in.LastTransitionTime,
		Reason:             in.Reason,
		Message:            in.Message,
	}

	return nil
}

func Convert_v1_ObjectReference_To_v1beta2_ContractVersionedObjectReference(_ *corev1.ObjectReference, _ *clusterv1.ContractVersionedObjectReference, _ apimachineryconversion.Scope) error {
	// Implemented in ConvertTo where the apiVersionGetter is available.
	return nil
}

func Convert_v1beta2_ContractVersionedObjectReference_To_v1_ObjectReference(_ *clusterv1.ContractVersionedObjectReference, _ *corev1.ObjectReference, _ apimachineryconversion.Scope) error {
	// Implemented in ConvertFrom where the apiVersionGetter is available.
	return nil
}

func convertToContractVersionedObjectReference(ref *corev1.ObjectReference) (*clusterv1.ContractVersionedObjectReference, error) {
	var apiGroup string
	if ref.APIVersion != "" {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil {
			return nil, fmt.Errorf("failed to convert object: failed to parse apiVersion: %v", err)
		}
		apiGroup = gv.Group
	}
	return &clusterv1.ContractVersionedObjectReference{
		APIGroup: apiGroup,
		Kind:     ref.Kind,
		Name:     ref.Name,
	}, nil
}

func convertToObjectReference(ref *clusterv1.ContractVersionedObjectReference, namespace string) (*corev1.ObjectReference, error) {
	apiVersion, err := apiVersionGetter(schema.GroupKind{
		Group: ref.APIGroup,
		Kind:  ref.Kind,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to convert object: %v", err)
	}
	return &corev1.ObjectReference{
		APIVersion: apiVersion,
		Kind:       ref.Kind,
		Namespace:  namespace,
		Name:       ref.Name,
	}, nil
}

// Convert_v1alpha3_ControlPlaneConfig_To_v1beta2_ControlPlaneConfig drops `init`, which the hub
// no longer has; the provider has bootstrapped through the Cluster API Bootstrap call since v0.4.0.
func Convert_v1alpha3_ControlPlaneConfig_To_v1beta2_ControlPlaneConfig(in *ControlPlaneConfig, out *cpv1beta2.ControlPlaneConfig, s apimachineryconversion.Scope) error {
	return Convert_v1alpha3_TalosConfigSpec_To_v1beta1_TalosConfigSpec(&in.ControlPlaneConfig, &out.ControlPlaneConfig, s)
}
