// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta1

import (
	apimachineryconversion "k8s.io/apimachinery/pkg/conversion"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	"sigs.k8s.io/controller-runtime/pkg/conversion"

	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	cabptv1beta2 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	controlplanev1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// This version and the hub, v1beta2, both implement the Cluster API v1beta2 contract. v1beta1 keeps
// the fields it was released with, plus the taints of the machine template (see below), and the
// hub differs from it in the status alone: it has status.versions, and its replicas and
// readyReplicas tell a count of zero from a count that was never reported. Those three are what
// the conversion-data annotation carries through a reader that writes the object back as v1beta1,
// and all that it carries. A field that is added to the hub alone needs a place there too, in
// ConvertFrom and in ConvertTo; the round-trip test in this package fails until it gets one.
//
// Keep the spec out of that annotation. A field of the spec that someone may set and take away
// again by server-side apply belongs in both versions, as spec.machineTemplate.spec.taints is: the
// API server takes a field away by converting the object to every version a field manager has
// written through and back, and on that way back ConvertTo would restore the field from the
// annotation of the object as it was before. The taints of a Cluster with a managed topology came
// back that way while they lived in the hub alone. Cluster API added the taints to its own
// v1beta1 types for the same reason.
//
// The machine configuration is the bootstrap provider's TalosConfigSpec, and each version here
// embeds the one of the bootstrap provider's version of the same name. Those two have the same
// fields, so the rule above holds for them as well; TestEmbeddedMachineConfigHasTheSameFields
// fails when a newer bootstrap provider breaks that.

// ConvertTo converts this TalosControlPlane to the Hub version (v1beta2).
func (src *TalosControlPlane) ConvertTo(dstRaw conversion.Hub) error {
	dst := dstRaw.(*controlplanev1beta2.TalosControlPlane)
	if err := Convert_v1beta1_TalosControlPlane_To_v1beta2_TalosControlPlane(src, dst, nil); err != nil {
		return err
	}

	restored := &controlplanev1beta2.TalosControlPlane{}

	ok, err := utilconversion.UnmarshalData(src, restored)
	if err != nil {
		return err
	}

	// v1beta1 cannot tell a count of zero from a count that was never reported, so zero stays zero
	// only when the hub said so.
	var restoredReplicas, restoredReadyReplicas *int32
	if ok {
		restoredReplicas = restored.Status.Replicas
		restoredReadyReplicas = restored.Status.ReadyReplicas
	}

	clusterv1.Convert_int32_To_Pointer_int32(src.Status.Replicas, ok, restoredReplicas, &dst.Status.Replicas)
	clusterv1.Convert_int32_To_Pointer_int32(src.Status.ReadyReplicas, ok, restoredReadyReplicas, &dst.Status.ReadyReplicas)

	if ok {
		// v1beta1 reports one version only, the oldest; the breakdown by version lives in the hub.
		dst.Status.Versions = restored.Status.Versions
	}

	return nil
}

// ConvertFrom converts from the Hub version (v1beta2) to this version.
func (dst *TalosControlPlane) ConvertFrom(srcRaw conversion.Hub) error {
	src := srcRaw.(*controlplanev1beta2.TalosControlPlane)
	if err := Convert_v1beta2_TalosControlPlane_To_v1beta1_TalosControlPlane(src, dst, nil); err != nil {
		return err
	}

	// Every reader of v1beta1 gets the annotation, so only what ConvertTo restores goes into it.
	return utilconversion.MarshalData(&controlplanev1beta2.TalosControlPlane{
		Status: controlplanev1beta2.TalosControlPlaneStatus{
			Replicas:      src.Status.Replicas,
			ReadyReplicas: src.Status.ReadyReplicas,
			Versions:      src.Status.Versions,
		},
	}, dst)
}

// ConvertTo converts this TalosControlPlaneList to the Hub version (v1beta2).
func (src *TalosControlPlaneList) ConvertTo(dstRaw conversion.Hub) error {
	return Convert_v1beta1_TalosControlPlaneList_To_v1beta2_TalosControlPlaneList(src, dstRaw.(*controlplanev1beta2.TalosControlPlaneList), nil)
}

// ConvertFrom converts from the Hub version (v1beta2) to this version.
func (dst *TalosControlPlaneList) ConvertFrom(srcRaw conversion.Hub) error {
	return Convert_v1beta2_TalosControlPlaneList_To_v1beta1_TalosControlPlaneList(srcRaw.(*controlplanev1beta2.TalosControlPlaneList), dst, nil)
}

// ConvertTo converts this TalosControlPlaneTemplate to the Hub version (v1beta2).
func (src *TalosControlPlaneTemplate) ConvertTo(dstRaw conversion.Hub) error {
	return Convert_v1beta1_TalosControlPlaneTemplate_To_v1beta2_TalosControlPlaneTemplate(src, dstRaw.(*controlplanev1beta2.TalosControlPlaneTemplate), nil)
}

// ConvertFrom converts from the Hub version (v1beta2) to this version.
func (dst *TalosControlPlaneTemplate) ConvertFrom(srcRaw conversion.Hub) error {
	return Convert_v1beta2_TalosControlPlaneTemplate_To_v1beta1_TalosControlPlaneTemplate(srcRaw.(*controlplanev1beta2.TalosControlPlaneTemplate), dst, nil)
}

// ConvertTo converts this TalosControlPlaneTemplateList to the Hub version (v1beta2).
func (src *TalosControlPlaneTemplateList) ConvertTo(dstRaw conversion.Hub) error {
	return Convert_v1beta1_TalosControlPlaneTemplateList_To_v1beta2_TalosControlPlaneTemplateList(src, dstRaw.(*controlplanev1beta2.TalosControlPlaneTemplateList), nil)
}

// ConvertFrom converts from the Hub version (v1beta2) to this version.
func (dst *TalosControlPlaneTemplateList) ConvertFrom(srcRaw conversion.Hub) error {
	return Convert_v1beta2_TalosControlPlaneTemplateList_To_v1beta1_TalosControlPlaneTemplateList(srcRaw.(*controlplanev1beta2.TalosControlPlaneTemplateList), dst, nil)
}

// Convert_v1beta2_TalosControlPlaneStatus_To_v1beta1_TalosControlPlaneStatus wraps the generated
// conversion: status.versions has no place in v1beta1, and TalosControlPlane.ConvertTo restores it
// from the conversion-data annotation.
func Convert_v1beta2_TalosControlPlaneStatus_To_v1beta1_TalosControlPlaneStatus(in *controlplanev1beta2.TalosControlPlaneStatus, out *TalosControlPlaneStatus, s apimachineryconversion.Scope) error {
	return autoConvert_v1beta2_TalosControlPlaneStatus_To_v1beta1_TalosControlPlaneStatus(in, out, s)
}

// Implement local conversion func because conversion-gen is not aware of conversion func in other
// packages (see https://github.com/kubernetes/code-generator/issues/94).

// Convert_v1beta1_TalosConfigSpec_To_v1beta2_TalosConfigSpec converts the embedded machine
// configuration the way the bootstrap provider converts its own TalosConfig.
func Convert_v1beta1_TalosConfigSpec_To_v1beta2_TalosConfigSpec(in *cabptv1beta1.TalosConfigSpec, out *cabptv1beta2.TalosConfigSpec, s apimachineryconversion.Scope) error {
	return cabptv1beta1.Convert_v1beta1_TalosConfigSpec_To_v1beta2_TalosConfigSpec(in, out, s)
}

// Convert_v1beta2_TalosConfigSpec_To_v1beta1_TalosConfigSpec is the inverse.
func Convert_v1beta2_TalosConfigSpec_To_v1beta1_TalosConfigSpec(in *cabptv1beta2.TalosConfigSpec, out *cabptv1beta1.TalosConfigSpec, s apimachineryconversion.Scope) error {
	return cabptv1beta1.Convert_v1beta2_TalosConfigSpec_To_v1beta1_TalosConfigSpec(in, out, s)
}
