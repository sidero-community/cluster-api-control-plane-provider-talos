// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta1

import (
	apimachineryconversion "k8s.io/apimachinery/pkg/conversion"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	"sigs.k8s.io/controller-runtime/pkg/conversion"

	controlplanev1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// This version and the hub, v1beta2, both implement the Cluster API v1beta2 contract. v1beta1 keeps
// the fields it was released with, and the hub differs from it in the status alone: it has
// status.versions, and its replicas and readyReplicas tell a count of zero from a count that was
// never reported. Those three are what the conversion-data annotation carries through a reader
// that writes the object back as v1beta1, and all that it carries. A field that is added to the
// hub alone needs a place there too, in ConvertFrom and in ConvertTo; the round-trip test in this
// package fails until it gets one.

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
		// v1beta1 has no taints in its machine template.
		dst.Spec.MachineTemplate.Spec.Taints = restored.Spec.MachineTemplate.Spec.Taints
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
	stash := &controlplanev1beta2.TalosControlPlane{
		Status: controlplanev1beta2.TalosControlPlaneStatus{
			Replicas:      src.Status.Replicas,
			ReadyReplicas: src.Status.ReadyReplicas,
			Versions:      src.Status.Versions,
		},
	}
	stash.Spec.MachineTemplate.Spec.Taints = src.Spec.MachineTemplate.Spec.Taints

	return utilconversion.MarshalData(stash, dst)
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
	dst := dstRaw.(*controlplanev1beta2.TalosControlPlaneTemplate)
	if err := Convert_v1beta1_TalosControlPlaneTemplate_To_v1beta2_TalosControlPlaneTemplate(src, dst, nil); err != nil {
		return err
	}

	restored := &controlplanev1beta2.TalosControlPlaneTemplate{}

	ok, err := utilconversion.UnmarshalData(src, restored)
	if err != nil {
		return err
	}

	if ok {
		// v1beta1 has no taints in its machine template.
		dst.Spec.Template.Spec.MachineTemplate.Spec.Taints = restored.Spec.Template.Spec.MachineTemplate.Spec.Taints
	}

	return nil
}

// ConvertFrom converts from the Hub version (v1beta2) to this version.
func (dst *TalosControlPlaneTemplate) ConvertFrom(srcRaw conversion.Hub) error {
	src := srcRaw.(*controlplanev1beta2.TalosControlPlaneTemplate)
	if err := Convert_v1beta2_TalosControlPlaneTemplate_To_v1beta1_TalosControlPlaneTemplate(src, dst, nil); err != nil {
		return err
	}

	// Taints are all a template holds that v1beta1 has no place for; a template without them
	// reads the same in both versions and gets no annotation.
	taints := src.Spec.Template.Spec.MachineTemplate.Spec.Taints
	if len(taints) == 0 {
		return nil
	}

	stash := &controlplanev1beta2.TalosControlPlaneTemplate{}
	stash.Spec.Template.Spec.MachineTemplate.Spec.Taints = taints

	return utilconversion.MarshalData(stash, dst)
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

// Convert_v1beta2_TalosControlPlaneMachineTemplateSpec_To_v1beta1_TalosControlPlaneMachineTemplateSpec wraps the
// generated conversion: taints have no place in v1beta1, and TalosControlPlane.ConvertTo restores
// them from the conversion-data annotation.
func Convert_v1beta2_TalosControlPlaneMachineTemplateSpec_To_v1beta1_TalosControlPlaneMachineTemplateSpec(in *controlplanev1beta2.TalosControlPlaneMachineTemplateSpec, out *TalosControlPlaneMachineTemplateSpec, s apimachineryconversion.Scope) error {
	return autoConvert_v1beta2_TalosControlPlaneMachineTemplateSpec_To_v1beta1_TalosControlPlaneMachineTemplateSpec(in, out, s)
}

// Convert_v1beta2_TalosControlPlaneTemplateMachineTemplateSpec_To_v1beta1_TalosControlPlaneTemplateMachineTemplateSpec
// wraps the generated conversion: taints have no place in v1beta1, and
// TalosControlPlaneTemplate.ConvertTo restores them from the conversion-data annotation.
func Convert_v1beta2_TalosControlPlaneTemplateMachineTemplateSpec_To_v1beta1_TalosControlPlaneTemplateMachineTemplateSpec(in *controlplanev1beta2.TalosControlPlaneTemplateMachineTemplateSpec, out *TalosControlPlaneTemplateMachineTemplateSpec, s apimachineryconversion.Scope) error {
	return autoConvert_v1beta2_TalosControlPlaneTemplateMachineTemplateSpec_To_v1beta1_TalosControlPlaneTemplateMachineTemplateSpec(in, out, s)
}
