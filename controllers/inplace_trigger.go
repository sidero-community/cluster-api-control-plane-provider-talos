// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/runtimesdk/hooks"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/internal/ssa"
)

// triggerInPlaceUpdate commits a Machine to being updated in place.
//
// The ordering matters and mirrors the KubeadmControlPlane implementation:
//
//  1. Stamp UpdateInProgressAnnotation on the Machine. From this point Cluster API is
//     committed to the in-place path; there is no falling back to a rolling replacement,
//     which is why every subsequent failure has to surface rather than be swallowed.
//     From Cluster API v1.15 the annotation's value says whether the update takes the
//     Machine away for a while (affectsAvailability), which is what the extension answered.
//  2. Write the desired InfraMachine and TalosConfig, each carrying the same annotation.
//     The core Machine controller waits for it on all three objects before it will call the
//     UpdateMachine hook.
//  3. Mark the UpdateMachine hook pending, which releases the Machine controller to start.
//  4. Wait until the client's cache has caught up with that write, so that no later reconcile
//     sees the Machine as it was between the first and the last write (waitForTriggerInCache).
//
// The annotations are removed by the core Machine controller once the update completes.
func (r *TalosControlPlaneReconciler) triggerInPlaceUpdate(ctx context.Context, plan *inPlacePlan, affectsAvailability bool) error {
	log := r.Log.WithValues("machine", klog.KObj(plan.machine))

	if _, ok := plan.machine.Annotations[clusterv1.UpdateInProgressAnnotation]; !ok {
		orig := plan.machine.DeepCopy()

		if plan.machine.Annotations == nil {
			plan.machine.Annotations = map[string]string{}
		}

		data, err := json.Marshal(clusterv1.UpdateInProgressAnnotationData{AffectsAvailability: ptr.To(affectsAvailability)})
		if err != nil {
			return fmt.Errorf("failed to mark machine %s for in-place update: %w", klog.KObj(plan.machine), err)
		}

		plan.machine.Annotations[clusterv1.UpdateInProgressAnnotation] = string(data)

		// Deliberately a merge patch rather than server-side apply: the core Machine
		// controller removes this annotation when the update finishes, and an apply would
		// keep putting it back.
		if err := r.Client.Patch(ctx, plan.machine, client.MergeFrom(orig)); err != nil {
			return fmt.Errorf("failed to mark machine %s for in-place update: %w", klog.KObj(plan.machine), err)
		}
	}

	// The InfraMachine is written first because it is the call most likely to fail.
	if plan.rebuildsInfraMachine() {
		if err := r.writeRebuiltInfraMachine(ctx, plan); err != nil {
			return err
		}
	} else if plan.desiredInfraMachine != nil {
		desired := plan.desiredInfraMachine.DeepCopy()
		// Server-side apply is declarative and must not carry a resourceVersion; these
		// desired objects are copies of live ones, so it has to be cleared or the apply
		// conflicts with the annotation patch written above.
		desired.SetResourceVersion("")
		desired.SetManagedFields(nil)
		desired.SetLabels(nil)
		desired.SetAnnotations(map[string]string{
			clusterv1.TemplateClonedFromNameAnnotation:      plan.desiredInfraMachine.GetAnnotations()[clusterv1.TemplateClonedFromNameAnnotation],
			clusterv1.TemplateClonedFromGroupKindAnnotation: plan.desiredInfraMachine.GetAnnotations()[clusterv1.TemplateClonedFromGroupKindAnnotation],
			clusterv1.UpdateInProgressAnnotation:            "",
		})

		if err := ssa.Patch(ctx, r.Client, desired); err != nil {
			return fmt.Errorf("failed to write desired InfraMachine for %s: %w", klog.KObj(plan.machine), err)
		}
	}

	if plan.desiredTalosConfig != nil {
		if err := writeDesiredTalosConfig(ctx, r.Client, plan.currentTalosConfig, plan.desiredTalosConfig); err != nil {
			return fmt.Errorf("failed to write desired TalosConfig for %s: %w", klog.KObj(plan.machine), err)
		}
	}

	if plan.desiredMachine != nil {
		if err := applyDesiredMachine(ctx, r.Client, plan.desiredMachine); err != nil {
			return fmt.Errorf("failed to write desired Machine for %s: %w", klog.KObj(plan.machine), err)
		}
	}

	if err := hooks.MarkAsPending(ctx, r.Client, plan.machine, true, runtimehooksv1.UpdateMachine); err != nil {
		return fmt.Errorf("failed to start in-place update for %s: %w", klog.KObj(plan.machine), err)
	}

	log.Info("triggered in-place update")

	r.waitForTriggerInCache(ctx, plan.machine)

	return nil
}

// triggerCacheWait is how long the trigger of an in-place update waits for the client's cache to
// show its last write, and triggerCachePoll how often it looks.
const (
	triggerCacheWait = 5 * time.Second
	triggerCachePoll = 50 * time.Millisecond
)

// waitForTriggerInCache waits until the client's cache has caught up with the last write of a
// trigger, the pending UpdateMachine hook, as KubeadmControlPlane waits for its cache after it
// triggers an update. machine is the object that write was made with: it carries the
// resourceVersion the write left.
//
// A Machine that carries the mark of an update and no pending hook is a trigger that stopped half
// way, and is triggered again (machinesToCompleteTrigger). A cache that lags behind shows every
// triggered Machine like that for a moment, between the first write of the trigger and the last.
// A reconcile that saw it would trigger the update a second time, and when Cluster API had
// finished the update meanwhile, that would start it over: the node would be restarted again.
//
// The cache has caught up once it shows the version of the last write or a later one. What the
// Machine looks like is no measure of it: without the mark it is a Machine whose update Cluster
// API has finished already, and just as well one the cache has not seen the first write of. The
// cache delivers what happened to an object in order, so past that version it never shows the
// moments before it again.
//
// It gives up after triggerCacheWait and says so; the trigger itself is done either way.
func (r *TalosControlPlaneReconciler) waitForTriggerInCache(ctx context.Context, machine *clusterv1.Machine) {
	key := client.ObjectKeyFromObject(machine)
	written := machine.ResourceVersion

	err := wait.PollUntilContextTimeout(ctx, triggerCachePoll, triggerCacheWait, true, func(ctx context.Context) (bool, error) {
		cached := &clusterv1.Machine{}
		if err := r.Get(ctx, key, cached); err != nil {
			// A Machine that is gone is not triggered again either. Anything else may pass.
			return apierrors.IsNotFound(err), nil
		}

		if cmp, err := resourceversion.CompareResourceVersion(cached.ResourceVersion, written); err == nil {
			return cmp >= 0, nil
		}

		// Versions that cannot be compared leave what the Machine shows, the last write itself.
		return hooks.IsPending(runtimehooksv1.UpdateMachine, cached), nil
	})
	if err != nil {
		r.Log.Info("the cache does not show the triggered in-place update yet", "machine", klog.KObj(machine), "error", err.Error())
	}
}

// writeRebuiltInfraMachine writes an InfraMachine rebuilt from a rotated infrastructure
// template (rebuildInfraMachine), together with UpdateInProgressAnnotation.
//
// A merge patch from the current object, not server-side apply. Rebuilding drops the fields
// the superseded template set, and an apply removes a field only when the applier is its sole
// owner. These InfraMachines were created with a plain create, so the pre-apply manager still
// co-owns the template fields, and machines adopted by hand belong to whatever created them. The
// patch writes null for each dropped field whoever owns it. The provider's own fields are in
// the desired object unchanged, so the patch leaves them alone.
func (r *TalosControlPlaneReconciler) writeRebuiltInfraMachine(ctx context.Context, plan *inPlacePlan) error {
	desired := plan.desiredInfraMachine.DeepCopy()

	annotations := desired.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}

	annotations[clusterv1.UpdateInProgressAnnotation] = ""
	desired.SetAnnotations(annotations)

	if err := r.Client.Patch(ctx, desired, client.MergeFrom(plan.currentInfraMachine)); err != nil {
		return fmt.Errorf("failed to write rebuilt InfraMachine for %s: %w", klog.KObj(plan.machine), err)
	}

	return nil
}

// writeDesiredTalosConfig writes the spec an in-place update asks for to the TalosConfig of the
// Machine, together with UpdateInProgressAnnotation. current is the TalosConfig as it is, desired
// the same object with the new spec.
//
// A merge patch from the current object, not server-side apply, for the reason the rebuilt
// InfraMachine is written with one (writeRebuiltInfraMachine). The TalosConfig was made with a
// plain create, so the fields of its spec belong to the manager that created it, and an apply
// takes a field away only when the applier is its only owner. A patch, a schematic or anything
// else that was dropped from the controlPlaneConfig would stay on the TalosConfig: the Machine
// would never match the TalosControlPlane again, and would be offered for an update for ever.
// The patch writes null for what was dropped, whoever owns it. Nobody else writes this spec; the
// bootstrap provider reports in the status.
func writeDesiredTalosConfig(ctx context.Context, c client.Client, current, desired *cabptv1.TalosConfig) error {
	desired = desired.DeepCopy()

	if desired.Annotations == nil {
		desired.Annotations = map[string]string{}
	}

	// CABPT's validating webhook admits a spec change only when this annotation is present, and
	// regenerates the bootstrap data secret because of it.
	desired.Annotations[clusterv1.UpdateInProgressAnnotation] = ""

	return c.Patch(ctx, desired, client.MergeFrom(current))
}

// applyDesiredMachine server-side applies the Machine an in-place update asks for, and copies the
// server's result back into desired.
//
// The taints stay out of it. They are entries with owners of their own (see taintsFieldManager),
// and a manager that applied them with the rest of the Machine would own every one of them.
func applyDesiredMachine(ctx context.Context, c client.Client, desired *clusterv1.Machine) error {
	desired.TypeMeta = metav1.TypeMeta{
		APIVersion: clusterv1.GroupVersion.String(),
		Kind:       "Machine",
	}
	desired.ResourceVersion = ""
	desired.ManagedFields = nil
	desired.Spec.Taints = nil

	// Nor do the mark of an update in progress and the pending hooks belong to what a Machine
	// should be. They are written by patches (triggerInPlaceUpdate, hooks.MarkAsPending) and taken
	// away by Cluster API. The desired Machine is a copy of the Machine as it was read, and when a
	// trigger is completed that Machine carries the mark already: applied, the mark would become
	// this field manager's, to be put back by its next apply.
	delete(desired.Annotations, clusterv1.UpdateInProgressAnnotation)
	delete(desired.Annotations, runtimev1.PendingHooksAnnotation)

	return ssa.Patch(ctx, c, desired)
}
