// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/features"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// Triggering an in-place update writes the desired spec to the Machine, its TalosConfig and its
// InfraMachine. From then on the Machine is not outdated any more, and it is still updating: its
// node may be about to reboot. The next outdated Machine has to wait for it all the same, or two
// control plane nodes are taken down together.
func TestReconcileInPlaceUpdates_HoldsOthersWhileAMachineThatHasTheNewSpecIsStillUpdating(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, nil)
	second, _ := f.healthyControlPlane()

	// machine-2 was triggered: it has the desired spec and is marked as updating.
	second.Spec.Version = f.tcp.Spec.Version
	second.Annotations = triggered()

	decision, err := f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.Zero(t, f.caller.calls, "no second machine is offered while one is updating")
	assert.ElementsMatch(t, []string{"machine-2"}, decision.claimed.Names())
	assert.Empty(t, decision.rollout, "and none is replaced")
}

// triggered is what a Machine carries from the moment its in-place update was triggered until
// Cluster API completes it: the mark that the update is under way, and the pending hook that
// lets Cluster API call the extension.
func triggered() map[string]string {
	return map[string]string{
		clusterv1.UpdateInProgressAnnotation: "",
		runtimev1.PendingHooksAnnotation:     "UpdateMachine",
	}
}

// No in-place update is started while a control plane Machine is on its way out. Its etcd member
// is still a member, and may be the one that is down: the member of a Machine that is remediated
// in the middle of its own update. Taking the node of another Machine down then leaves one of
// three members up. The wait ends when the Machine is gone.
//
// The deletion of a Machine used to hold nobody: one that was being updated was left out of the
// wait for updates in flight, and nothing else looked at deletions before an update was started.
func TestReconcileInPlaceUpdates_StartsNoUpdateWhileAMachineIsBeingDeleted(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	for name, leaving := range map[string]map[string]string{
		"that was being updated itself": triggered(),
		"that was not":                  nil,
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, nil)
			second, _ := f.healthyControlPlane()

			second.Spec.Version = f.tcp.Spec.Version
			second.Annotations = leaving
			second.DeletionTimestamp = ptr.To(metav1.Now())

			decision, err := f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)
			assert.Zero(t, f.caller.calls, "the extension is not asked about machine-1")
			assert.Empty(t, decision.claimed)
			assert.Empty(t, decision.rollout, "and machine-1 is not replaced instead")
			assertNotTriggered(t, f.storedMachine(t))

			// It is the deletion that held the update back: without it, the same control plane
			// gives machine-1 its turn.
			second.DeletionTimestamp = nil
			second.Annotations = nil

			decision, err = f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)
			assert.Equal(t, 1, f.caller.calls)
			assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
		})
	}
}

// Triggering an in-place update is several writes: the mark on the Machine, the desired
// InfraMachine, TalosConfig and Machine, and last the pending hook that lets Cluster API begin.
// When the controller stops in between, the Machine is marked and Cluster API waits for a hook
// that nobody is going to mark pending. The trigger is completed, or the control plane would wait
// for that Machine for good.
func TestReconcileInPlaceUpdates_CompletesATriggerThatStoppedHalfWay(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	for name, written := range map[string]bool{
		"after the mark, before the desired spec was written": false,
		"after the desired spec, before the hook was pending": true,
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, map[string]string{clusterv1.UpdateInProgressAnnotation: `{"affectsAvailability":false}`})
			second := f.addMachine("machine-2", nil)

			if written {
				f.machine.Spec.Version = f.tcp.Spec.Version
				require.NoError(t, f.reconciler.Update(context.Background(), f.machine))
			}

			outdated := f.controlPlane.MachinesNeedingRollout()
			require.True(t, outdated.Has(second))

			decision, err := f.reconciler.reconcileInPlaceUpdates(context.Background(), f.tcp, f.controlPlane, outdated)

			require.NoError(t, err)
			assert.Zero(t, f.caller.calls, "the extension agreed to this update before; it is not asked again, nor about machine-2")
			assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
			assert.Empty(t, decision.rollout)

			stored := f.storedMachine(t)
			assert.Equal(t, f.tcp.Spec.Version, stored.Spec.Version)
			assert.Contains(t, stored.Annotations[runtimev1.PendingHooksAnnotation], "UpdateMachine", "Cluster API can begin")
			assert.JSONEq(t, `{"affectsAvailability":false}`, stored.Annotations[clusterv1.UpdateInProgressAnnotation], "what was decided when the update was triggered stands")

			var talosConfig cabptv1.TalosConfig
			require.NoError(t, f.reconciler.Get(context.Background(), ctrlKey("default", "machine-1"), &talosConfig))
			assert.Contains(t, talosConfig.Annotations, clusterv1.UpdateInProgressAnnotation)
		})
	}
}

// A Machine that is on its way out is not completed: Cluster API does not update it any more.
func TestReconcileInPlaceUpdates_DoesNotCompleteTheTriggerOfAMachineThatIsBeingDeleted(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, map[string]string{clusterv1.UpdateInProgressAnnotation: ""})
	f.machine.DeletionTimestamp = ptr.To(metav1.Now())

	_, err := f.reconciler.reconcileInPlaceUpdates(context.Background(), f.tcp, f.controlPlane, collections.New())

	require.NoError(t, err)
	assert.NotContains(t, f.storedMachine(t).Annotations, runtimev1.PendingHooksAnnotation)
}

// markUpdatingInPlace is what triggering an in-place update leaves on a Machine of the hold
// fixture: the desired version, and the mark that the update is under way.
func markUpdatingInPlace(t *testing.T, f *preTerminateFixture, name string) {
	t.Helper()

	machine := f.get(t, name)
	machine.Spec.Version = f.tcp.Spec.Version

	if machine.Annotations == nil {
		machine.Annotations = map[string]string{}
	}

	machine.Annotations[clusterv1.UpdateInProgressAnnotation] = ""
	machine.Annotations[runtimev1.PendingHooksAnnotation] = "UpdateMachine"

	require.NoError(t, f.r.Update(context.Background(), machine))
}

// The same through the whole machine reconcile: m2 is being updated in place and already has
// the new version, m1 still has the old one.
func TestReconcileMachines_OffersNoMachineWhileAnotherIsStillUpdatingInPlace(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	markUpdatingInPlace(t, f, "m2")

	_, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Zero(t, f.r.RuntimeClient.(*fakeCaller).calls, "the extension is not asked about m1 yet") //nolint:forcetypeassert // set by the fixture
	assertNotTriggered(t, f.get(t, "m1"))
	assert.Empty(t, f.deletedMachines(t))
	assert.Len(t, f.current(t), 2)

	condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
	require.NotNil(t, condition)
	assert.Equal(t, "False", string(condition.Status))
	assert.Equal(t, controlplanev1.InPlaceUpdateInProgressReason, condition.Reason)
	assert.Contains(t, condition.Message, "m2")
}

// No machine is added or taken away while one is being updated in place, as KubeadmControlPlane
// waits for an in-place update to complete before anything else: the node may be down any
// moment, and etcd would be asked to change its membership with one member short.
func TestReconcileMachines_DoesNotScaleWhileAMachineIsUpdatingInPlace(t *testing.T) {
	for name, replicas := range map[string]int32{"down": 1, "up": 3} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t, claimVersionOnly(t))
			// Nothing is outdated: m1 was updated before, m2 is being updated.
			markUpdatingInPlace(t, f, "m1")

			m1 := f.get(t, "m1")
			delete(m1.Annotations, clusterv1.UpdateInProgressAnnotation)
			delete(m1.Annotations, runtimev1.PendingHooksAnnotation)
			require.NoError(t, f.r.Update(context.Background(), m1))

			markUpdatingInPlace(t, f, "m2")

			f.tcp.Spec.Replicas = ptr.To(replicas)

			_, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

			require.NoError(t, err)
			assert.Empty(t, f.deletedMachines(t), "no machine is deleted")
			assert.Len(t, f.current(t), 2, "and none is added")
			assert.False(t, conditions.Has(f.tcp, string(controlplanev1.ResizedCondition)), "the scale operation does not run at all")

			condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
			require.NotNil(t, condition)
			assert.Equal(t, controlplanev1.InPlaceUpdateInProgressReason, condition.Reason)
		})
	}
}

// claimVersionOnly answers CanUpdateMachine the way an extension that can change the Kubernetes
// version in place does.
func claimVersionOnly(t *testing.T) func(*runtimehooksv1.CanUpdateMachineRequest, *runtimehooksv1.CanUpdateMachineResponse) {
	t.Helper()

	return func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
	}
}
