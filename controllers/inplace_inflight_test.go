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
	"sigs.k8s.io/cluster-api/pkg/features"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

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
	second.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}

	decision, err := f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.Zero(t, f.caller.calls, "no second machine is offered while one is updating")
	assert.ElementsMatch(t, []string{"machine-2"}, decision.claimed.Names())
	assert.Empty(t, decision.rollout, "and none is replaced")
}

// A Machine that is on its way out does not keep the others waiting: Cluster API stops calling
// the update hook for it, and nothing would ever end the wait.
func TestReconcileInPlaceUpdates_ADeletingMachineThatWasUpdatingHoldsNoOne(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, nil)
	second, _ := f.healthyControlPlane()

	second.Spec.Version = f.tcp.Spec.Version
	second.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}
	second.DeletionTimestamp = ptr.To(metav1.Now())

	decision, err := f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.Equal(t, 1, f.caller.calls)
	assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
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
