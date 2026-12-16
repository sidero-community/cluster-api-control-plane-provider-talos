// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/features"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/internal/ssa"
)

// No in-place update is started while the control plane has fewer Machines than it should have.
// A Machine that was remediated, replaced or deleted by hand is gone before the one that takes
// its place exists, and in between nothing is being deleted and all that is left of etcd is
// healthy: two members where there should be three. An update that restarts one of the two leaves
// one, and etcd without its quorum. The control plane is brought back to its size first.
func TestReconcileInPlaceUpdates_StartsNoUpdateWhileTheControlPlaneIsShortOfAMachine(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	for name, short := range map[string]func(f *inPlaceFixture){
		"with a Machine fewer than spec.replicas": func(f *inPlaceFixture) {
			f.tcp.Spec.Replicas = ptr.To[int32](3)
		},
		"with the replacement of a remediated Machine still to come": func(f *inPlaceFixture) {
			f.tcp.Spec.Replicas = ptr.To[int32](2)
			f.tcp.Annotations = map[string]string{remediationInProgressAnnotation: `{"machine":"machine-3"}`}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, nil)
			second, _ := f.healthyControlPlane()
			second.Spec.Version = f.tcp.Spec.Version

			short(f)

			decision, err := f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)
			assert.Zero(t, f.caller.calls, "the extension is not asked about machine-1")
			assert.Empty(t, decision.claimed)
			assert.Empty(t, decision.rollout, "and machine-1 is not replaced instead: the scale up comes first")
			assert.Nil(t, decision.hold)
			assertNotTriggered(t, f.storedMachine(t))

			// It is the missing Machine that held the update back: at its size, the same control
			// plane gives machine-1 its turn.
			f.tcp.Spec.Replicas = ptr.To[int32](2)
			f.tcp.Annotations = nil

			decision, err = f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)
			assert.Equal(t, 1, f.caller.calls)
			assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
		})
	}
}

// The same through the whole machine reconcile: with a Machine missing, the control plane goes on
// to scale up and leaves the outdated Machine alone.
func TestReconcileMachines_ScalesUpBeforeItUpdatesInPlace(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	f.tcp.Spec.Replicas = ptr.To[int32](3)

	_, _ = f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	assert.Zero(t, f.r.RuntimeClient.(*fakeCaller).calls, "the extension is not asked about m1") //nolint:forcetypeassert // set by the fixture
	assertNotTriggered(t, f.get(t, "m1"))
	assert.Empty(t, f.deletedMachines(t))

	// The fixture has nothing to make a third Machine from; that the scale up had its turn shows
	// in the condition it sets when it starts.
	resized := conditions.Get(f.tcp, string(controlplanev1.ResizedCondition))
	require.NotNil(t, resized, "the scale up was started")
	assert.Equal(t, controlplanev1.ScalingUpReason, resized.Reason)
	assert.Contains(t, resized.Message, "to 3 replicas (actual 2)")
}

// The Machine of a member that etcd has not promoted yet is no reason for confidence. A learner
// runs a healthy etcd service and does not vote: with one, three Machines are a cluster of two,
// and an update of one of the two costs the quorum.
func TestReconcileInPlaceUpdates_WaitsForANewEtcdMemberToVote(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, nil)
	second, dialer := f.healthyControlPlane()
	second.Spec.Version = f.tcp.Spec.Version

	members := etcdMembersFor("node-1", "node-machine-2")
	members[1].IsLearner = true

	for _, calls := range dialer.clients {
		calls.members = members
	}

	decision, err := f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.Zero(t, f.caller.calls, "the extension is not asked about machine-1")
	assert.Empty(t, decision.claimed)
	assert.Empty(t, decision.rollout, "a member that does not vote yet defers, it does not roll out")
	assertNotTriggered(t, f.storedMachine(t))

	// Promoted, the member counts, and machine-1 gets its turn.
	members[1].IsLearner = false

	decision, err = f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.Equal(t, 1, f.caller.calls)
	assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
}

// A trigger that cannot be completed stops the control plane from doing anything else to its
// machines, so the RollingOut condition has to say what it is stuck on.
func TestReconcileInPlaceUpdates_SaysWhyATriggerCannotBeCompleted(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, map[string]string{clusterv1.UpdateInProgressAnnotation: ""})
	// The Machine's TalosConfig is gone, and with it what the update would have written.
	delete(f.controlPlane.talosConfigs, "machine-1")

	ctx := withRolloutReport(context.Background())

	_, err := f.reconciler.reconcileInPlaceUpdates(ctx, f.tcp, f.controlPlane, collections.New())

	require.ErrorContains(t, err, "failed to complete triggering the in-place update of default/machine-1")
	assert.Contains(t, rolloutReportFrom(ctx).internalError, "Failed to complete triggering the in-place update of Machine machine-1")
	assert.NotContains(t, f.storedMachine(t).Annotations, runtimev1.PendingHooksAnnotation)
}

// A trigger does not return before the client's cache shows its last write, the pending hook. A
// reconcile that read the Machine as it was a moment earlier, marked and without the hook, would
// take the trigger for one that stopped half way and run it again.
func TestTriggerInPlaceUpdate_WaitsForTheCacheToShowThePendingHook(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	f := newInPlaceFixture(t, nil)
	second, _ := f.healthyControlPlane()
	second.Spec.Version = f.tcp.Spec.Version

	// A cache that is three reads behind the write of the pending hook.
	behind, reads := 3, 0

	f.reconciler.Client = interceptor.NewClient(f.reconciler.Client.(client.WithWatch), interceptor.Funcs{ //nolint:forcetypeassert // the fake client is one
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}

			machine, ok := obj.(*clusterv1.Machine)
			if !ok || key.Name != "machine-1" {
				return nil
			}

			if _, pending := machine.Annotations[runtimev1.PendingHooksAnnotation]; pending {
				reads++

				if reads <= behind {
					delete(machine.Annotations, runtimev1.PendingHooksAnnotation)
				}
			}

			return nil
		},
	})

	started := time.Now()

	decision, err := f.reconciler.reconcileInPlaceUpdates(
		context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
	assert.Equal(t, behind+1, reads, "the trigger read until the cache had caught up, and no further")
	assert.Less(t, time.Since(started), triggerCacheWait, "and did not sit out its timeout")
}

// The mark of an update in progress and the pending hooks are not applied with the desired
// Machine, even when the Machine it was copied from carries them, as it does when a trigger is
// completed. Applied, they would belong to the provider's field manager, which would put the mark
// back on a Machine whose update Cluster API had finished.
func TestApplyDesiredMachineLeavesTheMarkOfTheUpdateOut(t *testing.T) {
	c, _ := machineAPI(t)
	ctx := t.Context()

	machine := newStoredMachine(t, c, "machine-1")

	marked := machine.DeepCopy()
	marked.Annotations = map[string]string{
		clusterv1.UpdateInProgressAnnotation: "",
		runtimev1.PendingHooksAnnotation:     "UpdateMachine",
		"example.com/kept":                   "yes",
	}
	require.NoError(t, c.Patch(ctx, marked, client.MergeFrom(machine)))

	desired := marked.DeepCopy()
	desired.Spec.Version = "v1.35.0"
	require.NoError(t, applyDesiredMachine(ctx, c, desired))

	stored := &clusterv1.Machine{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(machine), stored))
	assert.Equal(t, "v1.35.0", stored.Spec.Version)
	assert.Contains(t, stored.Annotations, clusterv1.UpdateInProgressAnnotation, "the mark stays where the patch put it")
	assert.Contains(t, stored.Annotations, runtimev1.PendingHooksAnnotation)

	for _, entry := range stored.ManagedFields {
		if entry.Manager != ssa.ManagerName {
			continue
		}

		owned := entry.FieldsV1.GetRawString()
		assert.Contains(t, owned, "example.com/kept", "what the Machine should be is applied")
		assert.NotContains(t, owned, clusterv1.UpdateInProgressAnnotation)
		assert.NotContains(t, owned, runtimev1.PendingHooksAnnotation)
	}

	// Cluster API finishes the update. The next apply of the provider leaves the Machine without the mark.
	finished := stored.DeepCopy()
	delete(finished.Annotations, clusterv1.UpdateInProgressAnnotation)
	delete(finished.Annotations, runtimev1.PendingHooksAnnotation)
	require.NoError(t, c.Patch(ctx, finished, client.MergeFrom(stored)))

	again := &clusterv1.Machine{}
	require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(mustUnstructured(t, finished), again))
	require.NoError(t, applyDesiredMachine(ctx, c, again))

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(machine), stored))
	assertNotTriggered(t, stored)
}

func mustUnstructured(t *testing.T, obj runtime.Object) map[string]any {
	t.Helper()

	out, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	require.NoError(t, err)

	return out
}
