// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
			assert.Equal(t, inPlaceRecheckAfter, decision.recheckAfter, "the control plane comes back to look")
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

	// The fixture has nothing to make a third Machine from. That the scale up had its turn shows
	// in the condition it sets, whether it starts or its preflight checks hold it.
	resized := conditions.Get(f.tcp, string(controlplanev1.ResizedCondition))
	require.NotNil(t, resized, "the scale up had its turn")
	assert.Equal(t, controlplanev1.ScalingUpReason, resized.Reason)
	assert.Contains(t, resized.Message, "to 3 replicas (actual 2)")
}

// The Machine of a member that etcd has not promoted yet is no reason for confidence. A learner
// runs a healthy etcd service and does not vote: with one, three Machines are a cluster of two,
// and an update of one of the two costs the quorum.
//
// That holds for a learner whose Machine cannot be told as well. A Machine that has just joined
// may have no node yet, and nothing then says which member is its own; the member lists still say
// that one of them does not vote.
func TestReconcileInPlaceUpdates_WaitsForANewEtcdMemberToVote(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	for name, tc := range map[string]struct {
		newcomer    func(second *clusterv1.Machine)
		countSeesIt bool
	}{
		"of a Machine that has its node": {
			newcomer:    func(*clusterv1.Machine) {},
			countSeesIt: true,
		},
		"of a Machine too new to be told by a name": {
			newcomer: func(second *clusterv1.Machine) {
				second.Status.NodeRef = clusterv1.MachineNodeReference{}
				second.Status.Addresses = nil
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, nil)
			second, dialer := f.healthyControlPlane()
			second.Spec.Version = f.tcp.Spec.Version
			tc.newcomer(second)

			members := etcdMembersFor("node-1", "node-machine-2")
			members[1].IsLearner = true

			for _, calls := range dialer.clients {
				calls.members = members
			}

			health, err := f.reconciler.etcdHealthcheck(context.Background(), f.tcp, machineList(f.controlPlane.Machines))
			require.NoError(t, err, "a learner is no fault of etcd")
			assert.Equal(t, tc.countSeesIt, health.healthy < health.machines)
			assert.True(t, health.hasLearner())

			decision, err := f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)
			assert.Zero(t, f.caller.calls, "the extension is not asked about machine-1")
			assert.Empty(t, decision.claimed)
			assert.Empty(t, decision.rollout, "a member that does not vote yet defers, it does not roll out")
			assert.Equal(t, inPlaceRecheckAfter, decision.recheckAfter, "nothing reports the promotion: the control plane comes back to look")
			assertNotTriggered(t, f.storedMachine(t))

			// Promoted, the member counts, and machine-1 gets its turn.
			members[1].IsLearner = false

			decision, err = f.reconciler.reconcileInPlaceUpdates(
				context.Background(), f.tcp, f.controlPlane, collections.FromMachines(f.machine))

			require.NoError(t, err)

			if tc.countSeesIt {
				assert.Equal(t, 1, f.caller.calls)
				assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
				assert.Zero(t, decision.recheckAfter)
			}
		})
	}
}

// An update that was put off for something no object reports the end of brings the control plane
// back by itself. Here it is a remediation that has not got to its replacement; nothing else in
// the reconcile asks for another one.
func TestReconcileMachines_ComesBackToAnUpdateItPutOff(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	f.tcp.Annotations = map[string]string{remediationInProgressAnnotation: `{"machine":"m3"}`}

	res, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Zero(t, f.r.RuntimeClient.(*fakeCaller).calls, "the extension is not asked about m1") //nolint:forcetypeassert // set by the fixture
	assertNotTriggered(t, f.get(t, "m1"))
	assert.Equal(t, inPlaceRecheckAfter, res.RequeueAfter)

	// With nothing put off, the same reconcile asks for no other: the update it starts ends with a
	// change to the Machine.
	f.tcp.Annotations = nil

	res, err = f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Equal(t, 1, f.r.RuntimeClient.(*fakeCaller).calls) //nolint:forcetypeassert // set by the fixture
	assert.Zero(t, res.RequeueAfter)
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

	// And the condition does say it, whatever the spec of the Machine: a Machine that carries the
	// mark is not up to date even when nothing of its spec is left to change, and the report is
	// shown as long as one Machine is not.
	upToDate := f.controlPlane.machineUpToDateCondition(f.machine, collections.New())
	require.Equal(t, metav1.ConditionFalse, upToDate.Status)
	conditions.Set(f.machine, upToDate)

	setRollingOutCondition(f.tcp, collections.FromMachines(f.machine), rolloutReportFrom(ctx))

	rollingOut := conditions.Get(f.tcp, controlplanev1.RollingOutCondition)
	require.NotNil(t, rollingOut)
	assert.Equal(t, controlplanev1.RollingOutInternalErrorReason, rollingOut.Reason)
	assert.Contains(t, rollingOut.Message, "Failed to complete triggering the in-place update of Machine machine-1")
}

// A trigger does not return before the client's cache has caught up with its last write, the
// pending hook. A reconcile that read the Machine as it was a moment earlier, marked and without
// the hook, would take the trigger for one that stopped half way and run it again.
//
// What the cache shows meanwhile is no measure of that. It may still show the Machine as it was
// before the trigger, without the mark: that is what a Machine looks like whose update is over,
// too. The version of the last write tells the two apart.
func TestTriggerInPlaceUpdate_WaitsForTheCacheToCatchUp(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	for name, shows := range map[string]func(before *clusterv1.Machine) *clusterv1.Machine{
		"that shows the Machine as it was before the trigger": func(before *clusterv1.Machine) *clusterv1.Machine {
			return before
		},
		"that shows the Machine between the first write and the last": func(before *clusterv1.Machine) *clusterv1.Machine {
			between := before.DeepCopy()
			between.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}

			return between
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, nil)
			second, _ := f.healthyControlPlane()
			second.Spec.Version = f.tcp.Spec.Version

			stale := shows(f.storedMachine(t))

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
							stale.DeepCopyInto(machine)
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
		})
	}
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

	owned := ownedBy(stored, ssa.ManagerName)
	assert.Contains(t, owned, "example.com/kept", "what the Machine should be is applied")
	assert.NotContains(t, owned, clusterv1.UpdateInProgressAnnotation)
	assert.NotContains(t, owned, runtimev1.PendingHooksAnnotation)

	// A provider before this one applied the mark with the rest, and has shared it with the patch
	// since. Leaving it out of the next apply gives up that share and nothing more: the mark
	// stays on the Machine until Cluster API takes it away.
	shared := stored.DeepCopy()
	shared.TypeMeta = metav1.TypeMeta{APIVersion: clusterv1.GroupVersion.String(), Kind: "Machine"}
	shared.ResourceVersion = ""
	shared.ManagedFields = nil
	require.NoError(t, ssa.Patch(ctx, c, shared))

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(machine), stored))
	require.Contains(t, ownedBy(stored, ssa.ManagerName), clusterv1.UpdateInProgressAnnotation, "the mark is shared now")

	require.NoError(t, applyDesiredMachine(ctx, c, stored.DeepCopy()))

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(machine), stored))
	assert.Contains(t, stored.Annotations, clusterv1.UpdateInProgressAnnotation)
	assert.Contains(t, stored.Annotations, runtimev1.PendingHooksAnnotation)
	assert.NotContains(t, ownedBy(stored, ssa.ManagerName), clusterv1.UpdateInProgressAnnotation)
	assert.NotContains(t, ownedBy(stored, ssa.ManagerName), runtimev1.PendingHooksAnnotation)
}

// ownedBy is what the field manager owns of the Machine by an apply, as the API server records it.
func ownedBy(machine *clusterv1.Machine, manager string) string {
	var owned strings.Builder

	for _, entry := range machine.ManagedFields {
		if entry.Manager == manager && entry.Operation == metav1.ManagedFieldsOperationApply && entry.FieldsV1 != nil {
			owned.WriteString(entry.FieldsV1.GetRawString())
		}
	}

	return owned.String()
}
