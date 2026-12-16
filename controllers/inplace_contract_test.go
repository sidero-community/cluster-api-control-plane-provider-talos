// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/features"
	"sigs.k8s.io/cluster-api/util/conditions"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
)

// claimVersion is the patch that covers the whole change the fixture sets up.
func claimVersion(t *testing.T, req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
	t.Helper()

	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"version": req.Desired.Machine.Spec.Version}})
	require.NoError(t, err)

	resp.MachinePatch = runtimehooksv1.Patch{PatchType: runtimehooksv1.JSONMergePatchType, Patch: patch}
}

// storedMachine reads the fixture's Machine back from the API.
func (f *inPlaceFixture) storedMachine(t *testing.T) *clusterv1.Machine {
	t.Helper()

	var machine clusterv1.Machine
	require.NoError(t, f.reconciler.Get(context.Background(), ctrlKey("default", "machine-1"), &machine))

	return &machine
}

func assertNotTriggered(t *testing.T, machine *clusterv1.Machine) {
	t.Helper()

	assert.NotContains(t, machine.Annotations, clusterv1.UpdateInProgressAnnotation)
	assert.NotContains(t, machine.Annotations, runtimev1.PendingHooksAnnotation)
}

// From Cluster API v1.15 an extension may answer CanUpdateMachine with retryAfterSeconds: it
// has not decided yet. The Machine is then neither updated nor replaced, whatever else the
// answer carries, and the extension is asked again after that time.
func TestOfferInPlace_WaitsWhileTheExtensionIsStillDeciding(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.RetryAfterSeconds = 30
		resp.Message = "asking the node"
	}

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

	require.NoError(t, err)
	assert.Empty(t, decision.claimed)
	assert.Empty(t, decision.rollout, "a decision in progress must not turn into a replacement")
	require.NotNil(t, decision.hold)
	assert.Equal(t, "machine-1", decision.hold.machine)
	assert.Equal(t, controlplanev1.WaitingForRolloutDecisionReason, decision.hold.reason)
	assert.Equal(t, 30*time.Second, decision.hold.retryAfter)
	assert.Contains(t, decision.hold.message, "machine-1")
	assert.Contains(t, decision.hold.message, "asking the node")
	assertNotTriggered(t, f.storedMachine(t))
}

// allowedOperations without UpdateInPlace: the extension could absorb the change but does not
// want it done in place, so the Machine is replaced.
func TestOfferInPlace_ReplacesWhenUpdatingInPlaceIsNotAllowed(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationReplace}
	}

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

	require.NoError(t, err)
	assert.Empty(t, decision.claimed)
	assert.ElementsMatch(t, []string{"machine-1"}, decision.rollout.Names())
	assert.Nil(t, decision.hold)
	assertNotTriggered(t, f.storedMachine(t))
}

// allowedOperations without Replace: a change the extension cannot absorb must not fall back
// to a replacement. The rollout is blocked until the extension changes its mind.
func TestOfferInPlace_BlocksWhenReplacingIsNotAllowed(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		// No patches: the change cannot be absorbed.
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
		resp.Message = "maintenance window closed"
	}

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

	require.NoError(t, err)
	assert.Empty(t, decision.claimed)
	assert.Empty(t, decision.rollout, "a replacement the extension did not allow must not happen")
	require.NotNil(t, decision.hold)
	assert.Equal(t, "machine-1", decision.hold.machine)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, decision.hold.reason)
	assert.Equal(t, rolloutBlockedRecheck, decision.hold.retryAfter)
	assert.Contains(t, decision.hold.message, "replace operation is not allowed and not all changes can be updated in-place")
	assert.Contains(t, decision.hold.message, "maintenance window closed")
	assertNotTriggered(t, f.storedMachine(t))
}

// An empty allowedOperations list allows nothing, even for a change the extension covers.
func TestOfferInPlace_BlocksWhenNoOperationIsAllowed(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{}
	}

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

	require.NoError(t, err)
	assert.Empty(t, decision.claimed)
	assert.Empty(t, decision.rollout)
	require.NotNil(t, decision.hold)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, decision.hold.reason)
	assert.Equal(t, rolloutBlockedRecheck, decision.hold.retryAfter)
	assert.Contains(t, decision.hold.message, "neither replace nor in-place update operations are allowed")
	assertNotTriggered(t, f.storedMachine(t))
}

// An operation this version does not know is not an allowed one.
func TestOfferInPlace_BlocksWhenOnlyAnUnknownOperationIsAllowed(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{"Reimage"}
	}

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

	require.NoError(t, err)
	assert.Empty(t, decision.claimed)
	assert.Empty(t, decision.rollout)
	require.NotNil(t, decision.hold)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, decision.hold.reason)
	assertNotTriggered(t, f.storedMachine(t))
}

// Cluster API's Machine, MachineSet and MachineDeployment controllers read from the annotation
// whether the update takes the Machine away for a while. An extension that says nothing is
// taken to mean it does.
func TestOfferInPlace_RecordsWhetherTheUpdateAffectsAvailability(t *testing.T) {
	for name, test := range map[string]struct {
		answer *bool
		want   bool
	}{
		"not said": {answer: nil, want: true},
		"affects":  {answer: ptr.To(true), want: true},
		"does not": {answer: ptr.To(false), want: false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, nil)
			// No InfraMachine to write: the fake client cannot apply an unregistered kind.
			delete(f.controlPlane.infraObjects, "machine-1")

			f.caller.respond = func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
				claimVersion(t, req, resp)
				resp.AffectsAvailability = test.answer
				resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
			}

			decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)

			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"machine-1"}, decision.claimed.Names())
			assert.Empty(t, decision.rollout)
			assert.Nil(t, decision.hold)

			machine := f.storedMachine(t)
			require.Contains(t, machine.Annotations, clusterv1.UpdateInProgressAnnotation)

			var data clusterv1.UpdateInProgressAnnotationData
			require.NoError(t, json.Unmarshal([]byte(machine.Annotations[clusterv1.UpdateInProgressAnnotation]), &data))
			require.NotNil(t, data.AffectsAvailability, "the value is written out, not left to the reader's default")
			assert.Equal(t, test.want, *data.AffectsAvailability)
		})
	}
}

// A hold has to bring the control plane back: nothing else would, the Machines do not change
// while the extension makes up its mind.
func TestRequeueForHold(t *testing.T) {
	hold := &rolloutHold{retryAfter: 30 * time.Second}

	assert.Equal(t, ctrl.Result{RequeueAfter: 30 * time.Second}, requeueForHold(ctrl.Result{}, hold))
	assert.Equal(t, ctrl.Result{RequeueAfter: 10 * time.Second}, requeueForHold(ctrl.Result{RequeueAfter: 10 * time.Second}, hold),
		"an earlier requeue stays")
	assert.Equal(t, ctrl.Result{RequeueAfter: 30 * time.Second}, requeueForHold(ctrl.Result{RequeueAfter: time.Minute}, hold))
	assert.Equal(t, ctrl.Result{RequeueAfter: time.Minute}, requeueForHold(ctrl.Result{RequeueAfter: time.Minute}, nil))
}

func TestMarkRolloutHold(t *testing.T) {
	f := newInPlaceFixture(t, nil)

	markRolloutHold(f.tcp, &rolloutHold{
		machine: "machine-1",
		reason:  controlplanev1.RolloutBlockedReason,
		message: "CanUpdateMachine hook blocks the rollout of Machine machine-1: replace operation is not allowed",
	})

	condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
	require.NotNil(t, condition)
	assert.Equal(t, "False", string(condition.Status))
	assert.Equal(t, controlplanev1.RolloutBlockedReason, condition.Reason)
	assert.Contains(t, condition.Message, "machine-1")
	assert.Contains(t, condition.Message, "replace operation is not allowed")
}

// holdFixture is a two-machine control plane, healthy as far as the in-place gates can tell,
// whose first machine is outdated by its Kubernetes version. The extension answers what the
// test tells it to.
func newHoldFixture(t *testing.T, respond func(*runtimehooksv1.CanUpdateMachineRequest, *runtimehooksv1.CanUpdateMachineResponse)) *preTerminateFixture {
	t.Helper()

	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.InPlaceUpdates, true)

	now := time.Now()
	tcp := newRemediationTCP(2)
	ptEtcdHealthy(tcp)

	withConfig := func(version string) func(*clusterv1.Machine) {
		return func(m *clusterv1.Machine) {
			m.Spec.Version = version
			m.Spec.Bootstrap.ConfigRef = clusterv1.ContractVersionedObjectReference{
				APIGroup: cabptv1.GroupVersion.Group,
				Kind:     "TalosConfig",
				Name:     m.Name,
			}
			// The InfraMachine itself does not exist: a machine whose InfraMachine cannot be
			// found matches the template and is carried through as it is.
			m.Spec.InfrastructureRef = clusterv1.ContractVersionedObjectReference{
				APIGroup: "infrastructure.cluster.x-k8s.io",
				Kind:     "TinkerbellMachine",
				Name:     m.Name,
			}
		}
	}

	f := newPreTerminateFixtureWithTCP(t, tcp,
		newRMMachine(tcp, "m1", now.Add(-2*time.Hour), withConfig("v1.33.0")),
		newRMMachine(tcp, "m2", now.Add(-time.Hour), withConfig("v1.34.0")))

	// The kind of the InfraMachines has to be known for their references to resolve.
	require.NoError(t, apiextensionsv1.AddToScheme(f.r.Scheme))
	require.NoError(t, f.r.Create(context.Background(), &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "tinkerbellmachines.infrastructure.cluster.x-k8s.io",
			Labels: map[string]string{clusterv1.GroupVersion.String(): "v1beta2"},
		},
	}))

	for _, name := range []string{"m1", "m2"} {
		require.NoError(t, f.r.Create(context.Background(), &cabptv1.TalosConfig{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       cabptv1.TalosConfigSpec{GenerateType: "controlplane"},
		}))
	}

	members := etcdMembersFor("m1", "m2")

	for _, name := range []string{"m1", "m2"} {
		f.dialer.clients[name] = &fakeEtcdCalls{
			name: name,
			services: []talosclient.ServiceInfo{{Service: &machineapi.ServiceInfo{
				Id:     "etcd",
				State:  "Running",
				Health: &machineapi.ServiceHealth{Healthy: true},
				Events: &machineapi.ServiceEvents{Events: []*machineapi.ServiceEvent{{State: "Running", Msg: "Health check successful"}}},
			}}},
			members:     members,
			serviceList: healthyServices(),
		}
	}

	f.r.RuntimeClient = &fakeCaller{extensions: []string{"can-update-machine"}, respond: respond}

	return f
}

// While the extension has not decided, the control plane changes nothing and comes back when
// the extension asked to be called again, saying in its condition what it is waiting for.
func TestReconcileMachines_ComesBackWhenTheExtensionAskedToBeCalledAgain(t *testing.T) {
	f := newHoldFixture(t, func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.RetryAfterSeconds = 30
		resp.Message = "asking the node"
	})

	res, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Equal(t, 30*time.Second, res.RequeueAfter)
	assert.Equal(t, 1, f.r.RuntimeClient.(*fakeCaller).calls) //nolint:forcetypeassert // set by the fixture

	condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
	require.NotNil(t, condition)
	assert.Equal(t, controlplanev1.WaitingForRolloutDecisionReason, condition.Reason)
	assert.Contains(t, condition.Message, "m1")
	assert.Contains(t, condition.Message, "asking the node")

	assert.Empty(t, f.deletedMachines(t), "no machine is replaced while the extension decides")
	assertNotTriggered(t, f.get(t, "m1"))
	assert.Len(t, f.current(t), 2, "and none is added")
}

// A rollout the extension blocks stays blocked: no replacement, no in-place update, and a
// look again later.
func TestReconcileMachines_LeavesABlockedRolloutAlone(t *testing.T) {
	f := newHoldFixture(t, func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
	})

	res, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Equal(t, rolloutBlockedRecheck, res.RequeueAfter)

	condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
	require.NotNil(t, condition)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, condition.Reason)
	assert.Contains(t, condition.Message, "m1")

	assert.Empty(t, f.deletedMachines(t))
	assertNotTriggered(t, f.get(t, "m1"))
	assert.Len(t, f.current(t), 2)
}

// fakeClock is a clock the tests move by hand.
type fakeClock struct{ at time.Time }

func (c *fakeClock) now() time.Time           { return c.at }
func (c *fakeClock) advance(by time.Duration) { c.at = c.at.Add(by) }

func (f *inPlaceFixture) offer(t *testing.T) inPlaceDecision {
	t.Helper()

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, f.machine)
	require.NoError(t, err)

	return decision
}

// retryAfterSeconds is a time to stay away, not only a time to come back: the control plane is
// reconciled for many other reasons in between, and none of them may reach the extension.
func TestOfferInPlace_DoesNotAskAgainBeforeTheTimeTheExtensionNamed(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	clock := &fakeClock{at: time.Now()}
	f.reconciler.rolloutHolds.now = clock.now

	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.RetryAfterSeconds = 30
		resp.Message = "asking the node"
	}

	first := f.offer(t)
	require.NotNil(t, first.hold)
	assert.Equal(t, 30*time.Second, first.hold.retryAfter)
	require.Equal(t, 1, f.caller.calls)

	clock.advance(10 * time.Second)

	second := f.offer(t)
	assert.Equal(t, 1, f.caller.calls, "the extension is left alone until the time it named")
	assert.Empty(t, second.claimed)
	assert.Empty(t, second.rollout)
	require.NotNil(t, second.hold)
	assert.Equal(t, controlplanev1.WaitingForRolloutDecisionReason, second.hold.reason)
	assert.Equal(t, 20*time.Second, second.hold.retryAfter, "what is left of the wait")
	assert.Contains(t, second.hold.message, "asking the node")

	clock.advance(20 * time.Second)

	// The time has come, and this time the extension declines the change.
	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, _ *runtimehooksv1.CanUpdateMachineResponse) {}

	third := f.offer(t)
	assert.Equal(t, 2, f.caller.calls)
	assert.Nil(t, third.hold)
	assert.ElementsMatch(t, []string{"machine-1"}, third.rollout.Names())

	// A decision ends the hold: nothing of it is left to answer the next offer.
	fourth := f.offer(t)
	assert.Equal(t, 3, f.caller.calls)
	assert.Nil(t, fourth.hold)
}

// A blocked rollout is looked at again after a while, not on every reconcile.
func TestOfferInPlace_LeavesTheExtensionAloneWhileTheRolloutIsBlocked(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	clock := &fakeClock{at: time.Now()}
	f.reconciler.rolloutHolds.now = clock.now

	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{}
	}

	require.NotNil(t, f.offer(t).hold)

	clock.advance(rolloutBlockedRecheck - time.Second)

	again := f.offer(t)
	assert.Equal(t, 1, f.caller.calls)
	require.NotNil(t, again.hold)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, again.hold.reason)
	assert.Equal(t, time.Second, again.hold.retryAfter)

	clock.advance(time.Second)

	f.offer(t)
	assert.Equal(t, 2, f.caller.calls)
}

// A change to the TalosControlPlane is a new question: the extension answered for the spec it
// was shown, and may answer differently for another.
func TestOfferInPlace_AsksAgainWhenTheControlPlaneSpecChanged(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.RetryAfterSeconds = 300
	}

	require.NotNil(t, f.offer(t).hold)
	require.NotNil(t, f.offer(t).hold)
	require.Equal(t, 1, f.caller.calls)

	f.tcp.Generation++

	require.NotNil(t, f.offer(t).hold)
	assert.Equal(t, 2, f.caller.calls)
}

// A hold is about one Machine: another Machine is still offered.
func TestOfferInPlace_AHoldIsForOneMachine(t *testing.T) {
	f := newInPlaceFixture(t, nil)
	f.caller.respond = func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.RetryAfterSeconds = 300
	}

	require.NotNil(t, f.offer(t).hold)

	second := f.addMachine("machine-2", nil)

	decision, err := f.reconciler.offerInPlace(context.Background(), f.tcp, f.controlPlane, second)
	require.NoError(t, err)
	require.NotNil(t, decision.hold)
	assert.Equal(t, "machine-2", decision.hold.machine)
	assert.Equal(t, 2, f.caller.calls)
}

// Scaling down picks a machine to delete, and it may pick the one the extension put on hold:
// that would be the replacement the extension did not allow. KubeadmControlPlane does not
// scale down either while its rollout is blocked.
func TestReconcileMachines_DoesNotScaleDownWhileAMachineIsOnHold(t *testing.T) {
	f := newHoldFixture(t, func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
	})
	// One machine more than asked for.
	f.tcp.Spec.Replicas = ptr.To(int32(1))

	res, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.NoError(t, err)
	assert.Empty(t, f.deletedMachines(t), "no machine is deleted while one is on hold")
	assert.False(t, conditions.Has(f.tcp, string(controlplanev1.ResizedCondition)), "the scale down does not run at all")
	assert.Equal(t, rolloutBlockedRecheck, res.RequeueAfter)

	condition := conditions.Get(f.tcp, string(controlplanev1.MachinesSpecUpToDateCondition))
	require.NotNil(t, condition)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, condition.Reason)
}
