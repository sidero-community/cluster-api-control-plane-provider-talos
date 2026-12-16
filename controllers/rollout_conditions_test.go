// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// rcMachine is a control plane Machine as the rollout conditions see it: a name, perhaps an
// UpToDate condition, perhaps a deletion that began some time ago.
func rcMachine(name string, mutators ...func(*clusterv1.Machine)) *clusterv1.Machine {
	m := &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}

	for _, mutate := range mutators {
		mutate(m)
	}

	return m
}

func rcUpToDate(m *clusterv1.Machine) {
	conditions.Set(m, metav1.Condition{
		Type: clusterv1.MachineUpToDateCondition, Status: metav1.ConditionTrue, Reason: clusterv1.MachineUpToDateReason,
	})
}

func rcNotUpToDate(reason, message string) func(*clusterv1.Machine) {
	return func(m *clusterv1.Machine) {
		conditions.Set(m, metav1.Condition{
			Type: clusterv1.MachineUpToDateCondition, Status: metav1.ConditionFalse, Reason: reason, Message: message,
		})
	}
}

func rcDeletingFor(d time.Duration) func(*clusterv1.Machine) {
	return func(m *clusterv1.Machine) {
		m.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now().Add(-d)))
	}
}

func rcTCP(replicas *int32) *controlplanev1.TalosControlPlane {
	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Spec:       controlplanev1.TalosControlPlaneSpec{Replicas: replicas},
	}
	tcp.Spec.MachineTemplate.Spec.InfrastructureRef.Kind = "TinkerbellMachineTemplate"

	return tcp
}

func TestSetRollingOutCondition(t *testing.T) {
	outdated := rcNotUpToDate(clusterv1.MachineNotUpToDateReason, "* TalosConfig is not up-to-date\n* Version v1.33.0, v1.34.0 required")
	updating := rcNotUpToDate(clusterv1.MachineUpToDateUpdatingReason, "* In-place update in progress")

	waiting := &rolloutHold{
		machine: "m1", reason: controlplanev1.WaitingForRolloutDecisionReason,
		message: "Waiting for the CanUpdateMachine hook to decide how Machine m1 can be updated",
	}
	blocked := &rolloutHold{
		machine: "m1", reason: controlplanev1.RolloutBlockedReason,
		message: "Rollout of Machine m1 is blocked by the CanUpdateMachine hook: replace operation is not allowed",
	}

	for name, tc := range map[string]struct {
		machines []*clusterv1.Machine
		report   rolloutReport
		status   metav1.ConditionStatus
		reason   string
		message  string
	}{
		"nothing to roll out": {
			machines: []*clusterv1.Machine{rcMachine("m1", rcUpToDate), rcMachine("m2", rcUpToDate)},
			status:   metav1.ConditionFalse,
			reason:   controlplanev1.NotRollingOutReason,
		},
		"a machine that has no condition yet is not counted": {
			machines: []*clusterv1.Machine{rcMachine("m1", rcUpToDate), rcMachine("m2")},
			status:   metav1.ConditionFalse,
			reason:   controlplanev1.NotRollingOutReason,
		},
		"machines that are not up to date are rolling out, for the reasons they give, the version first": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated), rcMachine("m2", updating), rcMachine("m3", rcUpToDate)},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RollingOutReason,
			message: "Rolling out 2 not up-to-date replicas:\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* In-place update in progress\n" +
				"* TalosConfig is not up-to-date",
		},
		"the same reason of two machines is given once": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated), rcMachine("m2", outdated)},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RollingOutReason,
			message: "Rolling out 2 not up-to-date replicas:\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		"a machine on its way out that is not up to date still counts": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated, rcDeletingFor(time.Minute)), rcMachine("m2", rcUpToDate)},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RollingOutReason,
			message: "Rolling out 1 not up-to-date replicas:\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		"the extension has not decided": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated)},
			report:   rolloutReport{hold: waiting},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.WaitingForRolloutDecisionReason,
			message: "Rolling out 1 not up-to-date replicas:\n" +
				"* Waiting for the CanUpdateMachine hook to decide how Machine m1 can be updated\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		"the extension blocks the rollout": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated)},
			report:   rolloutReport{hold: blocked},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RolloutBlockedReason,
			message: "Rolling out 1 not up-to-date replicas:\n" +
				"* Rollout of Machine m1 is blocked by the CanUpdateMachine hook: replace operation is not allowed\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		"the extension could not be asked": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated)},
			report:   rolloutReport{internalError: "Blocked by CanUpdateMachine hook for Machine m1: connection refused"},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RollingOutInternalErrorReason,
			message: "Rolling out 1 not up-to-date replicas:\n" +
				"* Blocked by CanUpdateMachine hook for Machine m1: connection refused\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		"the control plane is not fit for the next step": {
			machines: []*clusterv1.Machine{rcMachine("m1", outdated)},
			report:   rolloutReport{preflight: "machine m2 does not have a corresponding Node yet"},
			status:   metav1.ConditionTrue,
			reason:   controlplanev1.RollingOutReason,
			message: "Rolling out 1 not up-to-date replicas:\n" +
				"* Waiting for the control plane to pass the preflight checks: machine m2 does not have a corresponding Node yet\n" +
				"* Version v1.33.0, v1.34.0 required\n" +
				"* TalosConfig is not up-to-date",
		},
		// What a reconcile found out says why a rollout waits, never that there is one: that is
		// read from the Machines.
		"a hold without a machine to roll out says nothing": {
			machines: []*clusterv1.Machine{rcMachine("m1", rcUpToDate)},
			report:   rolloutReport{hold: blocked, internalError: "Blocked by CanUpdateMachine hook for Machine m1: connection refused"},
			status:   metav1.ConditionFalse,
			reason:   controlplanev1.NotRollingOutReason,
		},
	} {
		t.Run(name, func(t *testing.T) {
			tcp := rcTCP(ptr.To[int32](3))

			setRollingOutCondition(tcp, collections.FromMachines(tc.machines...), &tc.report)

			condition := conditions.Get(tcp, controlplanev1.RollingOutCondition)
			require.NotNil(t, condition)
			assert.Equal(t, tc.status, condition.Status)
			assert.Equal(t, tc.reason, condition.Reason)
			assert.Equal(t, tc.message, condition.Message)
		})
	}
}

func TestSetScalingConditions(t *testing.T) {
	three := []*clusterv1.Machine{rcMachine("m1"), rcMachine("m2"), rcMachine("m3")}
	one := []*clusterv1.Machine{rcMachine("m1")}

	type want struct {
		status  metav1.ConditionStatus
		reason  string
		message string
	}

	for name, tc := range map[string]struct {
		replicas *int32
		deleting bool
		machines []*clusterv1.Machine
		report   rolloutReport
		up, down want
	}{
		"as many machines as asked for": {
			replicas: ptr.To[int32](3),
			machines: three,
			up:       want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingUpReason},
			down:     want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingDownReason},
		},
		"no number of machines asked for yet": {
			machines: one,
			up:       want{status: metav1.ConditionUnknown, reason: controlplanev1.ScalingUpWaitingForReplicasSetReason, message: "Waiting for spec.replicas set"},
			down:     want{status: metav1.ConditionUnknown, reason: controlplanev1.ScalingDownWaitingForReplicasSetReason, message: "Waiting for spec.replicas set"},
		},
		"fewer machines than asked for": {
			replicas: ptr.To[int32](3),
			machines: one,
			up:       want{status: metav1.ConditionTrue, reason: controlplanev1.ScalingUpReason, message: "Scaling up from 1 to 3 replicas"},
			down:     want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingDownReason},
		},
		"fewer machines than asked for, and the control plane not fit for another": {
			replicas: ptr.To[int32](3),
			machines: one,
			report:   rolloutReport{preflight: "machine m1 does not have a corresponding Node yet"},
			up: want{
				status: metav1.ConditionTrue, reason: controlplanev1.ScalingUpReason,
				message: "Scaling up from 1 to 3 replicas:\n" +
					"* Waiting for the control plane to pass the preflight checks: machine m1 does not have a corresponding Node yet",
			},
			down: want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingDownReason},
		},
		"fewer machines than asked for, and no template to make one from": {
			replicas: ptr.To[int32](3),
			machines: one,
			report:   rolloutReport{infraTemplateNotFound: true},
			up: want{
				status: metav1.ConditionTrue, reason: controlplanev1.ScalingUpReason,
				message: "Scaling up from 1 to 3 replicas:\n* Blocked because TinkerbellMachineTemplate does not exist",
			},
			down: want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingDownReason},
		},
		"enough machines, and no template to make another from": {
			replicas: ptr.To[int32](1),
			machines: one,
			report:   rolloutReport{infraTemplateNotFound: true},
			up: want{
				status: metav1.ConditionFalse, reason: controlplanev1.NotScalingUpReason,
				message: "Scaling up would be blocked because TinkerbellMachineTemplate does not exist",
			},
			down: want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingDownReason},
		},
		"more machines than asked for": {
			replicas: ptr.To[int32](1),
			machines: three,
			report:   rolloutReport{preflight: "machine m2 is being deleted"},
			up:       want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingUpReason},
			down: want{
				status: metav1.ConditionTrue, reason: controlplanev1.ScalingDownReason,
				message: "Scaling down from 3 to 1 replicas:\n" +
					"* Waiting for the control plane to pass the preflight checks: machine m2 is being deleted",
			},
		},
		// A machine that is on its way out is still a machine of the control plane.
		"a machine that takes long to go": {
			replicas: ptr.To[int32](2),
			machines: []*clusterv1.Machine{rcMachine("m1"), rcMachine("m2"), rcMachine("m3", rcDeletingFor(20*time.Minute))},
			up:       want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingUpReason},
			down: want{
				status: metav1.ConditionTrue, reason: controlplanev1.ScalingDownReason,
				message: "Scaling down from 3 to 2 replicas:\n* Blocked because Machine m3 is in deletion since more than 15m",
			},
		},
		"a control plane that is being deleted wants no machine": {
			replicas: ptr.To[int32](3),
			deleting: true,
			machines: three,
			up:       want{status: metav1.ConditionFalse, reason: controlplanev1.NotScalingUpReason},
			down:     want{status: metav1.ConditionTrue, reason: controlplanev1.ScalingDownReason, message: "Scaling down from 3 to 0 replicas"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			tcp := rcTCP(tc.replicas)
			if tc.deleting {
				tcp.DeletionTimestamp = ptr.To(metav1.Now())
			}

			machines := collections.FromMachines(tc.machines...)

			setScalingUpCondition(tcp, machines, &tc.report)
			setScalingDownCondition(tcp, machines, &tc.report)

			for conditionType, want := range map[string]want{
				controlplanev1.ScalingUpCondition:   tc.up,
				controlplanev1.ScalingDownCondition: tc.down,
			} {
				condition := conditions.Get(tcp, conditionType)
				require.NotNil(t, condition, conditionType)
				assert.Equal(t, want.status, condition.Status, conditionType)
				assert.Equal(t, want.reason, condition.Reason, conditionType)
				assert.Equal(t, want.message, condition.Message, conditionType)
			}
		})
	}
}

// What a reconcile reports is for that reconcile only.
func TestRolloutReportIsPerReconcile(t *testing.T) {
	ctx := withRolloutReport(context.Background())
	rolloutReportFrom(ctx).preflight = "etcd is not healthy"

	assert.Equal(t, "etcd is not healthy", rolloutReportFrom(ctx).preflight, "one reconcile shares one report")
	assert.Empty(t, rolloutReportFrom(withRolloutReport(context.Background())).preflight, "the next starts with an empty one")

	// Outside of a reconcile there is nothing to report to; what is written goes nowhere.
	rolloutReportFrom(context.Background()).preflight = "dropped"
	assert.Empty(t, rolloutReportFrom(context.Background()).preflight)
}

// unreachableWorkloadCluster is a cluster cache whose workload cluster does not answer.
type unreachableWorkloadCluster struct{ clustercache.ClusterCache }

func (unreachableWorkloadCluster) GetClient(context.Context, client.ObjectKey) (client.Client, error) {
	return nil, errors.New("the workload API server does not answer")
}

// reconcileMachinesAndStatus runs the machine reconcile and then the status update that ends
// every reconcile, within one reconcile's report, the way Reconcile does.
func (f *preTerminateFixture) reconcileMachinesAndStatus(t *testing.T) *controlplanev1.TalosControlPlane {
	t.Helper()

	// The workload cluster does not answer; the status update gets as far as it can without it.
	f.r.ClusterCache = unreachableWorkloadCluster{}

	ctx := withRolloutReport(context.Background())

	_, err := f.r.reconcileMachines(ctx, f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)
	require.NoError(t, err)
	require.NoError(t, f.r.updateStatus(ctx, f.tcp, f.cluster))

	return f.tcp
}

func requireCondition(t *testing.T, tcp *controlplanev1.TalosControlPlane, conditionType string) *metav1.Condition {
	t.Helper()

	condition := conditions.Get(tcp, conditionType)
	require.NotNil(t, condition, "no %s condition", conditionType)

	return condition
}

// The hold the extension asked for is why the rollout stands still, and the condition that
// Cluster API reads says so.
func TestRollingOutCondition_SaysThatTheExtensionHasNotDecided(t *testing.T) {
	f := newHoldFixture(t, func(req *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		claimVersion(t, req, resp)
		resp.RetryAfterSeconds = 30
		resp.Message = "asking the node"
	})

	tcp := f.reconcileMachinesAndStatus(t)

	rollingOut := requireCondition(t, tcp, controlplanev1.RollingOutCondition)
	assert.Equal(t, metav1.ConditionTrue, rollingOut.Status)
	assert.Equal(t, controlplanev1.WaitingForRolloutDecisionReason, rollingOut.Reason)
	assert.Contains(t, rollingOut.Message, "Rolling out 1 not up-to-date replicas")
	assert.Contains(t, rollingOut.Message, "asking the node")
	assert.Contains(t, rollingOut.Message, "* Version v1.33.0, v1.34.0 required")

	assert.Equal(t, metav1.ConditionFalse, requireCondition(t, tcp, controlplanev1.ScalingUpCondition).Status)
	assert.Equal(t, metav1.ConditionFalse, requireCondition(t, tcp, controlplanev1.ScalingDownCondition).Status)
}

func TestRollingOutCondition_SaysThatTheExtensionBlocksTheRollout(t *testing.T) {
	f := newHoldFixture(t, func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
	})

	rollingOut := requireCondition(t, f.reconcileMachinesAndStatus(t), controlplanev1.RollingOutCondition)

	assert.Equal(t, metav1.ConditionTrue, rollingOut.Status)
	assert.Equal(t, controlplanev1.RolloutBlockedReason, rollingOut.Reason)
	assert.Contains(t, rollingOut.Message, "Rollout of Machine m1 is blocked by the CanUpdateMachine hook")
}

// An extension that cannot be asked fails the reconcile, which is retried. Until it answers,
// the condition says what the rollout is stuck on, and that it is not a decision of the
// extension.
func TestRollingOutCondition_SaysThatTheExtensionCouldNotBeAsked(t *testing.T) {
	f := newHoldFixture(t, func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.Status = runtimehooksv1.ResponseStatusFailure
		resp.Message = "the node did not answer"
	})
	f.r.ClusterCache = unreachableWorkloadCluster{}

	ctx := withRolloutReport(context.Background())

	_, err := f.r.reconcileMachines(ctx, f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)
	require.Error(t, err)
	require.NoError(t, f.r.updateStatus(ctx, f.tcp, f.cluster))

	rollingOut := requireCondition(t, f.tcp, controlplanev1.RollingOutCondition)
	assert.Equal(t, metav1.ConditionTrue, rollingOut.Status)
	assert.Equal(t, controlplanev1.RollingOutInternalErrorReason, rollingOut.Reason)
	assert.Contains(t, rollingOut.Message, "* Blocked by CanUpdateMachine hook for Machine m1: ")
	assert.Contains(t, rollingOut.Message, "the node did not answer")
}

// A reason belongs to the reconcile that found it. The next one, which here does not get to ask
// the extension at all, reports the rollout and nothing more.
func TestRollingOutCondition_DoesNotKeepAReasonFromAnEarlierReconcile(t *testing.T) {
	f := newHoldFixture(t, func(_ *runtimehooksv1.CanUpdateMachineRequest, resp *runtimehooksv1.CanUpdateMachineResponse) {
		resp.AllowedOperations = &[]runtimehooksv1.MachineUpdateOperation{runtimehooksv1.MachineUpdateOperationUpdateInPlace}
	})

	require.Equal(t, controlplanev1.RolloutBlockedReason,
		requireCondition(t, f.reconcileMachinesAndStatus(t), controlplanev1.RollingOutCondition).Reason)

	// A reconcile that ends before the machines are looked at, as one does while a machine is
	// being remediated: only the status is brought up to date.
	require.NoError(t, f.r.updateStatus(withRolloutReport(context.Background()), f.tcp, f.cluster))

	rollingOut := requireCondition(t, f.tcp, controlplanev1.RollingOutCondition)
	assert.Equal(t, metav1.ConditionTrue, rollingOut.Status)
	assert.Equal(t, controlplanev1.RollingOutReason, rollingOut.Reason)
	assert.NotContains(t, rollingOut.Message, "blocked")
}

// A machine that is being updated in place has the new spec already. The control plane is
// rolling out until the update is done.
func TestRollingOutCondition_CountsAMachineThatIsStillUpdatingInPlace(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	markUpdatingInPlace(t, f, "m1")

	rollingOut := requireCondition(t, f.reconcileMachinesAndStatus(t), controlplanev1.RollingOutCondition)

	assert.Equal(t, metav1.ConditionTrue, rollingOut.Status)
	assert.Equal(t, controlplanev1.RollingOutReason, rollingOut.Reason)
	assert.Equal(t, "Rolling out 1 not up-to-date replicas:\n* In-place update in progress", rollingOut.Message)
}

// The preflight check that keeps a machine from being added is named where Cluster API looks
// for it.
func TestScalingUpCondition_SaysWhatTheScaleUpIsWaitingFor(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	// Nothing to roll out, and one machine more wanted. m2 has no node yet, which the
	// preflight checks do not let pass.
	markUpdatingInPlace(t, f, "m1")

	m1 := f.get(t, "m1")
	delete(m1.Annotations, clusterv1.UpdateInProgressAnnotation)
	delete(m1.Annotations, runtimev1.PendingHooksAnnotation)
	require.NoError(t, f.r.Update(context.Background(), m1))

	m2 := f.get(t, "m2")
	m2.Status.NodeRef = clusterv1.MachineNodeReference{}
	require.NoError(t, f.r.Status().Update(context.Background(), m2))

	f.tcp.Spec.Replicas = ptr.To[int32](3)

	tcp := f.reconcileMachinesAndStatus(t)

	scalingUp := requireCondition(t, tcp, controlplanev1.ScalingUpCondition)
	assert.Equal(t, metav1.ConditionTrue, scalingUp.Status)
	assert.Equal(t, controlplanev1.ScalingUpReason, scalingUp.Reason)
	assert.Contains(t, scalingUp.Message, "Scaling up from 2 to 3 replicas:\n* Waiting for the control plane to pass the preflight checks: ")
	assert.Contains(t, scalingUp.Message, "m2")

	assert.Equal(t, metav1.ConditionFalse, requireCondition(t, tcp, controlplanev1.ScalingDownCondition).Status)
	assert.Equal(t, metav1.ConditionFalse, requireCondition(t, tcp, controlplanev1.RollingOutCondition).Status)
}

// A control plane that is being deleted still says what is left of it.
func TestScalingDownCondition_IsSetWhileTheControlPlaneIsDeleted(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	f.tcp.DeletionTimestamp = ptr.To(metav1.Now())

	require.NoError(t, f.r.updateStatus(withRolloutReport(context.Background()), f.tcp, f.cluster))

	scalingDown := requireCondition(t, f.tcp, controlplanev1.ScalingDownCondition)
	assert.Equal(t, metav1.ConditionTrue, scalingDown.Status)
	assert.Equal(t, "Scaling down from 2 to 0 replicas", scalingDown.Message)

	assert.Equal(t, metav1.ConditionFalse, requireCondition(t, f.tcp, controlplanev1.ScalingUpCondition).Status)
	requireCondition(t, f.tcp, controlplanev1.RollingOutCondition)
}
