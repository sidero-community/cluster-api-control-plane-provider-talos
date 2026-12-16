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
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// upToDateFixture is the single-machine control plane of the in-place tests with its Machine
// brought to the desired version, so that it matches the TalosControlPlane spec.
func upToDateFixture(t *testing.T, mutate func(*clusterv1.Machine)) *inPlaceFixture {
	t.Helper()

	f := newInPlaceFixture(t, nil)
	f.machine.Spec.Version = f.tcp.Spec.Version

	if mutate != nil {
		mutate(f.machine)
	}

	return f
}

func (f *inPlaceFixture) upToDate() metav1.Condition {
	return f.controlPlane.machineUpToDateCondition(f.machine, f.controlPlane.MachinesWithOutdatedRolloutSpec())
}

func TestMachineUpToDateCondition(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate  func(*clusterv1.Machine)
		status  metav1.ConditionStatus
		reason  string
		message string
	}{
		"a machine that matches the spec is up to date": {
			status: metav1.ConditionTrue,
			reason: clusterv1.MachineUpToDateReason,
		},
		"a machine that does not match the spec is not, and says why": {
			mutate:  func(m *clusterv1.Machine) { m.Spec.Version = "v1.33.0" },
			status:  metav1.ConditionFalse,
			reason:  clusterv1.MachineNotUpToDateReason,
			message: "* Version v1.33.0, v1.34.0 required",
		},
		// The spec of a machine that is being updated in place is the desired one from the moment
		// the update is triggered. The machine is not there yet.
		"a machine that is being updated in place is not up to date yet": {
			mutate: func(m *clusterv1.Machine) {
				m.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}
			},
			status:  metav1.ConditionFalse,
			reason:  clusterv1.MachineUpToDateUpdatingReason,
			message: "* In-place update in progress",
		},
		"and says what the update is doing, when the Machine does": {
			mutate: func(m *clusterv1.Machine) {
				m.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}
				conditions.Set(m, metav1.Condition{
					Type: clusterv1.MachineUpdatingCondition, Status: metav1.ConditionTrue,
					Reason: clusterv1.MachineInPlaceUpdatingReason, Message: "Upgrading Talos to v1.14.1",
				})
			},
			status:  metav1.ConditionFalse,
			reason:  clusterv1.MachineUpToDateUpdatingReason,
			message: "* Upgrading Talos to v1.14.1",
		},
		"a machine that is marked for an update whose spec was not written yet is simply outdated": {
			mutate: func(m *clusterv1.Machine) {
				m.Spec.Version = "v1.33.0"
				m.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}
			},
			status:  metav1.ConditionFalse,
			reason:  clusterv1.MachineNotUpToDateReason,
			message: "* Version v1.33.0, v1.34.0 required",
		},
		// What the node runs is what counts in the end.
		"a machine whose node runs another version is still updating": {
			mutate:  func(m *clusterv1.Machine) { m.Status.Version = "v1.33.4" },
			status:  metav1.ConditionFalse,
			reason:  clusterv1.MachineUpToDateUpdatingReason,
			message: "* Machine.status.version v1.33.4, v1.34.0 required",
		},
		"a machine whose node runs the version is up to date": {
			mutate: func(m *clusterv1.Machine) { m.Status.Version = "v1.34.0" },
			status: metav1.ConditionTrue,
			reason: clusterv1.MachineUpToDateReason,
		},
		"the same version written differently is the same version": {
			mutate: func(m *clusterv1.Machine) { m.Status.Version = "1.34.0" },
			status: metav1.ConditionTrue,
			reason: clusterv1.MachineUpToDateReason,
		},
		"a machine whose node did not report a version yet is judged by its spec": {
			mutate: func(m *clusterv1.Machine) { m.Status.Version = "" },
			status: metav1.ConditionTrue,
			reason: clusterv1.MachineUpToDateReason,
		},
		// An update that completed but could not make sure of the result leaves the machine up to
		// date, so that the rollout moves on, and says so.
		"a machine that an update left dirty is up to date, with a note": {
			mutate: func(m *clusterv1.Machine) {
				m.Annotations = map[string]string{clusterv1.UpdateDirtyAnnotation: ""}
			},
			status:  metav1.ConditionTrue,
			reason:  clusterv1.MachineUpToDateReason,
			message: "In-place update completed, but the Machine might still differ from the desired state",
		},
	} {
		t.Run(name, func(t *testing.T) {
			condition := upToDateFixture(t, tc.mutate).upToDate()

			assert.Equal(t, clusterv1.MachineUpToDateCondition, condition.Type)
			assert.Equal(t, tc.status, condition.Status)
			assert.Equal(t, tc.reason, condition.Reason)
			assert.Equal(t, tc.message, condition.Message)
		})
	}
}

// The condition is written to the Machine.
func TestReconcileMachineUpToDateConditions_WritesTheCondition(t *testing.T) {
	f := upToDateFixture(t, func(m *clusterv1.Machine) {
		m.Annotations = map[string]string{clusterv1.UpdateInProgressAnnotation: ""}
		m.ResourceVersion = ""
	})

	// The fixture's own client has no status subresource for Machines, which is where conditions go.
	cl := fake.NewClientBuilder().WithScheme(f.reconciler.Scheme).
		WithStatusSubresource(&clusterv1.Machine{}).WithObjects(f.machine).Build()

	require.NoError(t, f.controlPlane.reconcileMachineUpToDateConditions(context.Background(), cl))

	stored := &clusterv1.Machine{}
	require.NoError(t, cl.Get(context.Background(), client.ObjectKeyFromObject(f.machine), stored))

	condition := conditions.Get(stored, clusterv1.MachineUpToDateCondition)
	require.NotNil(t, condition)
	assert.Equal(t, metav1.ConditionFalse, condition.Status)
	assert.Equal(t, clusterv1.MachineUpToDateUpdatingReason, condition.Reason)
}
