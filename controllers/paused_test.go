// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/conditions"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
)

// pausableControlPlane is a control plane that is owned by its cluster and has nothing else: a
// reconcile that gets past the pause check stops at the infrastructure that is not provisioned.
func pausableControlPlane(name string) (*clusterv1.Cluster, *controlplanev1.TalosControlPlane) {
	cluster := newCluster(&types.NamespacedName{Namespace: metav1.NamespaceDefault, Name: name})

	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: metav1.NamespaceDefault,
			Name:      name,
			OwnerReferences: []metav1.OwnerReference{{
				Kind:       "Cluster",
				APIVersion: clusterv1.GroupVersion.String(),
				Name:       name,
			}},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{Version: "v1.35.0"},
	}

	return cluster, tcp
}

func reconcilePaused(ctx context.Context, t *testing.T, c client.Client, tcp *controlplanev1.TalosControlPlane) (ctrl.Result, *metav1.Condition) {
	t.Helper()

	result, err := newReconciler(c).Reconcile(ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	require.NoError(t, err)

	got := &controlplanev1.TalosControlPlane{}
	require.NoError(t, c.Get(ctx, util.ObjectKey(tcp), got))

	return result, conditions.Get(got, clusterv1.PausedCondition)
}

func TestPausedClusterIsReportedOnTheControlPlane(t *testing.T) {
	cluster, tcp := pausableControlPlane("paused-cluster")
	cluster.Spec.Paused = new(true)

	c := newFakeClient(cluster, tcp)

	_, paused := reconcilePaused(t.Context(), t, c, tcp)

	require.NotNil(t, paused, "the control plane has to say whether it is paused")
	assert.Equal(t, metav1.ConditionTrue, paused.Status)
	assert.Equal(t, clusterv1.PausedReason, paused.Reason)
	assert.Contains(t, paused.Message, "Cluster spec.paused is set to true")
}

func TestPausedAnnotationIsReportedOnTheControlPlane(t *testing.T) {
	cluster, tcp := pausableControlPlane("paused-annotation")
	tcp.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}

	c := newFakeClient(cluster, tcp)

	_, paused := reconcilePaused(t.Context(), t, c, tcp)

	require.NotNil(t, paused, "the control plane has to say whether it is paused")
	assert.Equal(t, metav1.ConditionTrue, paused.Status)
	assert.Contains(t, paused.Message, "TalosControlPlane has the cluster.x-k8s.io/paused annotation")
}

func TestControlPlaneThatIsNotPausedSaysSo(t *testing.T) {
	cluster, tcp := pausableControlPlane("not-paused")

	c := newFakeClient(cluster, tcp)

	_, paused := reconcilePaused(t.Context(), t, c, tcp)

	require.NotNil(t, paused, "the control plane has to say whether it is paused")
	assert.Equal(t, metav1.ConditionFalse, paused.Status)
	assert.Equal(t, clusterv1.NotPausedReason, paused.Reason)
}

// A paused control plane is left alone, down to its finalizer, and picked up again once the pause
// is lifted.
func TestPausedControlPlaneIsLeftAloneUntilItIsUnpaused(t *testing.T) {
	ctx := t.Context()

	cluster, tcp := pausableControlPlane("unpause")
	cluster.Spec.Paused = new(true)
	cluster.Status.Initialization.InfrastructureProvisioned = new(true)

	c := newFakeClient(cluster, tcp)

	for range 3 {
		_, paused := reconcilePaused(ctx, t, c, tcp)
		require.NotNil(t, paused)
		require.Equal(t, metav1.ConditionTrue, paused.Status)
	}

	got := &controlplanev1.TalosControlPlane{}
	require.NoError(t, c.Get(ctx, util.ObjectKey(tcp), got))
	require.Empty(t, got.Finalizers, "a paused control plane must not be touched")

	live := &clusterv1.Cluster{}
	require.NoError(t, c.Get(ctx, util.ObjectKey(cluster), live))
	live.Spec.Paused = new(false)
	require.NoError(t, c.Update(ctx, live))

	// The first pass records that the pause is over, the second one does the work.
	_, paused := reconcilePaused(ctx, t, c, tcp)
	require.NotNil(t, paused)
	require.Equal(t, metav1.ConditionFalse, paused.Status)

	_, _ = reconcilePaused(ctx, t, c, tcp)

	require.NoError(t, c.Get(ctx, util.ObjectKey(tcp), got))
	require.Contains(t, got.Finalizers, controlplanev1.TalosControlPlaneFinalizer)
	require.Equal(t, metav1.ConditionFalse, conditions.Get(got, clusterv1.PausedCondition).Status)
}
