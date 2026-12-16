// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/component-base/featuregate/testing"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/pkg/features"
)

func taintedControlPlane(taints ...clusterv1.MachineTaint) *TalosControlPlane {
	return &TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Spec: TalosControlPlaneSpec{
			Version: "v1.35.0",
			MachineTemplate: TalosControlPlaneMachineTemplate{
				Spec: TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Name:     "cp-template",
						Kind:     "TinkerbellMachineTemplate",
						APIGroup: "infrastructure.cluster.x-k8s.io",
					},
					Taints: taints,
				},
			},
			ControlPlaneConfig: ControlPlaneConfig{ControlPlaneConfig: cabptControlPlaneConfig("controlplane", nil)},
		},
	}
}

func taintedTemplate(taints ...clusterv1.MachineTaint) *TalosControlPlaneTemplate {
	tcpt := &TalosControlPlaneTemplate{ObjectMeta: metav1.ObjectMeta{Name: "tcpt", Namespace: "default"}}
	tcpt.Spec.Template.Spec.ControlPlaneConfig = ControlPlaneConfig{ControlPlaneConfig: cabptControlPlaneConfig("controlplane", nil)}
	tcpt.Spec.Template.Spec.MachineTemplate.Spec.Taints = taints

	return tcpt
}

func taint(key string) clusterv1.MachineTaint {
	return clusterv1.MachineTaint{Key: key, Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationAlways}
}

// The keys Cluster API, the node lifecycle controller, the kubelet and cloud controller managers
// keep for themselves are refused, as Cluster API refuses them on a Machine: a control plane that
// admitted one could never write it to its Machines.
func TestMachineTemplateTaintKeys(t *testing.T) {
	for _, tc := range []struct {
		key     string
		refused string
	}{
		{key: "example.com/dedicated"},
		{key: "dedicated"},
		{key: "node-role.kubernetes.io/control-plane"},
		{key: "node.kubernetes.io/out-of-service"},
		{key: "node.cluster.x-k8s.io/uninitialized", refused: "taint key is not allowed"},
		{key: "node.cluster.x-k8s.io/outdated-revision", refused: "taint key is not allowed"},
		{key: "node.kubernetes.io/not-ready", refused: "must not have the prefix node.kubernetes.io/"},
		{key: "node.cloudprovider.kubernetes.io/uninitialized", refused: "must not have the prefix node.cloudprovider.kubernetes.io/"},
		{key: "node-role.kubernetes.io/master", refused: "deprecated"},
		{key: "not a key", refused: "spec.machineTemplate.spec.taints[0].key"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			tcp := taintedControlPlane(taint(tc.key))
			_, err := tcp.ValidateCreate(context.Background(), tcp)

			tcpt := taintedTemplate(taint(tc.key))
			_, templateErr := tcpt.ValidateCreate(context.Background(), tcpt)

			if tc.refused == "" {
				require.NoError(t, err)
				require.NoError(t, templateErr)

				return
			}

			require.ErrorContains(t, err, tc.refused)
			require.ErrorContains(t, err, "spec.machineTemplate.spec.taints[0].key")
			require.ErrorContains(t, templateErr, "spec.template.spec.machineTemplate.spec.taints[0].key")
		})
	}
}

// With taint propagation turned off Cluster API refuses taints on a Machine, so they are refused
// here, where the mistake is made.
func TestMachineTemplateTaintsNeedTheirFeatureGate(t *testing.T) {
	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.MachineTaintPropagation, false)

	tcp := taintedControlPlane(taint("example.com/dedicated"))
	_, err := tcp.ValidateCreate(context.Background(), tcp)
	require.ErrorContains(t, err, "MachineTaintPropagation")

	tcpt := taintedTemplate(taint("example.com/dedicated"))
	_, err = tcpt.ValidateCreate(context.Background(), tcpt)
	require.ErrorContains(t, err, "MachineTaintPropagation")

	without := taintedControlPlane()
	_, err = without.ValidateCreate(context.Background(), without)
	require.NoError(t, err)
}

// An update is held to the rules only when it changes the taints: a control plane that was
// admitted with them stays writable, by its controller above all, whatever is decided later.
func TestMachineTemplateTaintsAreValidatedWhenAnUpdateChangesThem(t *testing.T) {
	stored := taintedControlPlane(taint("example.com/dedicated"))

	utilfeature.SetFeatureGateDuringTest(t, features.Gates, features.MachineTaintPropagation, false)

	relabelled := stored.DeepCopy()
	relabelled.Labels = map[string]string{"a": "b"}
	_, err := relabelled.ValidateUpdate(context.Background(), stored, relabelled)
	require.NoError(t, err)

	retainted := stored.DeepCopy()
	retainted.Spec.MachineTemplate.Spec.Taints = append(retainted.Spec.MachineTemplate.Spec.Taints, taint("example.com/more"))
	_, err = retainted.ValidateUpdate(context.Background(), stored, retainted)
	require.ErrorContains(t, err, "MachineTaintPropagation")

	cleared := stored.DeepCopy()
	cleared.Spec.MachineTemplate.Spec.Taints = nil
	_, err = cleared.ValidateUpdate(context.Background(), stored, cleared)
	require.NoError(t, err)
}

func TestAnUpdateCannotBringInAReservedTaint(t *testing.T) {
	stored := taintedControlPlane()

	updated := stored.DeepCopy()
	updated.Spec.MachineTemplate.Spec.Taints = []clusterv1.MachineTaint{taint("node.kubernetes.io/unreachable")}
	_, err := updated.ValidateUpdate(context.Background(), stored, updated)
	require.ErrorContains(t, err, "must not have the prefix node.kubernetes.io/")
}
