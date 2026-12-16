// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1alpha3

import (
	"testing"
	"time"

	cabptv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	cabptv1beta2 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	"sigs.k8s.io/randfill"

	cpv1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// The bootstrap provider's machine configuration spec is embedded in this provider's CRD: the
// v1alpha3 API embeds the bootstrap provider's v1alpha3 shape and the hub embeds its v1beta2
// shape, bridged by the bootstrap provider's own conversions.
//
// The hub's shape has fields v1alpha3 has no place for, so a field added to it and forgotten in
// TalosControlPlane.ConvertTo would be dropped silently rather than failing to compile. These
// tests fuzz every field instead of asserting on a fixed example so that such a field is caught
// when it appears rather than after it has already lost someone's configuration. The fields named
// in TestTalosConfigSpecRoundTripsFromV1Beta2 are the known exceptions: they cannot survive the
// spec-level round trip and are covered by the object-level test below, which exercises the
// conversion-data annotation that carries them.
const conversionFuzzIterations = 200

func TestTalosConfigSpecRoundTripsFromV1Alpha3(t *testing.T) {
	t.Parallel()

	filler := randfill.New().NilChance(0.2).NumElements(0, 3)

	for range conversionFuzzIterations {
		var start cabptv1alpha3.TalosConfigSpec

		filler.Fill(&start)

		var hub cabptv1beta2.TalosConfigSpec

		require.NoError(t, Convert_v1alpha3_TalosConfigSpec_To_v1beta2_TalosConfigSpec(&start, &hub, nil))

		var back cabptv1alpha3.TalosConfigSpec

		require.NoError(t, Convert_v1beta2_TalosConfigSpec_To_v1alpha3_TalosConfigSpec(&hub, &back, nil))

		require.Equal(t, start, back)
	}
}

// Starting from the hub is the direction that catches a field of the hub alone: converting down
// to v1alpha3 and back would quietly lose it.
func TestTalosConfigSpecRoundTripsFromV1Beta2(t *testing.T) {
	t.Parallel()

	filler := randfill.New().NilChance(0.2).NumElements(0, 3)

	for range conversionFuzzIterations {
		var start cabptv1beta2.TalosConfigSpec

		filler.Fill(&start)

		// v1alpha3 has none of these; TalosControlPlane.ConvertTo restores them, see below.
		start.ImageFactory = nil
		start.RestrictJoin = false
		start.ResetOnDelete = false

		var spoke cabptv1alpha3.TalosConfigSpec

		require.NoError(t, Convert_v1beta2_TalosConfigSpec_To_v1alpha3_TalosConfigSpec(&start, &spoke, nil))

		var back cabptv1beta2.TalosConfigSpec

		require.NoError(t, Convert_v1alpha3_TalosConfigSpec_To_v1beta2_TalosConfigSpec(&spoke, &back, nil))

		require.Equal(t, start, back)
	}
}

// imageFactory, restrictJoin and resetOnDelete exist only in the hub's embedded spec. A
// TalosControlPlane converted down to v1alpha3 and back must carry them through the
// conversion-data annotation.
func TestTalosControlPlaneRoundTripPreservesHubOnlyConfigFields(t *testing.T) {
	t.Parallel()

	block := func(ext string) *cabptv1beta2.ImageFactorySpec {
		return &cabptv1beta2.ImageFactorySpec{
			Extensions:      []string{ext},
			ExtraKernelArgs: []string{"talos.logging.kernel=udp://10.0.0.5:514/"},
			Overlay:         &cabptv1beta2.ImageFactoryOverlay{Name: "rpi_generic", Image: "ghcr.io/siderolabs/sbc-raspberrypi"},
			Bootloader:      "sd-boot",
		}
	}

	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "cp", Namespace: "default"},
		Spec: cpv1beta2.TalosControlPlaneSpec{
			Version: "v1.34.0",
			ControlPlaneConfig: cpv1beta2.ControlPlaneConfig{
				ControlPlaneConfig: cabptv1beta2.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14", ImageFactory: block("siderolabs/intel-ucode"), RestrictJoin: true, ResetOnDelete: true},
			},
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub))
	require.Contains(t, spoke.Annotations, utilconversion.DataAnnotation, "hub data must be stashed for the way back")
	require.Nil(t, spoke.Spec.ControlPlaneConfig.ControlPlaneConfig.ConfigPatches)

	restored := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))

	require.Equal(t, hub.Spec.ControlPlaneConfig.ControlPlaneConfig.ImageFactory, restored.Spec.ControlPlaneConfig.ControlPlaneConfig.ImageFactory)
	require.True(t, restored.Spec.ControlPlaneConfig.ControlPlaneConfig.RestrictJoin)
	require.True(t, restored.Spec.ControlPlaneConfig.ControlPlaneConfig.ResetOnDelete)
}

// v1alpha3 still carries `init`; the hub does not, so it is dropped on the way up and restored
// from the stash on the way back down.
func TestInitConfigDoesNotReachTheHub(t *testing.T) {
	t.Parallel()

	spoke := &TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "cp", Namespace: "default"},
		Spec: TalosControlPlaneSpec{
			ControlPlaneConfig: ControlPlaneConfig{
				InitConfig:         cabptv1alpha3.TalosConfigSpec{GenerateType: "init"},
				ControlPlaneConfig: cabptv1alpha3.TalosConfigSpec{GenerateType: "controlplane"},
			},
		},
	}

	hub := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(hub))
	require.Equal(t, "controlplane", hub.Spec.ControlPlaneConfig.ControlPlaneConfig.GenerateType)

	back := &TalosControlPlane{}
	require.NoError(t, back.ConvertFrom(hub))
	require.Empty(t, back.Spec.ControlPlaneConfig.InitConfig.GenerateType, "nothing restores init from a hub object that never had it")
}

// Every legacy status field a v1alpha3 client reads is derived from the v1beta2 status.
func TestControlPlaneStatusConvertFromDerivesTheLegacyFields(t *testing.T) {
	t.Parallel()

	transition := metav1.NewTime(time.Date(2026, 9, 16, 12, 0, 0, 0, time.UTC))
	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "cp", Namespace: "default"},
		Status: cpv1beta2.TalosControlPlaneStatus{
			Initialization:   cpv1beta2.TalosControlPlaneInitializationStatus{ControlPlaneInitialized: new(true)},
			Replicas:         ptr.To[int32](3),
			ReadyReplicas:    ptr.To[int32](2),
			UpToDateReplicas: ptr.To[int32](1),
			Conditions: []metav1.Condition{{
				Type: "Available", Status: metav1.ConditionTrue, Reason: "Available", LastTransitionTime: transition,
			}},
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub))

	require.True(t, spoke.Status.Initialized)
	require.True(t, spoke.Status.Ready)
	require.EqualValues(t, 1, spoke.Status.UnavailableReplicas)
	require.Nil(t, spoke.Status.FailureReason)
	require.Equal(t, Conditions{{Type: "Available", Status: corev1.ConditionTrue, Reason: "Available", LastTransitionTime: transition}}, spoke.Status.Conditions)
}

// spec.remediation and status.lastRemediation exist only in the hub: they ride the conversion-data
// annotation through v1alpha3 and back.
func TestTalosControlPlaneRoundTripPreservesRemediation(t *testing.T) {
	t.Parallel()

	remediated := metav1.NewTime(time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC))
	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "cp", Namespace: "default"},
		Spec: cpv1beta2.TalosControlPlaneSpec{
			Version: "v1.34.0",
			ControlPlaneConfig: cpv1beta2.ControlPlaneConfig{
				ControlPlaneConfig: cabptv1beta2.TalosConfigSpec{GenerateType: "controlplane"},
			},
			Remediation: cpv1beta2.TalosControlPlaneRemediationSpec{
				MaxRetry:                ptr.To[int32](5),
				RetryPeriodSeconds:      ptr.To[int32](60),
				MinHealthyPeriodSeconds: ptr.To[int32](7200),
			},
		},
		Status: cpv1beta2.TalosControlPlaneStatus{
			LastRemediation: cpv1beta2.LastRemediationStatus{Machine: "cp-2", Time: remediated, RetryCount: ptr.To[int32](1)},
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub))

	restored := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))

	require.Equal(t, hub.Spec.Remediation, restored.Spec.Remediation)
	require.Equal(t, hub.Status.LastRemediation.Machine, restored.Status.LastRemediation.Machine)
	require.Equal(t, hub.Status.LastRemediation.RetryCount, restored.Status.LastRemediation.RetryCount)
	require.True(t, hub.Status.LastRemediation.Time.Equal(&restored.Status.LastRemediation.Time), "time %s should round-trip", restored.Status.LastRemediation.Time)
}

// status.bootstrappedMachine exists only in the hub: it rides the conversion-data annotation
// through v1alpha3, as the remediation fields do.
func TestTalosControlPlaneRoundTripPreservesBootstrappedMachine(t *testing.T) {
	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Status:     cpv1beta2.TalosControlPlaneStatus{Bootstrapped: true, BootstrappedMachine: "cp-1"},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub))
	require.True(t, spoke.Status.Bootstrapped)

	restored := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))
	require.True(t, restored.Status.Bootstrapped)
	require.Equal(t, "cp-1", restored.Status.BootstrappedMachine)
}

// v1alpha3 has no status.versions and no status.version; both only survive through the stash.
func TestTalosControlPlaneRoundTripPreservesVersions(t *testing.T) {
	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Status: cpv1beta2.TalosControlPlaneStatus{
			Versions: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 2}, {Version: "v1.35.0", Replicas: 1}},
			Version:  new("v1.34.0"), //nolint:staticcheck // the deprecated field has to survive the round trip too.
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub))

	restored := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))
	require.Equal(t, hub.Status.Versions, restored.Status.Versions)
	require.Equal(t, hub.Status.Version, restored.Status.Version) //nolint:staticcheck // the deprecated field has to survive the round trip too.
}

// The hub tells a counter that is zero from one that was never set, and v1alpha3 cannot.
func TestTalosControlPlaneRoundTripKeepsZeroAndUnsetReplicasApart(t *testing.T) {
	for name, status := range map[string]cpv1beta2.TalosControlPlaneStatus{
		"never set":  {},
		"zero":       {Replicas: new(int32(0)), ReadyReplicas: new(int32(0))},
		"counted":    {Replicas: new(int32(3)), ReadyReplicas: new(int32(2))},
		"none ready": {Replicas: new(int32(3)), ReadyReplicas: new(int32(0))},
	} {
		t.Run(name, func(t *testing.T) {
			hub := &cpv1beta2.TalosControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"}, Status: status}

			spoke := &TalosControlPlane{}
			require.NoError(t, spoke.ConvertFrom(hub))

			restored := &cpv1beta2.TalosControlPlane{}
			require.NoError(t, spoke.ConvertTo(restored))
			require.Equal(t, status.Replicas, restored.Status.Replicas)
			require.Equal(t, status.ReadyReplicas, restored.Status.ReadyReplicas)
		})
	}
}

// An object that only ever existed as v1alpha3 has counters and no stash.
func TestControlPlaneStatusConvertToCarriesTheReplicaCounters(t *testing.T) {
	spoke := &TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Status:     TalosControlPlaneStatus{Replicas: 3, ReadyReplicas: 2},
	}

	hub := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(hub))
	require.Equal(t, new(int32(3)), hub.Status.Replicas)
	require.Equal(t, new(int32(2)), hub.Status.ReadyReplicas)
}

// v1alpha3 has no machine template, so the taints of one come back from the stash.
func TestTalosControlPlaneRoundTripPreservesTaints(t *testing.T) {
	t.Parallel()

	hub := &cpv1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "cp", Namespace: "default"},
		Spec: cpv1beta2.TalosControlPlaneSpec{
			Version: "v1.34.0",
			MachineTemplate: cpv1beta2.TalosControlPlaneMachineTemplate{
				Spec: cpv1beta2.TalosControlPlaneMachineTemplateSpec{
					Taints: []clusterv1.MachineTaint{
						{Key: "example.com/dedicated", Value: "control-plane", Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationAlways},
					},
				},
			},
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))

	restored := &cpv1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))
	require.Equal(t, hub.Spec.MachineTemplate.Spec.Taints, restored.Spec.MachineTemplate.Spec.Taints)
}
