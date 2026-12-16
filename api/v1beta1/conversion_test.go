// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta1

import (
	"encoding/json"
	"strconv"
	"testing"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/apitesting/fuzzer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtimeserializer "k8s.io/apimachinery/pkg/runtime/serializer"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	"sigs.k8s.io/controller-runtime/pkg/conversion"
	"sigs.k8s.io/randfill"

	controlplanev1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

var (
	_ conversion.Convertible = &TalosControlPlane{}
	_ conversion.Convertible = &TalosControlPlaneList{}
	_ conversion.Convertible = &TalosControlPlaneTemplate{}
	_ conversion.Convertible = &TalosControlPlaneTemplateList{}
)

// Nothing is lost in either direction: an object written as v1beta1 and stored as v1beta2 reads
// back as it was written, and so does one written as v1beta2 and read as v1beta1.
func TestFuzzyConversion(t *testing.T) {
	t.Run("for TalosControlPlane", utilconversion.FuzzTestFunc(utilconversion.FuzzTestFuncInput{
		Hub:         &controlplanev1beta2.TalosControlPlane{},
		Spoke:       &TalosControlPlane{},
		FuzzerFuncs: []fuzzer.FuzzerFuncs{patchFuzzFuncs},
	}))

	t.Run("for TalosControlPlaneTemplate", utilconversion.FuzzTestFunc(utilconversion.FuzzTestFuncInput{
		Hub:         &controlplanev1beta2.TalosControlPlaneTemplate{},
		Spoke:       &TalosControlPlaneTemplate{},
		FuzzerFuncs: []fuzzer.FuzzerFuncs{patchFuzzFuncs},
	}))
}

// Patch values are raw JSON, so they have to be valid JSON to survive a round trip.
func patchFuzzFuncs(_ runtimeserializer.CodecFactory) []any {
	return []any{
		func(in *cabptv1.ConfigPatches, c randfill.Continue) {
			c.FillNoCustom(in)

			in.Value = apiextensionsv1.JSON{Raw: []byte(strconv.Quote(c.String(0)))}
		},
	}
}

func roundTrip(t *testing.T, hub *controlplanev1beta2.TalosControlPlane) *controlplanev1beta2.TalosControlPlane {
	t.Helper()

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))

	restored := &controlplanev1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(restored))

	return restored
}

// v1beta1 has status.version and no status.versions: the breakdown by version only survives a
// reader that writes the object back as v1beta1 through the stash.
func TestTalosControlPlaneRoundTripPreservesVersions(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Status: controlplanev1beta2.TalosControlPlaneStatus{
			Versions: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 2}, {Version: "v1.35.0", Replicas: 1}},
			Version:  new("v1.34.0"), //nolint:staticcheck // the deprecated field has to survive the round trip too.
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))
	require.Equal(t, new("v1.34.0"), spoke.Status.Version, "v1beta1 reports the oldest version, as it always did")

	restored := roundTrip(t, hub)
	require.Equal(t, hub.Status.Versions, restored.Status.Versions)
	require.Equal(t, hub.Status.Version, restored.Status.Version) //nolint:staticcheck // the deprecated field has to survive the round trip too.
}

// The hub tells a counter that is zero from one that was never set, and v1beta1 cannot.
func TestTalosControlPlaneRoundTripKeepsZeroAndUnsetReplicasApart(t *testing.T) {
	for name, status := range map[string]controlplanev1beta2.TalosControlPlaneStatus{
		"never set":  {},
		"zero":       {Replicas: new(int32(0)), ReadyReplicas: new(int32(0))},
		"counted":    {Replicas: new(int32(3)), ReadyReplicas: new(int32(2))},
		"none ready": {Replicas: new(int32(3)), ReadyReplicas: new(int32(0))},
	} {
		t.Run(name, func(t *testing.T) {
			hub := &controlplanev1beta2.TalosControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"}, Status: status}

			restored := roundTrip(t, hub)
			require.Equal(t, status.Replicas, restored.Status.Replicas)
			require.Equal(t, status.ReadyReplicas, restored.Status.ReadyReplicas)
		})
	}
}

// An object stored while v1beta1 was the storage version has counters and no stash. A count of
// zero was never written down in that version, so it reads as not reported until the controller
// reports again.
func TestTalosControlPlaneConvertToCarriesTheReplicaCounters(t *testing.T) {
	spoke := &TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Status:     TalosControlPlaneStatus{Replicas: 3, ReadyReplicas: 0, AvailableReplicas: new(int32(2))},
	}

	hub := &controlplanev1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(hub))
	require.Equal(t, new(int32(3)), hub.Status.Replicas)
	require.Nil(t, hub.Status.ReadyReplicas)
	require.Equal(t, new(int32(2)), hub.Status.AvailableReplicas)
	require.Empty(t, hub.Status.Versions)
}

// The stash is what a v1beta1 reader hands back; it must not outlive the conversion that reads it.
func TestConversionLeavesNoStashOnTheHub(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default", Labels: map[string]string{"a": "b"}},
		Spec:       controlplanev1beta2.TalosControlPlaneSpec{Version: "v1.35.0", Replicas: new(int32(3))},
		Status:     controlplanev1beta2.TalosControlPlaneStatus{Versions: []clusterv1.StatusVersion{{Version: "v1.35.0", Replicas: 3}}},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))
	require.Contains(t, spoke.Annotations, utilconversion.DataAnnotation)
	require.Equal(t, "v1.35.0", spoke.Spec.Version)

	back := &controlplanev1beta2.TalosControlPlane{}
	require.NoError(t, spoke.ConvertTo(back))
	require.Empty(t, back.Annotations)
	require.Equal(t, hub.Labels, back.Labels)
	require.Equal(t, hub.Spec, back.Spec)
	require.Equal(t, hub.Status, back.Status)
}

// Every reader of v1beta1 gets the stash, so it holds what ConvertTo restores and no more: not a
// second copy of the machine configuration.
func TestStashHoldsOnlyWhatIsRestored(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Spec: controlplanev1beta2.TalosControlPlaneSpec{
			Version: "v1.35.0",
			ControlPlaneConfig: controlplanev1beta2.ControlPlaneConfig{ControlPlaneConfig: cabptv1.TalosConfigSpec{
				GenerateType:     "controlplane",
				StrategicPatches: []string{"machine:\n  install:\n    disk: /dev/only-in-the-spec"},
			}},
		},
		Status: controlplanev1beta2.TalosControlPlaneStatus{
			Replicas:      new(int32(3)),
			ReadyReplicas: new(int32(0)),
			Versions:      []clusterv1.StatusVersion{{Version: "v1.35.0", Replicas: 3}},
			Selector:      "only-in-the-status",
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))

	stash := spoke.Annotations[utilconversion.DataAnnotation]
	require.NotEmpty(t, stash)
	require.NotContains(t, stash, "only-in-the-spec")
	require.NotContains(t, stash, "only-in-the-status")

	var stashed struct {
		Status map[string]json.RawMessage `json:"status"`
	}

	require.NoError(t, json.Unmarshal([]byte(stash), &stashed))
	require.Len(t, stashed.Status, 3)
	require.JSONEq(t, "3", string(stashed.Status["replicas"]))
	require.JSONEq(t, "0", string(stashed.Status["readyReplicas"]))
	require.JSONEq(t, `[{"version":"v1.35.0","replicas":3}]`, string(stashed.Status["versions"]))

	restored := roundTrip(t, hub)
	require.Equal(t, hub.Spec, restored.Spec)
	require.Equal(t, hub.Status, restored.Status)
}

// A template without taints has the same fields in both versions, so nothing is stashed for it.
func TestTemplateConversionStashesNothing(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tcpt", Namespace: "default"},
		Spec: controlplanev1beta2.TalosControlPlaneTemplateSpec{Template: controlplanev1beta2.TalosControlPlaneTemplateResource{
			Spec: controlplanev1beta2.TalosControlPlaneTemplateResourceSpec{
				ControlPlaneConfig: controlplanev1beta2.ControlPlaneConfig{
					ControlPlaneConfig: cabptv1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14"},
				},
			},
		}},
	}

	spoke := &TalosControlPlaneTemplate{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))
	require.Empty(t, spoke.Annotations)
	require.Equal(t, "v1.14", spoke.Spec.Template.Spec.ControlPlaneConfig.ControlPlaneConfig.TalosVersion)

	back := &controlplanev1beta2.TalosControlPlaneTemplate{}
	require.NoError(t, spoke.ConvertTo(back))
	require.Equal(t, hub, back)
}

func someTaints() []clusterv1.MachineTaint {
	return []clusterv1.MachineTaint{
		{Key: "example.com/dedicated", Value: "control-plane", Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationAlways},
		{Key: "example.com/warming-up", Effect: corev1.TaintEffectNoExecute, Propagation: clusterv1.MachineTaintPropagationOnInitialization},
	}
}

// v1beta1 has no machineTemplate.spec.taints: they survive a reader that writes the object back as
// v1beta1 through the stash, and the stash holds nothing else of the spec.
func TestTalosControlPlaneRoundTripPreservesTaints(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"},
		Spec: controlplanev1beta2.TalosControlPlaneSpec{
			Version: "v1.35.0",
			MachineTemplate: controlplanev1beta2.TalosControlPlaneMachineTemplate{
				ObjectMeta: clusterv1.ObjectMeta{Labels: map[string]string{"only-in-the-spec": "true"}},
				Spec:       controlplanev1beta2.TalosControlPlaneMachineTemplateSpec{Taints: someTaints()},
			},
		},
	}

	spoke := &TalosControlPlane{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))

	stash := spoke.Annotations[utilconversion.DataAnnotation]
	require.Contains(t, stash, "example.com/dedicated")
	require.NotContains(t, stash, "only-in-the-spec")

	restored := roundTrip(t, hub)
	require.Equal(t, hub.Spec, restored.Spec)
	require.Empty(t, restored.Annotations)
}

// A template stashes its taints, the one thing v1beta1 has no place for, and only when it has some.
func TestTemplateRoundTripPreservesTaints(t *testing.T) {
	hub := &controlplanev1beta2.TalosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "tcpt", Namespace: "default"},
		Spec: controlplanev1beta2.TalosControlPlaneTemplateSpec{Template: controlplanev1beta2.TalosControlPlaneTemplateResource{
			Spec: controlplanev1beta2.TalosControlPlaneTemplateResourceSpec{
				MachineTemplate: controlplanev1beta2.TalosControlPlaneTemplateMachineTemplate{
					Spec: controlplanev1beta2.TalosControlPlaneTemplateMachineTemplateSpec{Taints: someTaints()},
				},
				ControlPlaneConfig: controlplanev1beta2.ControlPlaneConfig{
					ControlPlaneConfig: cabptv1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "only-in-the-spec"},
				},
			},
		}},
	}

	spoke := &TalosControlPlaneTemplate{}
	require.NoError(t, spoke.ConvertFrom(hub.DeepCopy()))

	stash := spoke.Annotations[utilconversion.DataAnnotation]
	require.Contains(t, stash, "example.com/dedicated")
	require.NotContains(t, stash, "only-in-the-spec")

	back := &controlplanev1beta2.TalosControlPlaneTemplate{}
	require.NoError(t, spoke.ConvertTo(back))
	require.Equal(t, hub.Spec, back.Spec)
	require.Empty(t, back.Annotations)
}
