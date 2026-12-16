// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta2_test

import (
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	cabptv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	controlplanev1alpha3 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1alpha3"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	controlplanev1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

const (
	controlPlaneCRD = "taloscontrolplanes.controlplane.cluster.x-k8s.io"
	templateCRD     = "taloscontrolplanetemplates.controlplane.cluster.x-k8s.io"

	infraGroup = "infrastructure.cluster.x-k8s.io"
	infraKind  = "TinkerbellMachineTemplate"
)

// servedVersions starts an API server with the provider's CRDs as they are generated, and the
// provider's webhooks behind them: conversion between the versions, defaulting and validation. It
// needs envtest's binaries (KUBEBUILDER_ASSETS), and the test is skipped without them.
func servedVersions(t *testing.T) client.Client {
	t.Helper()

	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run the API versions against an API server")
	}

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, apiextensionsv1.AddToScheme(scheme))
	require.NoError(t, controlplanev1alpha3.AddToScheme(scheme))
	require.NoError(t, controlplanev1beta1.AddToScheme(scheme))
	require.NoError(t, controlplanev1beta2.AddToScheme(scheme))

	// v1alpha3 names the infrastructure template with its API version, which the hub leaves to
	// the contract labels of the template's CRD. The manager looks it up there; one answer does
	// for this test.
	controlplanev1alpha3.SetAPIVersionGetter(func(gk schema.GroupKind) (string, error) {
		return gk.Group + "/v1beta1", nil
	})

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{crdDir},
		ErrorIfCRDPathMissing: true,
		// The scheme is how envtest knows which CRDs convert through a webhook.
		CRDInstallOptions:     envtest.CRDInstallOptions{Scheme: scheme},
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{"../../config/webhook/manifests.yaml"}},
	}

	cfg, err := env.Start()
	require.NoError(t, err)

	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Logf("stopping envtest: %v", err)
		}
	})

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    env.WebhookInstallOptions.LocalServingHost,
			Port:    env.WebhookInstallOptions.LocalServingPort,
			CertDir: env.WebhookInstallOptions.LocalServingCertDir,
		}),
	})
	require.NoError(t, err)
	require.NoError(t, (&controlplanev1beta2.TalosControlPlane{}).SetupWebhookWithManager(mgr))
	require.NoError(t, (&controlplanev1beta2.TalosControlPlaneTemplate{}).SetupWebhookWithManager(mgr))

	go func() {
		if err := mgr.Start(t.Context()); err != nil {
			t.Errorf("running the manager: %v", err)
		}
	}()

	address := net.JoinHostPort(env.WebhookInstallOptions.LocalServingHost, strconv.Itoa(env.WebhookInstallOptions.LocalServingPort))

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if assert.NoError(collect, err) {
			_ = conn.Close()
		}
	}, 30*time.Second, 200*time.Millisecond, "the webhook server did not come up")

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	return c
}

func infrastructureRef() clusterv1.ContractVersionedObjectReference {
	return clusterv1.ContractVersionedObjectReference{APIGroup: infraGroup, Kind: infraKind, Name: "control-plane"}
}

// One object, three names for it: whichever version it is written in, it is stored as v1beta2 and
// reads the same in all of them.
func TestEveryServedVersionReadsWhatAnotherWrote(t *testing.T) {
	c := servedVersions(t)
	ctx := t.Context()

	crd := &apiextensionsv1.CustomResourceDefinition{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: controlPlaneCRD}, crd))
	require.Equal(t, apiextensionsv1.WebhookConverter, crd.Spec.Conversion.Strategy, "the versions are meant to convert through the provider")

	config := cabptv1.TalosConfigSpec{
		GenerateType:  "controlplane",
		TalosVersion:  "v1.14",
		ImageFactory:  &cabptv1.ImageFactorySpec{Extensions: []string{"siderolabs/nvme-cli"}},
		RestrictJoin:  true,
		ResetOnDelete: true,
	}
	// The same machine configuration as v1beta1 spells it.
	configV1beta1 := cabptv1beta1.TalosConfigSpec{
		GenerateType:  "controlplane",
		TalosVersion:  "v1.14",
		ImageFactory:  &cabptv1beta1.ImageFactorySpec{Extensions: []string{"siderolabs/nvme-cli"}},
		RestrictJoin:  true,
		ResetOnDelete: true,
	}

	t.Run("written as v1beta1", func(t *testing.T) {
		written := &controlplanev1beta1.TalosControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "from-v1beta1", Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1beta1.TalosControlPlaneSpec{
				Replicas: new(int32(3)),
				Version:  "v1.35.0",
				MachineTemplate: controlplanev1beta1.TalosControlPlaneMachineTemplate{
					Spec: controlplanev1beta1.TalosControlPlaneMachineTemplateSpec{InfrastructureRef: infrastructureRef()},
				},
				MachineNamingStrategy: &controlplanev1beta1.MachineNamingStrategy{Template: "{{ .cluster.name }}-cp-{{ .random }}"},
				ControlPlaneConfig:    controlplanev1beta1.ControlPlaneConfig{ControlPlaneConfig: configV1beta1},
			},
		}
		require.NoError(t, c.Create(ctx, written))

		hub := &controlplanev1beta2.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), hub))
		require.Equal(t, new(int32(3)), hub.Spec.Replicas)
		require.Equal(t, "v1.35.0", hub.Spec.Version)
		require.Equal(t, infrastructureRef(), hub.Spec.MachineTemplate.Spec.InfrastructureRef)
		require.Equal(t, "{{ .cluster.name }}-cp-{{ .random }}", hub.Spec.MachineNamingStrategy.Template)
		require.Equal(t, config, hub.Spec.ControlPlaneConfig.ControlPlaneConfig)
		require.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)

		// The status is written by the controller, in the hub version. It holds what v1beta1 has no
		// place for: the versions of the machines, and a count of zero that is told from no count.
		hub.Status.Replicas = new(int32(3))
		hub.Status.ReadyReplicas = new(int32(0))
		hub.Status.Versions = []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 2}, {Version: "v1.35.0", Replicas: 1}}
		hub.Status.Version = new("v1.34.0") //nolint:staticcheck // the deprecated field is what v1beta1 readers have.
		hub.Status.Initialization.ControlPlaneInitialized = new(true)
		hub.Status.Conditions = []metav1.Condition{{
			Type: "Available", Status: metav1.ConditionTrue, Reason: "Available", LastTransitionTime: metav1.Now(),
		}}
		require.NoError(t, c.Status().Update(ctx, hub))

		read := &controlplanev1beta1.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), read))
		require.Equal(t, written.Spec.ControlPlaneConfig, read.Spec.ControlPlaneConfig)
		require.Equal(t, int32(3), read.Status.Replicas)
		require.Equal(t, int32(0), read.Status.ReadyReplicas)
		require.Equal(t, new("v1.34.0"), read.Status.Version)
		require.Equal(t, new(true), read.Status.Initialization.ControlPlaneInitialized)
		require.Len(t, read.Status.Conditions, 1)

		// A client of v1beta1 that writes the status back loses none of it.
		read.Status.Selector = "cluster.x-k8s.io/cluster-name=from-v1beta1"
		require.NoError(t, c.Status().Update(ctx, read))

		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), hub))
		require.Equal(t, "cluster.x-k8s.io/cluster-name=from-v1beta1", hub.Status.Selector)
		require.Equal(t, new(int32(0)), hub.Status.ReadyReplicas)
		require.Equal(t, []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 2}, {Version: "v1.35.0", Replicas: 1}}, hub.Status.Versions)
		require.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)

		oldest := &controlplanev1alpha3.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), oldest))
		require.Equal(t, "v1.35.0", oldest.Spec.Version)
		require.Equal(t, infraKind, oldest.Spec.InfrastructureTemplate.Kind)
		require.True(t, oldest.Status.Initialized)
		require.Equal(t, int32(3), oldest.Status.Replicas)

		// A client that still speaks v1alpha3 writes the object back. The fields of the machine
		// configuration that version has no place for come back out of the annotation.
		oldest.Labels = map[string]string{"written-through": "v1alpha3"}
		require.NoError(t, c.Update(ctx, oldest))

		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), hub))
		require.Equal(t, "v1alpha3", hub.Labels["written-through"])
		require.Equal(t, config, hub.Spec.ControlPlaneConfig.ControlPlaneConfig)
		require.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)
	})

	t.Run("written as v1beta2", func(t *testing.T) {
		written := &controlplanev1beta2.TalosControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "from-v1beta2", Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1beta2.TalosControlPlaneSpec{
				Replicas: new(int32(1)),
				Version:  "v1.35.0",
				MachineTemplate: controlplanev1beta2.TalosControlPlaneMachineTemplate{
					Spec: controlplanev1beta2.TalosControlPlaneMachineTemplateSpec{InfrastructureRef: infrastructureRef()},
				},
				ControlPlaneConfig: controlplanev1beta2.ControlPlaneConfig{ControlPlaneConfig: config},
			},
		}
		require.NoError(t, c.Create(ctx, written))

		read := &controlplanev1beta1.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), read))
		require.Equal(t, "v1.35.0", read.Spec.Version)
		require.Equal(t, infrastructureRef(), read.Spec.MachineTemplate.Spec.InfrastructureRef)
		require.Equal(t, configV1beta1, read.Spec.ControlPlaneConfig.ControlPlaneConfig)
	})

	t.Run("written as v1alpha3", func(t *testing.T) {
		written := &controlplanev1alpha3.TalosControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "from-v1alpha3", Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1alpha3.TalosControlPlaneSpec{
				Replicas: new(int32(1)),
				Version:  "v1.35.0",
				InfrastructureTemplate: corev1.ObjectReference{
					APIVersion: infraGroup + "/v1beta1", Kind: infraKind, Name: "control-plane", Namespace: metav1.NamespaceDefault,
				},
				ControlPlaneConfig: controlplanev1alpha3.ControlPlaneConfig{
					ControlPlaneConfig: cabptv1alpha3.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14"},
				},
			},
		}
		require.NoError(t, c.Create(ctx, written))

		for _, read := range []client.Object{&controlplanev1beta1.TalosControlPlane{}, &controlplanev1beta2.TalosControlPlane{}} {
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), read))
		}

		hub := &controlplanev1beta2.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), hub))
		require.Equal(t, infrastructureRef(), hub.Spec.MachineTemplate.Spec.InfrastructureRef)
		require.Equal(t, "controlplane", hub.Spec.ControlPlaneConfig.ControlPlaneConfig.GenerateType)
	})

	t.Run("a list holds all of them in any version", func(t *testing.T) {
		for _, list := range []client.ObjectList{
			&controlplanev1alpha3.TalosControlPlaneList{}, &controlplanev1beta1.TalosControlPlaneList{}, &controlplanev1beta2.TalosControlPlaneList{},
		} {
			require.NoError(t, c.List(ctx, list, client.InNamespace(metav1.NamespaceDefault)))
		}

		list := &controlplanev1beta1.TalosControlPlaneList{}
		require.NoError(t, c.List(ctx, list, client.InNamespace(metav1.NamespaceDefault)))
		require.Len(t, list.Items, 3)
	})

	t.Run("a template reads the same in both of its versions", func(t *testing.T) {
		written := &controlplanev1beta1.TalosControlPlaneTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: "from-v1beta1", Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1beta1.TalosControlPlaneTemplateSpec{Template: controlplanev1beta1.TalosControlPlaneTemplateResource{
				Spec: controlplanev1beta1.TalosControlPlaneTemplateResourceSpec{
					ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{ControlPlaneConfig: configV1beta1},
				},
			}},
		}
		require.NoError(t, c.Create(ctx, written))

		hub := &controlplanev1beta2.TalosControlPlaneTemplate{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), hub))
		require.Equal(t, config, hub.Spec.Template.Spec.ControlPlaneConfig.ControlPlaneConfig)
		require.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)

		read := &controlplanev1beta1.TalosControlPlaneTemplate{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), read))
		require.Equal(t, configV1beta1, read.Spec.Template.Spec.ControlPlaneConfig.ControlPlaneConfig)
		require.NotContains(t, read.Annotations, utilconversion.DataAnnotation)
	})

	t.Run("the stored version is v1beta2", func(t *testing.T) {
		for _, name := range []string{controlPlaneCRD, templateCRD} {
			require.NoError(t, c.Get(ctx, client.ObjectKey{Name: name}, crd))
			require.Equal(t, []string{"v1beta2"}, crd.Status.StoredVersions, name)
		}
	})
}

// The webhooks are registered for v1beta2 alone, and the API server converts what arrives in
// another version before it asks: an older version is no way around them.
func TestAdmissionCoversEveryServedVersion(t *testing.T) {
	c := servedVersions(t)
	ctx := t.Context()

	controlPlane := func(name string) *controlplanev1beta1.TalosControlPlane {
		return &controlplanev1beta1.TalosControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1beta1.TalosControlPlaneSpec{
				Version: "v1.35.0",
				MachineTemplate: controlplanev1beta1.TalosControlPlaneMachineTemplate{
					Spec: controlplanev1beta1.TalosControlPlaneMachineTemplateSpec{InfrastructureRef: infrastructureRef()},
				},
				ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{
					ControlPlaneConfig: cabptv1beta1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14"},
				},
			},
		}
	}

	t.Run("an object written as v1beta1 gets the defaults", func(t *testing.T) {
		written := controlPlane("defaulted")
		require.NoError(t, c.Create(ctx, written))

		read := &controlplanev1beta1.TalosControlPlane{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(written), read))
		require.Equal(t, new(int32(1)), read.Spec.Replicas)
		require.Equal(t, new(controlplanev1beta2.DefaultRemediationMaxRetry), read.Spec.Remediation.MaxRetry)
		require.Equal(t, controlplanev1beta1.RollingUpdateStrategyType, read.Spec.RolloutStrategy.Type)
	})

	t.Run("an invalid object is refused in v1beta1", func(t *testing.T) {
		invalid := controlPlane("invalid")
		invalid.Spec.MachineNamingStrategy = &controlplanev1beta1.MachineNamingStrategy{Template: "always-the-same"}

		require.ErrorContains(t, c.Create(ctx, invalid), "must reference .random")
	})

	t.Run("the infrastructure kind stays immutable through v1beta1", func(t *testing.T) {
		written := controlPlane("immutable")
		require.NoError(t, c.Create(ctx, written))

		written.Spec.MachineTemplate.Spec.InfrastructureRef.Kind = "SomeOtherMachineTemplate"

		require.ErrorContains(t, c.Update(ctx, written), "field is immutable")
	})

	t.Run("a template's spec stays immutable through v1beta1", func(t *testing.T) {
		template := &controlplanev1beta1.TalosControlPlaneTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: "immutable", Namespace: metav1.NamespaceDefault},
			Spec: controlplanev1beta1.TalosControlPlaneTemplateSpec{Template: controlplanev1beta1.TalosControlPlaneTemplateResource{
				Spec: controlplanev1beta1.TalosControlPlaneTemplateResourceSpec{
					ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{
						ControlPlaneConfig: cabptv1beta1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.13"},
					},
				},
			}},
		}
		require.NoError(t, c.Create(ctx, template))

		template.Spec.Template.Spec.ControlPlaneConfig.ControlPlaneConfig.TalosVersion = "v1.14"

		require.ErrorContains(t, c.Update(ctx, template), "field is immutable")
	})
}
