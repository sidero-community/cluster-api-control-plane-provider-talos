// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package integration_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	controlplanev1alpha3 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1alpha3"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// topologyFieldManager is the field manager Cluster API's topology controller applies a control
// plane with.
const topologyFieldManager = "capi-topology"

// applyControlPlane applies what a Cluster with a managed topology applies to its control plane,
// cut down to the version and the taints, in the API version given.
func applyControlPlane(ctx context.Context, c client.Client, apiVersion string, key client.ObjectKey, taints ...clusterv1.MachineTaint) error {
	intent := &unstructured.Unstructured{}
	intent.SetAPIVersion(apiVersion)
	intent.SetKind("TalosControlPlane")
	intent.SetNamespace(key.Namespace)
	intent.SetName(key.Name)

	if err := unstructured.SetNestedField(intent.Object, "v1.35.0", "spec", "version"); err != nil {
		return err
	}

	if len(taints) > 0 {
		list := make([]any, 0, len(taints))

		for _, taint := range taints {
			item, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&taint)
			if err != nil {
				return err
			}

			list = append(list, item)
		}

		if err := unstructured.SetNestedSlice(intent.Object, list, "spec", "machineTemplate", "spec", "taints"); err != nil {
			return err
		}
	}

	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(intent), client.FieldOwner(topologyFieldManager), client.ForceOwnership)
}

// TestTaintsSetByServerSideApplyAreTakenAwayAgain pins why the taints of the machine template
// live in v1beta1 as well as in v1beta2. A control plane that was there before the provider
// served v1beta2 has field managers that wrote it through v1beta1. To take a field away, the API
// server converts the object to every API version a field manager has written through, and back.
// While v1beta1 had no place for the taints they made that trip in the conversion-data
// annotation, the annotation of the object as it was before, and so they came back: a Cluster with
// a managed topology could set taints and never take them away. It needs envtest's binaries
// (KUBEBUILDER_ASSETS), and is skipped without them.
func TestTaintsSetByServerSideApplyAreTakenAwayAgain(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run server-side apply against an API server")
	}

	ctx := t.Context()

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, controlplanev1alpha3.AddToScheme(scheme))
	require.NoError(t, controlplanev1beta1.AddToScheme(scheme))
	require.NoError(t, controlplanev1.AddToScheme(scheme))

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		// The scheme is how envtest knows which CRDs convert through a webhook.
		CRDInstallOptions: envtest.CRDInstallOptions{Scheme: scheme},
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			Paths: []string{filepath.Join("..", "..", "config", "webhook", "manifests.yaml")},
		},
	}

	cfg, err := env.Start()
	require.NoError(t, err)

	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Logf("stopping envtest: %v", err)
		}
	})

	webhooks, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    env.WebhookInstallOptions.LocalServingHost,
			Port:    env.WebhookInstallOptions.LocalServingPort,
			CertDir: env.WebhookInstallOptions.LocalServingCertDir,
		}),
	})
	require.NoError(t, err)
	require.NoError(t, (&controlplanev1.TalosControlPlane{}).SetupWebhookWithManager(webhooks))
	require.NoError(t, (&controlplanev1.TalosControlPlaneTemplate{}).SetupWebhookWithManager(webhooks))

	go func() {
		if err := webhooks.Start(ctx); err != nil {
			t.Errorf("running the webhooks: %v", err)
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

	dedicated := clusterv1.MachineTaint{
		Key: "example.com/dedicated", Value: "control-plane", Effect: corev1.TaintEffectNoSchedule,
		Propagation: clusterv1.MachineTaintPropagationAlways,
	}

	for _, applyVersion := range []string{controlplanev1.GroupVersion.String(), controlplanev1beta1.GroupVersion.String()} {
		t.Run("applied as "+applyVersion, func(t *testing.T) {
			// The controller of a release that knew v1beta1 only wrote the object the same way.
			controlPlane := &controlplanev1beta1.TalosControlPlane{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "written-through-v1beta1-", Namespace: metav1.NamespaceDefault},
				Spec: controlplanev1beta1.TalosControlPlaneSpec{
					Replicas: new(int32(1)),
					Version:  "v1.35.0",
					MachineTemplate: controlplanev1beta1.TalosControlPlaneMachineTemplate{
						Spec: controlplanev1beta1.TalosControlPlaneMachineTemplateSpec{
							InfrastructureRef: clusterv1.ContractVersionedObjectReference{
								APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TinkerbellMachineTemplate", Name: "control-plane",
							},
						},
					},
					ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{ControlPlaneConfig: cabptv1beta1.TalosConfigSpec{GenerateType: "controlplane"}},
				},
			}
			require.NoError(t, c.Create(ctx, controlPlane))

			key := client.ObjectKeyFromObject(controlPlane)

			require.NoError(t, applyControlPlane(ctx, c, applyVersion, key, dedicated))

			// Read in both versions: each has to show the taints, and neither may differ from the other.
			hub := &controlplanev1.TalosControlPlane{}
			require.NoError(t, c.Get(ctx, key, hub))
			require.Equal(t, []clusterv1.MachineTaint{dedicated}, hub.Spec.MachineTemplate.Spec.Taints)

			spoke := &controlplanev1beta1.TalosControlPlane{}
			require.NoError(t, c.Get(ctx, key, spoke))
			require.Equal(t, []clusterv1.MachineTaint{dedicated}, spoke.Spec.MachineTemplate.Spec.Taints)

			// The topology no longer has taints.
			require.NoError(t, applyControlPlane(ctx, c, applyVersion, key))

			require.NoError(t, c.Get(ctx, key, hub))
			assert.Empty(t, hub.Spec.MachineTemplate.Spec.Taints, "taints nobody asks for any more must go")
			assert.Equal(t, "v1.35.0", hub.Spec.Version)
			assert.Equal(t, "TinkerbellMachineTemplate", hub.Spec.MachineTemplate.Spec.InfrastructureRef.Kind,
				"what other field managers own stays")

			require.NoError(t, c.Get(ctx, key, spoke))
			assert.Empty(t, spoke.Spec.MachineTemplate.Spec.Taints)
		})
	}
}
