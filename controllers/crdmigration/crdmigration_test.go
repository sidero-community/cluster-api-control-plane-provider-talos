// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package crdmigration_test

import (
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	cabptv1alpha3 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1alpha3"
	cabptv1beta1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/crdmigrator"
	"sigs.k8s.io/cluster-api/util/contract"
	utilconversion "sigs.k8s.io/cluster-api/util/conversion"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/yaml"

	controlplanev1alpha3 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1alpha3"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/controllers/crdmigration"
)

const (
	crdDir           = "../../config/crd/bases"
	rolePath         = "../../config/rbac/role.yaml"
	webhookManifests = "../../config/webhook/manifests.yaml"
)

// providerCRDs reads the CRDs generated from the API types.
func providerCRDs(t *testing.T) []*apiextensionsv1.CustomResourceDefinition {
	t.Helper()

	files, err := filepath.Glob(filepath.Join(crdDir, "*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	crds := make([]*apiextensionsv1.CustomResourceDefinition, 0, len(files))

	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)

		crd := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, yaml.Unmarshal(data, crd))

		crds = append(crds, crd)
	}

	return crds
}

// configByCRDName is Config keyed the way the migrator keys it.
func configByCRDName(t *testing.T) map[string]crdmigrator.ByObjectConfig {
	t.Helper()

	scheme := runtime.NewScheme()
	require.NoError(t, controlplanev1.AddToScheme(scheme))

	byName := map[string]crdmigrator.ByObjectConfig{}

	for obj, cfg := range crdmigration.Config() {
		gvk, err := apiutil.GVKForObject(obj, scheme)
		require.NoError(t, err)

		byName[contract.CalculateCRDName(gvk.Group, gvk.Kind)] = cfg
	}

	return byName
}

// hasStatusSubresource reports whether the storage version of crd has a status subresource.
func hasStatusSubresource(crd *apiextensionsv1.CustomResourceDefinition) bool {
	for _, version := range crd.Spec.Versions {
		if version.Storage {
			return version.Subresources != nil && version.Subresources.Status != nil
		}
	}

	return false
}

// A CRD the migrator is not configured for is never migrated.
func TestConfigCoversEveryCRDOfTheProvider(t *testing.T) {
	crds := providerCRDs(t)
	config := configByCRDName(t)

	require.Len(t, config, len(crds), "Config must name exactly the CRDs in %s", crdDir)

	for _, crd := range crds {
		cfg, ok := config[crd.Name]
		require.True(t, ok, "Config has no entry for %s", crd.Name)
		assert.False(t, cfg.UseCache, "%s must be read live: the manager's cache may not hold every object", crd.Name)
		assert.Equal(t, hasStatusSubresource(crd), cfg.UseStatusForStorageVersionMigration,
			"%s must be rewritten through its status subresource exactly when it has one", crd.Name)
	}
}

// The migrator annotates each CRD, sets its stored versions, lists the objects of the CRD and
// patches them, through status where Config says so.
func TestManagerRoleLetsTheMigratorWork(t *testing.T) {
	data, err := os.ReadFile(rolePath)
	require.NoError(t, err)

	role := &rbacv1.ClusterRole{}
	require.NoError(t, yaml.Unmarshal(data, role))

	// names reports whether a rule's list names value: by itself, or with the wildcard.
	names := func(list []string, value string) bool {
		return slices.Contains(list, value) || slices.Contains(list, rbacv1.ResourceAll)
	}

	allows := func(group, resource, verb, name string) bool {
		return slices.ContainsFunc(role.Rules, func(rule rbacv1.PolicyRule) bool {
			return names(rule.APIGroups, group) && names(rule.Resources, resource) && names(rule.Verbs, verb) &&
				(len(rule.ResourceNames) == 0 || slices.Contains(rule.ResourceNames, name))
		})
	}

	for _, verb := range []string{"get", "list", "watch"} {
		assert.True(t, allows(apiextensionsv1.GroupName, "customresourcedefinitions", verb, ""), "%s on CRDs", verb)
	}

	config := configByCRDName(t)

	for _, crd := range providerCRDs(t) {
		assert.True(t, allows(apiextensionsv1.GroupName, "customresourcedefinitions", "patch", crd.Name), "patch on the CRD %s", crd.Name)
		assert.True(t, allows(apiextensionsv1.GroupName, "customresourcedefinitions/status", "patch", crd.Name), "patch on the status of the CRD %s", crd.Name)

		resource := crd.Spec.Names.Plural

		for _, verb := range []string{"get", "list", "patch"} {
			assert.True(t, allows(crd.Spec.Group, resource, verb, ""), "%s on %s", verb, resource)
		}

		if config[crd.Name].UseStatusForStorageVersionMigration {
			assert.True(t, allows(crd.Spec.Group, resource+"/status", "patch", ""), "patch on %s/status", resource)
		}
	}

	// The provider may change its own CRDs and no others.
	assert.False(t, allows(apiextensionsv1.GroupName, "customresourcedefinitions", "patch", "machines.cluster.x-k8s.io"),
		"patch on a CRD of another provider")
}

func TestParsePhases(t *testing.T) {
	for name, tc := range map[string]struct {
		value   string
		want    []crdmigrator.Phase
		wantErr bool
	}{
		"nothing is skipped by default": {value: ""},
		"one phase":                     {value: "StorageVersionMigration", want: []crdmigrator.Phase{crdmigrator.StorageVersionMigrationPhase}},
		"both phases, with spaces": {
			value: "StorageVersionMigration, CleanupManagedFields",
			want:  []crdmigrator.Phase{crdmigrator.StorageVersionMigrationPhase, crdmigrator.CleanupManagedFieldsPhase},
		},
		"an unknown phase is refused": {value: "StorageVersionMigration,Everything", wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := crdmigration.ParsePhases(tc.value)
			if tc.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// setStorageVersion makes version the storage version of crd.
func setStorageVersion(crd *apiextensionsv1.CustomResourceDefinition, version string) {
	for i := range crd.Spec.Versions {
		crd.Spec.Versions[i].Storage = crd.Spec.Versions[i].Name == version
	}
}

// setServed says whether crd serves version, if it has it.
func setServed(crd *apiextensionsv1.CustomResourceDefinition, version string, served bool) {
	for i := range crd.Spec.Versions {
		if crd.Spec.Versions[i].Name == version {
			crd.Spec.Versions[i].Served = served
		}
	}
}

// managedIn lists the API versions the field managers of obj wrote it in.
func managedIn(obj client.Object) []string {
	versions := make([]string, 0, len(obj.GetManagedFields()))

	for _, entry := range obj.GetManagedFields() {
		versions = append(versions, entry.APIVersion)
	}

	return versions
}

// applyTaints applies a control plane the way a Cluster with a managed topology does: the whole
// spec, with the taints of the machine template or without them. It returns the taints the
// control plane has afterwards.
//
// The whole spec matters. Once the migrator has taken a field manager away, the fields only it
// set belong to nobody, and the API server removes a struct together with the last field in it
// that the applying manager owned and now leaves out: an apply of the version and the taints
// alone would take the infrastructure reference away with the taints.
func applyTaints(t *testing.T, c client.Client, key client.ObjectKey, infrastructureRef clusterv1.ContractVersionedObjectReference, taints ...clusterv1.MachineTaint) []clusterv1.MachineTaint {
	t.Helper()

	machineTemplate := map[string]any{
		"infrastructureRef": map[string]any{
			"apiGroup": infrastructureRef.APIGroup, "kind": infrastructureRef.Kind, "name": infrastructureRef.Name,
		},
	}

	if len(taints) > 0 {
		list := make([]any, 0, len(taints))

		for _, taint := range taints {
			item, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&taint)
			require.NoError(t, err)

			list = append(list, item)
		}

		machineTemplate["taints"] = list
	}

	intent := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": controlplanev1.GroupVersion.String(),
		"kind":       "TalosControlPlane",
		"metadata":   map[string]any{"namespace": key.Namespace, "name": key.Name},
		"spec": map[string]any{
			"replicas":           int64(1),
			"version":            "v1.35.0",
			"machineTemplate":    map[string]any{"spec": machineTemplate},
			"controlPlaneConfig": map[string]any{"controlplane": map[string]any{"generateType": "controlplane"}},
		},
	}}

	require.NoError(t, c.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(intent), client.FieldOwner("capi-topology"), client.ForceOwnership))

	hub := &controlplanev1.TalosControlPlane{}
	require.NoError(t, c.Get(t.Context(), key, hub))

	return hub.Spec.MachineTemplate.Spec.Taints
}

// TestMigratorRewritesObjectsStoredInAnOldVersion runs the migrator the way an upgrade meets it:
// against an API server that holds objects written while v1beta1 was the storage version and
// v1alpha3 was served, with the provider's conversion and admission webhooks behind the CRDs. The
// migrator reads every stored object in the new storage version and writes it back, so both have
// to let it through. It also takes the field managers that wrote in v1alpha3 off the objects, now
// that the version is not served, and with them what kept a server-side apply from taking a field
// away. It needs envtest's binaries (KUBEBUILDER_ASSETS), and is skipped without them.
func TestMigratorRewritesObjectsStoredInAnOldVersion(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run the CRD migrator against an API server")
	}

	ctx := t.Context()

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, apiextensionsv1.AddToScheme(scheme))
	require.NoError(t, controlplanev1alpha3.AddToScheme(scheme))
	require.NoError(t, controlplanev1beta1.AddToScheme(scheme))
	require.NoError(t, controlplanev1.AddToScheme(scheme))

	// v1alpha3 names the infrastructure template with its API version; one answer does here.
	controlplanev1alpha3.SetAPIVersionGetter(func(gk schema.GroupKind) (string, error) {
		return gk.Group + "/v1beta1", nil
	})

	// The CRDs as the release before had them.
	crds := providerCRDs(t)
	for _, crd := range crds {
		setStorageVersion(crd, "v1beta1")
		setServed(crd, "v1alpha3", true)
	}

	env := &envtest.Environment{
		CRDs: crds,
		// The scheme is how envtest knows which CRDs convert through a webhook.
		CRDInstallOptions:     envtest.CRDInstallOptions{Scheme: scheme},
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{webhookManifests}},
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

	// Written while v1beta1 is the storage version, so all three are in etcd as v1beta1: a control
	// plane with a status, one that came in as v1alpha3, and a template.
	config := cabptv1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14", RestrictJoin: true, ResetOnDelete: true}
	configV1beta1 := cabptv1beta1.TalosConfigSpec{GenerateType: "controlplane", TalosVersion: "v1.14", RestrictJoin: true, ResetOnDelete: true}
	infrastructureRef := clusterv1.ContractVersionedObjectReference{
		APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "TinkerbellMachineTemplate", Name: "control-plane",
	}

	controlPlane := &controlplanev1beta1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "from-v1beta1", Namespace: metav1.NamespaceDefault},
		Spec: controlplanev1beta1.TalosControlPlaneSpec{
			Replicas: new(int32(3)),
			Version:  "v1.35.0",
			MachineTemplate: controlplanev1beta1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1beta1.TalosControlPlaneMachineTemplateSpec{InfrastructureRef: infrastructureRef},
			},
			ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{ControlPlaneConfig: configV1beta1},
		},
	}
	require.NoError(t, c.Create(ctx, controlPlane))

	controlPlane.Status.Replicas = 3
	controlPlane.Status.ReadyReplicas = 2
	controlPlane.Status.Version = new("v1.35.0")
	require.NoError(t, c.Status().Update(ctx, controlPlane))

	// A client that still spoke v1alpha3 could read the object and write it back. The fields of
	// the machine configuration that version has no place for came back out of the annotation.
	throughOldest := &controlplanev1alpha3.TalosControlPlane{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(controlPlane), throughOldest))
	require.Equal(t, "v1.35.0", throughOldest.Spec.Version)
	require.Equal(t, infrastructureRef.Kind, throughOldest.Spec.InfrastructureTemplate.Kind)
	require.Equal(t, int32(3), throughOldest.Status.Replicas)

	throughOldest.Labels = map[string]string{"written-through": "v1alpha3"}
	require.NoError(t, c.Update(ctx, throughOldest))

	written := &controlplanev1.TalosControlPlane{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(controlPlane), written))
	require.Equal(t, "v1alpha3", written.Labels["written-through"])
	require.Equal(t, config, written.Spec.ControlPlaneConfig.ControlPlaneConfig)
	require.NotContains(t, written.Annotations, utilconversion.DataAnnotation)

	oldest := &controlplanev1alpha3.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "from-v1alpha3", Namespace: metav1.NamespaceDefault},
		Spec: controlplanev1alpha3.TalosControlPlaneSpec{
			Replicas: new(int32(1)),
			Version:  "v1.35.0",
			InfrastructureTemplate: corev1.ObjectReference{
				APIVersion: infrastructureRef.APIGroup + "/v1beta1", Kind: infrastructureRef.Kind, Name: infrastructureRef.Name,
			},
			ControlPlaneConfig: controlplanev1alpha3.ControlPlaneConfig{
				ControlPlaneConfig: cabptv1alpha3.TalosConfigSpec{GenerateType: "controlplane"},
			},
		},
	}
	require.NoError(t, c.Create(ctx, oldest))
	require.Contains(t, managedIn(oldest), controlplanev1alpha3.GroupVersion.String(), "the control plane is meant to be one a client wrote in v1alpha3")

	// What a field manager at v1alpha3 costs: a server-side apply sets the taints of the machine
	// template on this control plane, and cannot take them away again. The API server converts the
	// object to v1alpha3 and back to work out what to remove, and the taints, which v1alpha3 has
	// no place for, return from the annotation the conversion keeps them in.
	dedicated := clusterv1.MachineTaint{Key: "example.com/dedicated", Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationAlways}

	require.Len(t, applyTaints(t, c, client.ObjectKeyFromObject(oldest), infrastructureRef, dedicated), 1)
	require.Len(t, applyTaints(t, c, client.ObjectKeyFromObject(oldest), infrastructureRef), 1, "the limit of v1alpha3 is meant to show here; if it does not, this test proves nothing")

	template := &controlplanev1beta1.TalosControlPlaneTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "from-v1beta1", Namespace: metav1.NamespaceDefault},
		Spec: controlplanev1beta1.TalosControlPlaneTemplateSpec{Template: controlplanev1beta1.TalosControlPlaneTemplateResource{
			Spec: controlplanev1beta1.TalosControlPlaneTemplateResourceSpec{
				ControlPlaneConfig: controlplanev1beta1.ControlPlaneConfig{ControlPlaneConfig: configV1beta1},
			},
		}},
	}
	require.NoError(t, c.Create(ctx, template))

	// What an upgrade of the provider does: v1beta2 becomes the storage version, v1alpha3 is no
	// longer served, and the CRDs record that objects of both versions may be stored.
	crd := &apiextensionsv1.CustomResourceDefinition{}

	for _, generated := range crds {
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: generated.Name}, crd))
		require.Equal(t, apiextensionsv1.WebhookConverter, crd.Spec.Conversion.Strategy, "the versions are meant to convert through the provider")
		setStorageVersion(crd, "v1beta2")
		setServed(crd, "v1alpha3", false)
		require.NoError(t, c.Update(ctx, crd))
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			require.NoError(collect, c.Get(ctx, client.ObjectKey{Name: generated.Name}, crd))
			assert.ElementsMatch(collect, []string{"v1beta1", "v1beta2"}, crd.Status.StoredVersions)
		}, 30*time.Second, 200*time.Millisecond)
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	require.NoError(t, err)
	require.NoError(t, crdmigration.SetupWithManager(ctx, mgr, nil))

	go func() {
		if err := mgr.Start(ctx); err != nil {
			t.Errorf("running the manager: %v", err)
		}
	}()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		list := &apiextensionsv1.CustomResourceDefinitionList{}
		require.NoError(collect, c.List(ctx, list))
		assert.Len(collect, list.Items, len(crds))

		for i := range list.Items {
			assert.Equal(collect, []string{"v1beta2"}, list.Items[i].Status.StoredVersions, list.Items[i].Name)
			assert.Contains(collect, list.Items[i].Annotations, clusterv1.CRDMigrationObservedGenerationAnnotation, list.Items[i].Name)
		}
	}, time.Minute, 500*time.Millisecond)

	// The rewrite changed how the objects are stored and nothing that they say.
	hub := &controlplanev1.TalosControlPlane{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(controlPlane), hub))
	assert.Equal(t, "v1.35.0", hub.Spec.Version)
	assert.Equal(t, infrastructureRef, hub.Spec.MachineTemplate.Spec.InfrastructureRef)
	assert.Equal(t, config, hub.Spec.ControlPlaneConfig.ControlPlaneConfig)
	assert.Equal(t, new(int32(3)), hub.Status.Replicas)
	assert.Equal(t, new(int32(2)), hub.Status.ReadyReplicas)
	assert.Equal(t, new("v1.35.0"), hub.Status.Version) //nolint:staticcheck // the deprecated field is the one v1beta1 wrote.
	assert.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)
	assert.Equal(t, int64(1), hub.Generation)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(oldest), hub))
	assert.Equal(t, infrastructureRef, hub.Spec.MachineTemplate.Spec.InfrastructureRef)
	assert.Equal(t, "controlplane", hub.Spec.ControlPlaneConfig.ControlPlaneConfig.GenerateType)
	assert.NotContains(t, hub.Annotations, utilconversion.DataAnnotation)

	hubTemplate := &controlplanev1.TalosControlPlaneTemplate{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(template), hubTemplate))
	assert.Equal(t, config, hubTemplate.Spec.Template.Spec.ControlPlaneConfig.ControlPlaneConfig)
	assert.Equal(t, int64(1), hubTemplate.Generation)

	// Nobody is left on the control planes who wrote in the version that is not served any more.
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		list := &controlplanev1.TalosControlPlaneList{}
		require.NoError(collect, c.List(ctx, list))
		assert.Len(collect, list.Items, 2)

		for i := range list.Items {
			assert.NotContains(collect, managedIn(&list.Items[i]), controlplanev1alpha3.GroupVersion.String(), list.Items[i].Name)
			assert.NotEmpty(collect, list.Items[i].ManagedFields, list.Items[i].Name)
		}
	}, time.Minute, 500*time.Millisecond)

	// And so a server-side apply takes away what it leaves out, on the control plane that could
	// not be rid of its taints before.
	require.Len(t, applyTaints(t, c, client.ObjectKeyFromObject(oldest), infrastructureRef, dedicated), 1)
	require.Empty(t, applyTaints(t, c, client.ObjectKeyFromObject(oldest), infrastructureRef))

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(oldest), hub))
	assert.Equal(t, infrastructureRef, hub.Spec.MachineTemplate.Spec.InfrastructureRef, "and nothing else")
	assert.Equal(t, "controlplane", hub.Spec.ControlPlaneConfig.ControlPlaneConfig.GenerateType)
}
