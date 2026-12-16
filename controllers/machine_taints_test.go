// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/internal/ssa"
)

func machineTaint(key, value string) clusterv1.MachineTaint {
	return clusterv1.MachineTaint{Key: key, Value: value, Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationAlways}
}

func managedBy(manager, fieldsV1 string) metav1.ManagedFieldsEntry {
	return metav1.ManagedFieldsEntry{
		Manager:    manager,
		Operation:  metav1.ManagedFieldsOperationApply,
		APIVersion: clusterv1.GroupVersion.String(),
		FieldsType: "FieldsV1",
		FieldsV1:   metav1.NewFieldsV1(fieldsV1),
	}
}

const (
	ownsDedicated = `{"f:spec":{"f:taints":{"k:{\"effect\":\"NoSchedule\",\"key\":\"example.com/dedicated\"}":{".":{},"f:effect":{},"f:key":{},"f:propagation":{},"f:value":{}}}}}`
	ownsTheList   = `{"f:spec":{"f:taints":{}}}`
	ownsNoTaints  = `{"f:metadata":{"f:labels":{"f:a":{}}}}`
)

// Whether a Machine has to be written to is read off the Machine: what it holds and which of it
// the control plane owns. Getting it wrong one way writes on every reconcile; the other way
// leaves a taint that was taken out of the control plane on the Machine for good.
func TestMachineTaintsApplied(t *testing.T) {
	dedicated := machineTaint("example.com/dedicated", "control-plane")
	other := machineTaint("example.com/other", "")

	for name, tc := range map[string]struct {
		onMachine []clusterv1.MachineTaint
		managed   []metav1.ManagedFieldsEntry
		desired   []clusterv1.MachineTaint
		applied   bool
	}{
		"nothing wanted, nothing owned": {
			applied: true,
		},
		"nothing wanted, and the taints there are someone else's": {
			onMachine: []clusterv1.MachineTaint{other},
			managed:   []metav1.ManagedFieldsEntry{managedBy("someone-else", ownsDedicated), managedBy(taintsFieldManager, ownsNoTaints)},
			applied:   true,
		},
		"nothing wanted, one still owned": {
			onMachine: []clusterv1.MachineTaint{dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsDedicated)},
		},
		"wanted and never written": {
			desired: []clusterv1.MachineTaint{dedicated},
		},
		"wanted, there, but not owned": {
			onMachine: []clusterv1.MachineTaint{dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy("someone-else", ownsDedicated)},
			desired:   []clusterv1.MachineTaint{dedicated},
		},
		"wanted, there and owned": {
			onMachine: []clusterv1.MachineTaint{other, dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsDedicated)},
			desired:   []clusterv1.MachineTaint{dedicated},
			applied:   true,
		},
		"owned, with another value": {
			onMachine: []clusterv1.MachineTaint{machineTaint("example.com/dedicated", "workers")},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsDedicated)},
			desired:   []clusterv1.MachineTaint{dedicated},
		},
		"owned, and one more wanted": {
			onMachine: []clusterv1.MachineTaint{dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsDedicated)},
			desired:   []clusterv1.MachineTaint{dedicated, other},
		},
		"owned, and another one wanted instead": {
			onMachine: []clusterv1.MachineTaint{dedicated, other},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsDedicated)},
			desired:   []clusterv1.MachineTaint{other},
		},
		"the list owned as a whole, and as wanted": {
			onMachine: []clusterv1.MachineTaint{dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsTheList)},
			desired:   []clusterv1.MachineTaint{dedicated},
			applied:   true,
		},
		"the list owned as a whole, with more in it than wanted": {
			onMachine: []clusterv1.MachineTaint{dedicated, other},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, ownsTheList)},
			desired:   []clusterv1.MachineTaint{dedicated},
		},
		"ownership that cannot be read": {
			onMachine: []clusterv1.MachineTaint{dedicated},
			managed:   []metav1.ManagedFieldsEntry{managedBy(taintsFieldManager, `{"f:spec":`)},
			desired:   []clusterv1.MachineTaint{dedicated},
		},
	} {
		t.Run(name, func(t *testing.T) {
			machine := &clusterv1.Machine{
				ObjectMeta: metav1.ObjectMeta{Name: "machine-1", Namespace: "default", ManagedFields: tc.managed},
				Spec:       clusterv1.MachineSpec{Taints: tc.onMachine},
			}

			require.Equal(t, tc.applied, machineTaintsApplied(machine, tc.desired))
		})
	}
}

// machineAPI starts an API server that serves Cluster API's own Machine CRD, so that the taints of
// a Machine are the list of separately owned entries they are in a cluster. It needs envtest's
// binaries (KUBEBUILDER_ASSETS) and is skipped without them.
func machineAPI(t *testing.T) (c client.WithWatch, applies *int) {
	t.Helper()

	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run the taints of a Machine against an API server")
	}

	out, err := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/cluster-api").Output()
	require.NoError(t, err)

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(strings.TrimSpace(string(out)), "core", "config", "crd", "bases", "cluster.x-k8s.io_machines.yaml")},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := env.Start()
	require.NoError(t, err)

	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Logf("stopping envtest: %v", err)
		}
	})

	scheme := runtime.NewScheme()
	require.NoError(t, clusterv1.AddToScheme(scheme))

	direct, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	applies = new(int)

	return interceptor.NewClient(direct, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			*applies++

			return c.Apply(ctx, obj, opts...)
		},
	}), applies
}

func newStoredMachine(t *testing.T, c client.Client, name string) *clusterv1.Machine {
	t.Helper()

	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: clusterv1.MachineSpec{
			ClusterName: "test",
			Version:     "v1.34.0",
			Bootstrap:   clusterv1.Bootstrap{DataSecretName: new("bootstrap-" + name)},
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: "infrastructure.cluster.x-k8s.io",
				Kind:     "TinkerbellMachine",
				Name:     name,
			},
		},
	}
	require.NoError(t, c.Create(t.Context(), machine))

	return machine
}

func taintsOf(t *testing.T, c client.Client, machine *clusterv1.Machine) map[string]string {
	t.Helper()

	stored := &clusterv1.Machine{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(machine), stored))

	// Whoever syncs next works from what is stored, as the controller does from its cache.
	*machine = *stored

	taints := map[string]string{}
	for _, taint := range stored.Spec.Taints {
		taints[taint.Key+":"+string(taint.Effect)] = taint.Value
	}

	return taints
}

// someoneElseTaints puts a taint on the Machine under another field manager, the way a person or
// another controller does.
func someoneElseTaints(t *testing.T, c client.Client, machine *clusterv1.Machine, taint clusterv1.MachineTaint) {
	t.Helper()

	apply := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": clusterv1.GroupVersion.String(),
		"kind":       "Machine",
		"metadata":   map[string]any{"name": machine.Name, "namespace": machine.Namespace},
		"spec": map[string]any{"taints": []any{map[string]any{
			"key": taint.Key, "value": taint.Value, "effect": string(taint.Effect), "propagation": string(taint.Propagation),
		}}},
	}}
	require.NoError(t, c.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner("someone-else")))
}

func controlPlaneWithTaints(taints ...clusterv1.MachineTaint) *controlplanev1.TalosControlPlane {
	tcp := &controlplanev1.TalosControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "tcp", Namespace: "default"}}
	tcp.Spec.MachineTemplate.Spec.Taints = taints

	return tcp
}

// The taints of a control plane go onto its Machines and come off them again, and neither way
// touches a taint that someone else put on a Machine.
func TestMachineTaintsFollowTheControlPlane(t *testing.T) {
	c, applies := machineAPI(t)
	r := &TalosControlPlaneReconciler{Client: c}
	ctx := t.Context()

	machine := newStoredMachine(t, c, "machine-1")

	// A control plane without taints has nothing to write.
	require.NoError(t, r.reconcileMachineTaints(ctx, controlPlaneWithTaints(), machine))
	require.Zero(t, *applies)
	require.Empty(t, taintsOf(t, c, machine))

	someoneElseTaints(t, c, machine, machineTaint("example.com/theirs", "kept"))
	*applies = 0

	tcp := controlPlaneWithTaints(machineTaint("example.com/dedicated", "control-plane"), machineTaint("example.com/second", ""))
	require.NoError(t, r.reconcileMachineTaints(ctx, tcp, machine))
	require.Equal(t, 1, *applies)
	require.Equal(t, map[string]string{
		"example.com/theirs:NoSchedule":    "kept",
		"example.com/dedicated:NoSchedule": "control-plane",
		"example.com/second:NoSchedule":    "",
	}, taintsOf(t, c, machine))

	// Nothing changed, so nothing is written: once from what the write returned, once from what is stored.
	require.NoError(t, r.reconcileMachineTaints(ctx, tcp, machine))
	taintsOf(t, c, machine)
	require.NoError(t, r.reconcileMachineTaints(ctx, tcp, machine))
	require.Equal(t, 1, *applies)

	// One taint gets another value and one is taken out of the control plane.
	tcp = controlPlaneWithTaints(machineTaint("example.com/dedicated", "etcd"))
	require.NoError(t, r.reconcileMachineTaints(ctx, tcp, machine))
	require.Equal(t, map[string]string{
		"example.com/theirs:NoSchedule":    "kept",
		"example.com/dedicated:NoSchedule": "etcd",
	}, taintsOf(t, c, machine))

	// The last one is taken out: what is left is what was never the control plane's.
	require.NoError(t, r.reconcileMachineTaints(ctx, controlPlaneWithTaints(), machine))
	require.Equal(t, map[string]string{"example.com/theirs:NoSchedule": "kept"}, taintsOf(t, c, machine))

	*applies = 0

	require.NoError(t, r.reconcileMachineTaints(ctx, controlPlaneWithTaints(), machine))
	require.Zero(t, *applies)
}

// An in-place update writes the whole Machine under the control plane's main field manager. Were
// the taints part of that write, that manager would own every taint on the Machine from then on,
// and none could be taken off it again: not by the control plane, not by whoever put it there.
func TestInPlaceUpdateLeavesTheTaintsToTheirOwners(t *testing.T) {
	c, _ := machineAPI(t)
	r := &TalosControlPlaneReconciler{Client: c}
	ctx := t.Context()

	machine := newStoredMachine(t, c, "machine-1")
	someoneElseTaints(t, c, machine, machineTaint("example.com/theirs", "kept"))

	tcp := controlPlaneWithTaints(machineTaint("example.com/dedicated", "control-plane"))
	require.NoError(t, r.reconcileMachineTaints(ctx, tcp, machine))
	require.Len(t, taintsOf(t, c, machine), 2)

	desired := machine.DeepCopy()
	desired.Spec.Version = "v1.35.0"
	require.NoError(t, applyDesiredMachine(ctx, c, desired))
	require.Equal(t, "v1.35.0", desired.Spec.Version)
	require.Len(t, taintsOf(t, c, machine), 2)

	for _, entry := range machine.ManagedFields {
		if entry.Manager == ssa.ManagerName {
			require.NotContains(t, entry.FieldsV1.GetRawString(), "f:taints")
		}
	}

	// The control plane drops its taint, and it goes.
	require.NoError(t, r.reconcileMachineTaints(ctx, controlPlaneWithTaints(), machine))
	require.Equal(t, map[string]string{"example.com/theirs:NoSchedule": "kept"}, taintsOf(t, c, machine))

	// Their owner drops theirs, and it goes too.
	empty := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": clusterv1.GroupVersion.String(),
		"kind":       "Machine",
		"metadata":   map[string]any{"name": machine.Name, "namespace": machine.Namespace},
	}}
	require.NoError(t, c.Apply(ctx, client.ApplyConfigurationFromUnstructured(empty), client.FieldOwner("someone-else")))
	require.Empty(t, taintsOf(t, c, machine))
}

// A Machine that is gone is not brought back by writing taints to it.
func TestMachineTaintsAreNotWrittenToAMachineThatIsGone(t *testing.T) {
	c, _ := machineAPI(t)
	r := &TalosControlPlaneReconciler{Client: c}
	ctx := t.Context()

	machine := newStoredMachine(t, c, "machine-1")
	require.NoError(t, c.Delete(ctx, machine.DeepCopy()))

	err := r.reconcileMachineTaints(ctx, controlPlaneWithTaints(machineTaint("example.com/dedicated", "")), machine)
	require.Error(t, err)

	gone := &clusterv1.Machine{}
	require.True(t, client.IgnoreNotFound(c.Get(ctx, client.ObjectKeyFromObject(machine), gone)) == nil && gone.Name == "")
}

// The machine template is synced to every Machine that is not being deleted, and the taints follow.
func TestEveryMachineGetsTheTaints(t *testing.T) {
	c, _ := machineAPI(t)
	r := &TalosControlPlaneReconciler{Client: c}
	ctx := t.Context()

	first := newStoredMachine(t, c, "machine-1")
	second := newStoredMachine(t, c, "machine-2")

	tcp := controlPlaneWithTaints(machineTaint("example.com/dedicated", "control-plane"))
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"}}
	machines := &clusterv1.MachineList{Items: []clusterv1.Machine{*first, *second}}

	require.NoError(t, r.reconcileMachineTemplateState(ctx, cluster, tcp, machines))
	require.NoError(t, r.reconcileMachinesTaints(ctx, tcp, machines))

	for _, machine := range []*clusterv1.Machine{first, second} {
		require.Equal(t, map[string]string{"example.com/dedicated:NoSchedule": "control-plane"}, taintsOf(t, c, machine))
		require.Equal(t, "test", machine.Labels[clusterv1.ClusterNameLabel])
	}

	// What the sync wrote is what the rest of the reconcile sees.
	require.Len(t, machines.Items[0].Spec.Taints, 1)
}

// refuseTaints makes c refuse every apply of the taints field manager, the way the API server
// does for a Machine with taints while Cluster API runs with the MachineTaintPropagation feature
// gate off. only narrows it to the Machines named; none named means all of them.
func refuseTaints(c client.WithWatch, only ...string) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			options := &client.ApplyOptions{}
			options.ApplyOptions(opts)

			u, _ := obj.(interface{ GetName() string })

			if options.FieldManager == taintsFieldManager && (len(only) == 0 || (u != nil && slices.Contains(only, u.GetName()))) {
				return apierrors.NewForbidden(clusterv1.GroupVersion.WithResource("machines").GroupResource(), "",
					errors.New("spec.taints: Forbidden: taints are not allowed to be set when the feature gate MachineTaintPropagation is disabled"))
			}

			return c.Apply(ctx, obj, opts...)
		},
	})
}

// A Machine that is refused its taints does not keep the others from getting theirs, and the
// failure is told.
func TestAMachineThatIsRefusedItsTaintsDoesNotKeepTheOthersFromTheirs(t *testing.T) {
	direct, _ := machineAPI(t)
	c := refuseTaints(direct, "machine-1")
	r := &TalosControlPlaneReconciler{Client: c}
	ctx := t.Context()

	first := newStoredMachine(t, c, "machine-1")
	second := newStoredMachine(t, c, "machine-2")

	tcp := controlPlaneWithTaints(machineTaint("example.com/dedicated", "control-plane"))
	machines := &clusterv1.MachineList{Items: []clusterv1.Machine{*first, *second}}

	err := r.reconcileMachinesTaints(ctx, tcp, machines)

	require.ErrorContains(t, err, "failed to apply the taints to default/machine-1")
	require.NotContains(t, err.Error(), "machine-2")
	require.Empty(t, taintsOf(t, c, first))
	require.Equal(t, map[string]string{"example.com/dedicated:NoSchedule": "control-plane"}, taintsOf(t, c, second))
}

// Taints that every Machine is refused hold nothing else up. A control plane that stopped at them
// could not replace a machine it had just remediated, or bootstrap its first one: here it still
// starts the in-place update that is due. The reconcile fails all the same, so it is retried and
// the failure is seen, and an event says why.
func TestReconcileMachines_GoesOnWhenTheMachinesAreRefusedTheirTaints(t *testing.T) {
	f := newHoldFixture(t, claimVersionOnly(t))
	f.tcp.Spec.MachineTemplate.Spec.Taints = []clusterv1.MachineTaint{machineTaint("example.com/dedicated", "control-plane")}
	f.r.Client = refuseTaints(f.r.Client.(client.WithWatch)) //nolint:forcetypeassert // the fake client is one

	_, err := f.r.reconcileMachines(context.Background(), f.cluster, f.tcp, &clusterv1.MachineList{Items: f.current(t)}, nil)

	require.ErrorContains(t, err, "failed to apply the taints to default/m1")
	require.ErrorContains(t, err, "failed to apply the taints to default/m2")

	assert.Equal(t, 1, f.r.RuntimeClient.(*fakeCaller).calls, "the extension is asked about m1 all the same") //nolint:forcetypeassert // set by the fixture
	assert.Contains(t, f.get(t, "m1").Annotations, clusterv1.UpdateInProgressAnnotation, "and its update is started")

	events := strings.Join(f.events(), "\n")
	assert.Contains(t, events, "MachineTaintsNotApplied")
	assert.Contains(t, events, "MachineTaintPropagation")
}
