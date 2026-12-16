// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/internal/ssa"
)

// talosConfigAPI is an API server that serves the TalosConfig of the bootstrap provider this
// module is built against. What an in-place update can take away from a TalosConfig is decided by
// who owns its fields, and the fake client keeps no such books.
func talosConfigAPI(t *testing.T) client.Client {
	t.Helper()

	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run the write of a TalosConfig against an API server")
	}

	out, err := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", "github.com/siderolabs/cluster-api-bootstrap-provider-talos").Output()
	require.NoError(t, err)

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(strings.TrimSpace(string(out)), "config", "crd", "bases", "bootstrap.cluster.x-k8s.io_talosconfigs.yaml")},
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
	require.NoError(t, cabptv1.AddToScheme(scheme))

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	return c
}

// An in-place update takes away from the TalosConfig what the TalosControlPlane no longer asks
// for. The TalosConfig was made with a plain create, so its fields belong to the manager that
// created it, and a server-side apply takes a field away only when the applier is its only owner:
// applied, a field that was dropped stays. The Machine then never matches the TalosControlPlane
// again, and is offered for an update for ever.
func TestWriteDesiredTalosConfigTakesAwayWhatWasDropped(t *testing.T) {
	c := talosConfigAPI(t)
	ctx := t.Context()

	stored := func(name string) *cabptv1.TalosConfig {
		t.Helper()

		config := &cabptv1.TalosConfig{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, config))

		return config
	}

	full := cabptv1.TalosConfigSpec{
		GenerateType:     "controlplane",
		TalosVersion:     "v1.14",
		StrategicPatches: []string{"machine:\n  network:\n    hostname: one"},
		ImageFactory:     &cabptv1.ImageFactorySpec{Extensions: []string{"siderolabs/iscsi-tools"}},
		RestrictJoin:     true,
	}

	// What is left once the patches, the schematic and the join restriction are dropped, and the
	// version is changed.
	less := cabptv1.TalosConfigSpec{
		GenerateType: "controlplane",
		TalosVersion: "v1.15",
	}

	for name, history := range map[string]func(t *testing.T, config *cabptv1.TalosConfig){
		"from a TalosConfig as it was created": func(*testing.T, *cabptv1.TalosConfig) {},
		// Up to this release the spec was applied, and the applier shares what it applied with the
		// manager that created the object. That release wrote the bootstrap provider's v1beta1,
		// so its field ownership is recorded for that version.
		"from a TalosConfig an earlier release applied to": func(t *testing.T, config *cabptv1.TalosConfig) {
			applied := config.DeepCopy()
			applied.TypeMeta = metav1.TypeMeta{APIVersion: cabptv1.GroupVersion.Group + "/v1beta1", Kind: "TalosConfig"}
			applied.ResourceVersion = ""
			applied.ManagedFields = nil
			require.NoError(t, ssa.Patch(ctx, c, applied))
		},
	} {
		t.Run(name, func(t *testing.T) {
			config := &cabptv1.TalosConfig{
				ObjectMeta: metav1.ObjectMeta{
					GenerateName: "machine-",
					Namespace:    "default",
					Labels:       map[string]string{"example.com/kept": "yes"},
					Annotations:  map[string]string{"example.com/kept": "yes"},
				},
				Spec: full,
			}
			// As generateTalosConfig makes it.
			require.NoError(t, c.Create(ctx, config))

			history(t, config)

			current := stored(config.Name)
			desired := current.DeepCopy()
			desired.Spec = less

			require.NoError(t, writeDesiredTalosConfig(ctx, c, current, desired))

			after := stored(config.Name)
			assert.Equal(t, less, after.Spec, "what was dropped is gone, what was changed is changed")
			assert.Contains(t, after.Annotations, clusterv1.UpdateInProgressAnnotation, "the bootstrap provider is told that this is an update")
			assert.Equal(t, "yes", after.Annotations["example.com/kept"])
			assert.Equal(t, "yes", after.Labels["example.com/kept"])

			// Written a second time, as when a trigger that stopped half way is completed, it
			// changes nothing.
			again := after.DeepCopy()
			require.NoError(t, writeDesiredTalosConfig(ctx, c, after, again))
			assert.Equal(t, after.ResourceVersion, stored(config.Name).ResourceVersion)
		})
	}
}
