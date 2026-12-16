// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package main

import (
	"testing"

	bootstrapv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimev1 "sigs.k8s.io/cluster-api/api/runtime/v1beta2"

	controlplanev1alpha3 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1alpha3"
	controlplanev1beta1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta1"
	controlplanev1beta2 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// The manager builds its client and its conversion webhook from this scheme, so a type missing
// here fails only at runtime: "no kind is registered for the type", or an API version the API
// server serves and the provider cannot convert.
func TestSchemeKnowsEveryTypeTheManagerUses(t *testing.T) {
	t.Parallel()

	for name, obj := range map[string]runtime.Object{
		"TalosControlPlane v1beta2":         &controlplanev1beta2.TalosControlPlane{},
		"TalosControlPlane v1beta1":         &controlplanev1beta1.TalosControlPlane{},
		"TalosControlPlane v1alpha3":        &controlplanev1alpha3.TalosControlPlane{},
		"TalosControlPlaneTemplate v1beta2": &controlplanev1beta2.TalosControlPlaneTemplate{},
		"TalosControlPlaneTemplate v1beta1": &controlplanev1beta1.TalosControlPlaneTemplate{},
		"TalosConfig":                       &bootstrapv1.TalosConfig{},
		"Machine":                           &clusterv1.Machine{},
		"ExtensionConfig":                   &runtimev1.ExtensionConfig{},
		"CustomResourceDefinition":          &apiextensionsv1.CustomResourceDefinition{},
	} {
		gvks, _, err := scheme.ObjectKinds(obj)
		require.NoErrorf(t, err, "%s is not registered in the manager's scheme", name)
		require.NotEmptyf(t, gvks, "%s resolved to no GroupVersionKind", name)
	}
}
