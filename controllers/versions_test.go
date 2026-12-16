// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/collections"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// versionedMachine is a control plane Machine asked to run spec and, when reported is set, whose
// kubelet reports reported.
func versionedMachine(name, spec, reported string) *clusterv1.Machine {
	return &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       clusterv1.MachineSpec{Version: spec},
		Status:     clusterv1.MachineStatus{Version: reported},
	}
}

func TestStatusVersionsAggregateTheMachines(t *testing.T) {
	for name, tc := range map[string]struct {
		machines []*clusterv1.Machine
		want     []clusterv1.StatusVersion
	}{
		"no machine, no versions": {},
		"every machine at the same version": {
			machines: []*clusterv1.Machine{
				versionedMachine("cp-0", "v1.34.0", "v1.34.0"),
				versionedMachine("cp-1", "v1.34.0", "v1.34.0"),
				versionedMachine("cp-2", "v1.34.0", ""),
			},
			want: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 3}},
		},
		// An in-place upgrade changes spec.version of every Machine at once; a node is on the new
		// version only once its kubelet says so.
		"a machine counts at the version its kubelet reports": {
			machines: []*clusterv1.Machine{
				versionedMachine("cp-0", "v1.35.0", "v1.35.0"),
				versionedMachine("cp-1", "v1.35.0", "v1.34.0"),
				versionedMachine("cp-2", "v1.35.0", "v1.34.0"),
			},
			want: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 2}, {Version: "v1.35.0", Replicas: 1}},
		},
		"a machine that reports nothing yet counts at the version it is asked to run": {
			machines: []*clusterv1.Machine{
				versionedMachine("cp-new", "v1.35.0", ""),
				versionedMachine("cp-old", "v1.34.0", "v1.34.0"),
			},
			want: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 1}, {Version: "v1.35.0", Replicas: 1}},
		},
		"versions are ordered as versions, not as text": {
			machines: []*clusterv1.Machine{
				versionedMachine("cp-0", "v1.10.0", ""),
				versionedMachine("cp-1", "v1.9.0", ""),
				versionedMachine("cp-2", "v1.10.0-rc.1", ""),
			},
			want: []clusterv1.StatusVersion{
				{Version: "v1.9.0", Replicas: 1}, {Version: "v1.10.0-rc.1", Replicas: 1}, {Version: "v1.10.0", Replicas: 1},
			},
		},
		"a machine without a version is left out": {
			machines: []*clusterv1.Machine{
				versionedMachine("cp-0", "", ""),
				versionedMachine("cp-1", "v1.34.0", ""),
			},
			want: []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 1}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, statusVersions(collections.FromMachines(tc.machines...)))
		})
	}
}

// status.version is what a Cluster API that does not read status.versions goes by, and what tells
// a control plane that was provisioned before from one that never was.
func TestSetStatusVersionsKeepsTheOldFieldInStep(t *testing.T) {
	tcp := &controlplanev1.TalosControlPlane{}

	setStatusVersions(tcp, collections.FromMachines(
		versionedMachine("cp-0", "v1.35.0", "v1.34.0"),
		versionedMachine("cp-1", "v1.35.0", "v1.35.0"),
	))

	assert.Equal(t, []clusterv1.StatusVersion{{Version: "v1.34.0", Replicas: 1}, {Version: "v1.35.0", Replicas: 1}}, tcp.Status.Versions)
	assert.Equal(t, new("v1.34.0"), oldVersionField(tcp))

	// With no machine left there is nothing to list, and the last version stays on record.
	setStatusVersions(tcp, collections.Machines{})

	assert.Nil(t, tcp.Status.Versions)
	assert.Equal(t, new("v1.34.0"), oldVersionField(tcp))
}

// oldVersionField reads status.version, the one field these tests check on purpose.
func oldVersionField(tcp *controlplanev1.TalosControlPlane) *string {
	return tcp.Status.Version //nolint:staticcheck // the deprecated field is what is under test.
}
