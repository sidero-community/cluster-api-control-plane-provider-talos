// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"sort"

	"github.com/blang/semver/v4"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/version"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// setStatusVersions reports the Kubernetes versions of machines as status.versions, and the lowest
// of them as status.version.
//
// status.versions is what Cluster API goes by to tell whether a control plane upgrade is over, and
// with it whether the workers may follow. status.version is kept for a Cluster API that does not
// read the list, and is not cleared when there is no machine: a version on record is how Cluster
// API tells a control plane that was provisioned before from one that never was.
func setStatusVersions(tcp *controlplanev1.TalosControlPlane, machines collections.Machines) {
	tcp.Status.Versions = statusVersions(machines)

	if len(tcp.Status.Versions) > 0 {
		tcp.Status.Version = new(tcp.Status.Versions[0].Version) //nolint:staticcheck // the deprecated field is still reported for a Cluster API that does not read versions.
	}
}

// statusVersions counts machines by Kubernetes version, ordered from the oldest version to the
// newest.
//
// A machine counts at the version its kubelet reports, which Cluster API copies to the Machine's
// status.version, and at the version it is asked to run while it reports none. The difference is
// what an in-place upgrade looks like: spec.version of every Machine changes at once, and each node
// follows in its own time.
func statusVersions(machines collections.Machines) []clusterv1.StatusVersion {
	replicas := map[string]int32{}

	for _, machine := range machines {
		v := machine.Spec.Version
		if machine.Status.Version != "" {
			v = machine.Status.Version
		}

		if v != "" {
			replicas[v]++
		}
	}

	if len(replicas) == 0 {
		return nil
	}

	versions := make([]clusterv1.StatusVersion, 0, len(replicas))
	for v, count := range replicas {
		versions = append(versions, clusterv1.StatusVersion{Version: v, Replicas: count})
	}

	sort.Slice(versions, func(i, j int) bool {
		return olderVersion(versions[i].Version, versions[j].Version)
	})

	return versions
}

// olderVersion reports whether a sorts before b: by version where both are versions and can be
// told apart, by text otherwise, so that the order never depends on how the machines were listed.
func olderVersion(a, b string) bool {
	va, erra := semver.ParseTolerant(a)
	vb, errb := semver.ParseTolerant(b)

	switch {
	case erra == nil && errb == nil:
		switch version.Compare(va, vb, version.WithBuildTags()) {
		case -1:
			return true
		case 1:
			return false
		}
	case erra == nil:
		return true
	case errb == nil:
		return false
	}

	return a < b
}

// sameVersion reports whether a and b are the same Kubernetes version, however each is written:
// a Machine's spec may say 1.34.0 where its node reports v1.34.0. Versions that cannot be read
// are the same only if they are written the same.
func sameVersion(a, b string) bool {
	va, erra := semver.ParseTolerant(a)
	vb, errb := semver.ParseTolerant(b)

	if erra != nil || errb != nil {
		return a == b
	}

	return version.Compare(va, vb, version.WithBuildTags()) == 0
}
