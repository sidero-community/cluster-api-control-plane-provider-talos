// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package v1beta2

import clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

// Conditions and condition Reasons for the TalosControlPlane object.
//
// These constants describe the v1beta2 (metav1.Condition) shape that is the new contract
// surface. Legacy v1beta1-style condition constants live in the v1alpha3 package because
// only the legacy API still emits them.

const (
	// MachinesAllReadyCondition reports an aggregate of current status of the machines controlled by the TalosControlPlane.
	MachinesAllReadyCondition = "MachinesAllReady"
)

const (
	// MachinesBootstrapped is tracking control planes bootstrap status.
	MachinesBootstrapped = "MachinesBootstrapped"

	// WaitingForMachinesReason (Severity=Info) documents a TalosControlPlane bootstrap is waiting
	// for all control plane nodes to be created.
	WaitingForMachinesReason = "WaitingForMachines"

	// MachinesBootstrappedReason documents that all control plane machines have been bootstrapped.
	MachinesBootstrappedReason = "MachinesBootstrapped"

	// BootstrappedMachineGoneReason documents that the machine that received the bootstrap request is
	// gone before the control plane was initialized, and that another machine is bootstrapped once it
	// is known that no remaining machine holds the etcd data.
	BootstrappedMachineGoneReason = "BootstrappedMachineGone"
)

const (
	// AvailableCondition documents that the first control plane instance has completed Talos boot sequence
	// and so the control plane is available and an API server instance is ready for processing requests.
	AvailableCondition = "Available"

	// WaitingForTalosBootReason (Severity=Info) documents a TalosControlPlane object waiting for the first
	// control plane instance to complete Talos boot sequence.
	WaitingForTalosBootReason = "WaitingForTalosBoot"

	// InvalidControlPlaneConfigReason (Severity=Error) documents that controlplane config is invalid and the provider
	// can not proceed with the bootstrap.
	InvalidControlPlaneConfigReason = "InvalidControlPlaneConfig"

	// AvailableReason documents that the TalosControlPlane is available.
	AvailableReason = "Available"

	// InitializedCondition documents whether the control plane is initialized: whether the Kubernetes
	// API server answers through the control plane endpoint, which only happens once the bootstrapped
	// machine runs etcd and the API server. Like the Kubeadm Control Plane provider's Initialized
	// condition it never goes back to False once True.
	InitializedCondition = "Initialized"

	// InitializedReason surfaces when the control plane is initialized.
	InitializedReason = "Initialized"

	// NotInitializedReason surfaces when the control plane is not yet initialized.
	NotInitializedReason = "NotInitialized"
)

const (
	// MachinesSpecUpToDateCondition documents that the spec of the machines controlled by the TalosControlPlane
	// is up to date. When this condition is false, the TalosControlPlane is executing a rolling upgrade.
	MachinesSpecUpToDateCondition = "MachinesSpecUpToDate"

	// RollingUpdateInProgressReason (Severity=Warning) documents a TalosControlPlane object executing a
	// rolling upgrade for aligning the machines spec to the desired state.
	RollingUpdateInProgressReason = "RollingUpdateInProgress"

	// InPlaceUpdateInProgressReason documents a TalosControlPlane object updating machines in place,
	// one at a time, to align their spec to the desired state.
	InPlaceUpdateInProgressReason = "InPlaceUpdateInProgress"

	// WaitingForRolloutDecisionReason documents a TalosControlPlane object waiting for the in-place update
	// extension to decide how an outdated machine can be updated: the extension answered the CanUpdateMachine
	// hook with retryAfterSeconds. The machine is neither updated in place nor replaced until it has decided.
	// It is also a reason of the RollingOut condition, with the value Cluster API uses there.
	WaitingForRolloutDecisionReason = "WaitingForRolloutDecision"

	// RolloutBlockedReason documents a TalosControlPlane object that cannot bring an outdated machine up to date,
	// because the in-place update extension allows no operation that could: its allowedOperations leave out a
	// replacement, and the change cannot be made in place or that is left out as well.
	// It is also a reason of the RollingOut condition, with the value Cluster API uses there.
	RolloutBlockedReason = "RolloutBlocked"

	// MachinesSpecUpToDateReason documents that the spec of all machines controlled by the TalosControlPlane is up to date.
	MachinesSpecUpToDateReason = "MachinesSpecUpToDate"
)

// The RollingOut, ScalingUp and ScalingDown conditions are the ones the Cluster API contract for
// control plane providers names: the Cluster carries them over to its own conditions of the same
// names, and clusterctl describe shows them. Their types, and the reasons they share with
// KubeadmControlPlane, are Cluster API's.
const (
	// RollingOutCondition is true while at least one machine of the TalosControlPlane is not up to date: its
	// UpToDate condition is false, because its spec is not the desired one or because it is still on its way there.
	// The message lists the reasons the machines give, and what the rollout is waiting for.
	RollingOutCondition = clusterv1.RollingOutCondition

	// RollingOutReason surfaces when at least one machine is not up to date.
	RollingOutReason = clusterv1.RollingOutReason

	// NotRollingOutReason surfaces when every machine is up to date.
	NotRollingOutReason = clusterv1.NotRollingOutReason

	// RollingOutInternalErrorReason surfaces when the in-place update extension could not be asked how a machine
	// can be brought up to date. WaitingForRolloutDecisionReason and RolloutBlockedReason are the other two reasons
	// a rollout can be standing still for.
	RollingOutInternalErrorReason = clusterv1.InternalErrorReason
)

const (
	// ScalingUpCondition is true while the TalosControlPlane has fewer machines than spec.replicas asks for.
	// Its reason is then ScalingUpReason.
	ScalingUpCondition = clusterv1.ScalingUpCondition

	// NotScalingUpReason surfaces when the TalosControlPlane has at least as many machines as it should.
	NotScalingUpReason = clusterv1.NotScalingUpReason

	// ScalingUpWaitingForReplicasSetReason surfaces when spec.replicas is not set.
	ScalingUpWaitingForReplicasSetReason = clusterv1.WaitingForReplicasSetReason

	// ScalingDownCondition is true while the TalosControlPlane has more machines than spec.replicas asks for,
	// machines that are being deleted included. Its reason is then ScalingDownReason.
	ScalingDownCondition = clusterv1.ScalingDownCondition

	// NotScalingDownReason surfaces when the TalosControlPlane has at most as many machines as it should.
	NotScalingDownReason = clusterv1.NotScalingDownReason

	// ScalingDownWaitingForReplicasSetReason surfaces when spec.replicas is not set.
	ScalingDownWaitingForReplicasSetReason = clusterv1.WaitingForReplicasSetReason
)

const (
	// ResizedCondition documents a TalosControlPlane that is resizing the set of controlled machines.
	ResizedCondition = "Resized"

	// ScalingUpReason documents a TalosControlPlane that is increasing the number of replicas. It is a reason of the
	// Resized condition and the reason of the ScalingUp condition while that is true.
	ScalingUpReason = "ScalingUp"

	// ScalingDownReason documents a TalosControlPlane that is decreasing the number of replicas. It is a reason of
	// the Resized condition and the reason of the ScalingDown condition while that is true.
	ScalingDownReason = "ScalingDown"

	// ResizedReason documents that the TalosControlPlane has reached the desired number of replicas.
	ResizedReason = "Resized"
)

const (
	// ControlPlaneComponentsHealthyCondition reports the overall status of control plane components
	// implemented as static pods generated by Talos including kube-api-server, kube-controller manager,
	// kube-scheduler and etcd.
	ControlPlaneComponentsHealthyCondition = "ControlPlaneComponentsHealthy"

	// ControlPlaneComponentsUnhealthyReason (Severity=Error) documents a control plane component not healthy.
	ControlPlaneComponentsUnhealthyReason = "ControlPlaneComponentsUnhealthy"

	// ControlPlaneComponentsInspectionFailedReason documents a failure in inspecting the control plane component status.
	ControlPlaneComponentsInspectionFailedReason = "ControlPlaneComponentsInspectionFailed"

	// ControlPlaneComponentsHealthyReason documents that all control plane components are healthy.
	ControlPlaneComponentsHealthyReason = "ControlPlaneComponentsHealthy"
)

const (
	// EtcdClusterHealthyCondition documents the overall etcd cluster's health.
	EtcdClusterHealthyCondition = "EtcdClusterHealthyCondition"

	// EtcdClusterUnhealthyReason (Severity=Error) is set when the etcd cluster is unhealthy.
	EtcdClusterUnhealthyReason = "EtcdClusterUnhealthy"

	// EtcdClusterHealthyReason documents that the etcd cluster is healthy.
	EtcdClusterHealthyReason = "EtcdClusterHealthy"

	// EtcdClusterQuorumLostReason (Severity=Error) is set when too few etcd members are healthy for etcd to keep quorum.
	EtcdClusterQuorumLostReason = "EtcdClusterQuorumLost"

	// EtcdClusterInspectionFailedReason is set when the etcd service could not be inspected on any control plane
	// machine, or on enough of them for the quorum to be unknown.
	EtcdClusterInspectionFailedReason = "EtcdClusterInspectionFailed"
)

const (
	// MachinesCreatedCondition documents that the machines controlled by the TalosControlPlane are created.
	// When this condition is false, it indicates that there was an error when cloning the infrastructure/bootstrap template or
	// when generating the machine object.
	MachinesCreatedCondition = "MachinesCreated"

	// InfrastructureTemplateCloningFailedReason (Severity=Error) documents a TalosControlPlane failing to
	// clone the infrastructure template.
	InfrastructureTemplateCloningFailedReason = "InfrastructureTemplateCloningFailed"

	// BootstrapTemplateCloningFailedReason (Severity=Error) documents a TalosControlPlane failing to
	// clone the bootstrap template.
	BootstrapTemplateCloningFailedReason = "BootstrapTemplateCloningFailed"

	// MachineGenerationFailedReason (Severity=Error) documents a TalosControlPlane failing to
	// generate a machine object.
	MachineGenerationFailedReason = "MachineGenerationFailed"

	// MachinesCreatedReason documents that the TalosControlPlane has successfully created all required machines.
	MachinesCreatedReason = "MachinesCreated"
)

const (
	// RemediatingCondition surfaces details about the ongoing remediation of the control plane Machines, if any.
	RemediatingCondition = clusterv1.RemediatingCondition

	// RemediatingReason surfaces when the TalosControlPlane has at least one Machine with HealthCheckSucceeded
	// set to false and OwnerRemediated set to false.
	RemediatingReason = clusterv1.RemediatingReason

	// NotRemediatingReason surfaces when the TalosControlPlane has no Machine with HealthCheckSucceeded set to
	// false and OwnerRemediated set to false.
	NotRemediatingReason = clusterv1.NotRemediatingReason

	// RemediatingInternalErrorReason surfaces unexpected failures when computing the Remediating condition.
	RemediatingInternalErrorReason = clusterv1.InternalErrorReason
)

// Reasons of the OwnerRemediated condition of the control plane Machines; same values as the KubeadmControlPlane's.
const (
	// MachineRemediationInternalErrorReason surfaces unexpected failures while remediating a control plane Machine.
	MachineRemediationInternalErrorReason = clusterv1.InternalErrorReason

	// MachineCannotBeRemediatedReason surfaces when the remediation of a control plane Machine can't be started,
	// because it could cost etcd its quorum or the retry limits are reached, say. It needs an operator.
	MachineCannotBeRemediatedReason = "CannotBeRemediated"

	// MachineRemediationDeferredReason surfaces when the remediation of a control plane Machine must be deferred,
	// until another Machine finishes provisioning or deleting, say.
	MachineRemediationDeferredReason = "RemediationDeferred"

	// MachineRemediationMachineDeletingReason surfaces when the remediation of a control plane Machine has been
	// completed by deleting the unhealthy Machine. A new Machine is created by the TalosControlPlane as part of the
	// regular reconcile loop that ensures the desired number of replicas exist.
	MachineRemediationMachineDeletingReason = "MachineDeleting"
)
