// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// rolloutReport is what one reconcile found out about why its rollout or its scale operation is
// standing still. The RollingOut, ScalingUp and ScalingDown conditions are worked out at the end
// of the reconcile from the Machines, which say that something is going on; the report adds what
// it is waiting for.
//
// It is kept for one reconcile and not on the TalosControlPlane: a reason written there would
// outlive the reconcile that found it, and go on being reported by reconciles that never got as
// far as looking.
type rolloutReport struct {
	// hold is the answer of the in-place update extension that keeps an outdated Machine waiting.
	hold *rolloutHold
	// internalError is why the extension could not be asked about a Machine, or why the start of
	// an in-place update that stopped half way could not be completed.
	internalError string
	// preflight is why the control plane is not fit to have a Machine added or removed.
	preflight string
	// infraTemplateNotFound says that the infrastructure template new Machines are made from is
	// missing.
	infraTemplateNotFound bool
}

type rolloutReportKey struct{}

// withRolloutReport starts a reconcile's report.
func withRolloutReport(ctx context.Context) context.Context {
	return context.WithValue(ctx, rolloutReportKey{}, &rolloutReport{})
}

// rolloutReportFrom returns the report of the reconcile ctx belongs to. Outside of a reconcile
// there is none: what is written to the report returned then goes nowhere.
func rolloutReportFrom(ctx context.Context) *rolloutReport {
	if report, ok := ctx.Value(rolloutReportKey{}).(*rolloutReport); ok {
		return report
	}

	return &rolloutReport{}
}

// preflightMessages is the line the conditions carry for a failed preflight check, if there is one.
func (r *rolloutReport) preflightMessages() []string {
	if r.preflight == "" {
		return nil
	}

	return []string{"* Waiting for the control plane to pass the preflight checks: " + r.preflight}
}

// missingTemplateMessage says which template is missing, if one is.
func (r *rolloutReport) missingTemplateMessage(tcp *controlplanev1.TalosControlPlane) string {
	if !r.infraTemplateNotFound {
		return ""
	}

	return tcp.Spec.MachineTemplate.Spec.InfrastructureRef.Kind + " does not exist"
}

// setRolloutConditions sets the RollingOut, ScalingUp and ScalingDown conditions of the
// TalosControlPlane from all of its Machines, the ones being deleted included.
func setRolloutConditions(tcp *controlplanev1.TalosControlPlane, machines collections.Machines, report *rolloutReport) {
	setRollingOutCondition(tcp, machines, report)
	setScalingUpCondition(tcp, machines, report)
	setScalingDownCondition(tcp, machines, report)
}

// setRollingOutCondition follows KubeadmControlPlane: the control plane is rolling out while a
// Machine's UpToDate condition is false, and the message collects the reasons those Machines
// give, each once, a change of version first.
func setRollingOutCondition(tcp *controlplanev1.TalosControlPlane, machines collections.Machines, report *rolloutReport) {
	rollingOut := 0
	reasons := sets.Set[string]{}

	for _, machine := range machines {
		upToDate := conditions.Get(machine, clusterv1.MachineUpToDateCondition)
		if upToDate == nil || upToDate.Status != metav1.ConditionFalse {
			continue
		}

		rollingOut++

		if upToDate.Message != "" {
			reasons.Insert(strings.Split(upToDate.Message, "\n")...)
		}
	}

	if rollingOut == 0 {
		conditions.Set(tcp, metav1.Condition{
			Type:   controlplanev1.RollingOutCondition,
			Status: metav1.ConditionFalse,
			Reason: controlplanev1.NotRollingOutReason,
		})

		return
	}

	// What the rollout is waiting for comes first, then why it is happening.
	reason := controlplanev1.RollingOutReason
	lines := report.preflightMessages()

	switch {
	case report.internalError != "":
		reason = controlplanev1.RollingOutInternalErrorReason
		lines = append(lines, "* "+report.internalError)
	case report.hold != nil:
		reason = report.hold.reason
		lines = append(lines, "* "+report.hold.message)
	}

	isVersion := func(line string) bool { return strings.HasPrefix(line, "* Version") }

	lines = append(lines, slices.SortedFunc(slices.Values(reasons.UnsortedList()), func(a, b string) int {
		switch {
		case isVersion(a) && !isVersion(b):
			return -1
		case !isVersion(a) && isVersion(b):
			return 1
		default:
			return strings.Compare(a, b)
		}
	})...)

	conditions.Set(tcp, metav1.Condition{
		Type:    controlplanev1.RollingOutCondition,
		Status:  metav1.ConditionTrue,
		Reason:  reason,
		Message: withLines(fmt.Sprintf("Rolling out %d not up-to-date replicas", rollingOut), lines),
	})
}

// desiredReplicas is how many Machines the TalosControlPlane should have: none once it is being
// deleted. The second result is false while spec.replicas is not set.
func desiredReplicas(tcp *controlplanev1.TalosControlPlane) (int32, bool) {
	if tcp.Spec.Replicas == nil {
		return 0, false
	}

	if !tcp.DeletionTimestamp.IsZero() {
		return 0, true
	}

	return *tcp.Spec.Replicas, true
}

func setScalingUpCondition(tcp *controlplanev1.TalosControlPlane, machines collections.Machines, report *rolloutReport) {
	desired, ok := desiredReplicas(tcp)
	if !ok {
		conditions.Set(tcp, metav1.Condition{
			Type:    controlplanev1.ScalingUpCondition,
			Status:  metav1.ConditionUnknown,
			Reason:  controlplanev1.ScalingUpWaitingForReplicasSetReason,
			Message: "Waiting for spec.replicas set",
		})

		return
	}

	current := int32(len(machines)) //nolint:gosec // a control plane has a handful of machines
	missingTemplate := report.missingTemplateMessage(tcp)

	if current >= desired {
		var message string
		if missingTemplate != "" {
			message = "Scaling up would be blocked because " + missingTemplate
		}

		conditions.Set(tcp, metav1.Condition{
			Type:    controlplanev1.ScalingUpCondition,
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.NotScalingUpReason,
			Message: message,
		})

		return
	}

	lines := report.preflightMessages()
	if missingTemplate != "" {
		lines = append(lines, "* Blocked because "+missingTemplate)
	}

	conditions.Set(tcp, metav1.Condition{
		Type:    controlplanev1.ScalingUpCondition,
		Status:  metav1.ConditionTrue,
		Reason:  controlplanev1.ScalingUpReason,
		Message: withLines(fmt.Sprintf("Scaling up from %d to %d replicas", current, desired), lines),
	})
}

func setScalingDownCondition(tcp *controlplanev1.TalosControlPlane, machines collections.Machines, report *rolloutReport) {
	desired, ok := desiredReplicas(tcp)
	if !ok {
		conditions.Set(tcp, metav1.Condition{
			Type:    controlplanev1.ScalingDownCondition,
			Status:  metav1.ConditionUnknown,
			Reason:  controlplanev1.ScalingDownWaitingForReplicasSetReason,
			Message: "Waiting for spec.replicas set",
		})

		return
	}

	current := int32(len(machines)) //nolint:gosec // a control plane has a handful of machines

	if current <= desired {
		conditions.Set(tcp, metav1.Condition{
			Type:   controlplanev1.ScalingDownCondition,
			Status: metav1.ConditionFalse,
			Reason: controlplanev1.NotScalingDownReason,
		})

		return
	}

	lines := report.preflightMessages()
	if stale := staleMachinesMessage(machines); stale != "" {
		lines = append(lines, "* Blocked because "+stale)
	}

	conditions.Set(tcp, metav1.Condition{
		Type:    controlplanev1.ScalingDownCondition,
		Status:  metav1.ConditionTrue,
		Reason:  controlplanev1.ScalingDownReason,
		Message: withLines(fmt.Sprintf("Scaling down from %d to %d replicas", current, desired), lines),
	})
}

// staleMachineAfter is how long a Machine may be in deletion before the ScalingDown condition
// names it. It is the time KubeadmControlPlane allows.
const staleMachineAfter = 15 * time.Minute

// staleMachinesMessage names the Machines whose deletion takes long.
func staleMachinesMessage(machines collections.Machines) string {
	var names []string

	for _, machine := range machines {
		if !machine.DeletionTimestamp.IsZero() && time.Since(machine.DeletionTimestamp.Time) > staleMachineAfter {
			names = append(names, machine.Name)
		}
	}

	if len(names) == 0 {
		return ""
	}

	slices.Sort(names)

	const shown = 3

	list := strings.Join(names[:min(len(names), shown)], ", ")
	if len(names) > shown {
		list += fmt.Sprintf(", ... (%d more)", len(names)-shown)
	}

	if len(names) == 1 {
		return fmt.Sprintf("Machine %s is in deletion since more than 15m", list)
	}

	return fmt.Sprintf("Machines %s are in deletion since more than 15m", list)
}

// withLines puts lines under summary, the way Cluster API words such conditions.
func withLines(summary string, lines []string) string {
	if len(lines) == 0 {
		return summary
	}

	return summary + ":\n" + strings.Join(lines, "\n")
}
