// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	jsonpatch "github.com/evanphx/json-patch"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	runtimehooksv1 "sigs.k8s.io/cluster-api/api/runtime/hooks/v1alpha1"
	"sigs.k8s.io/cluster-api/pkg/features"
	"sigs.k8s.io/cluster-api/pkg/runtimesdk/hooks"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
)

// inPlacePlan is everything needed to move one Machine to the desired state in place.
type inPlacePlan struct {
	machine        *clusterv1.Machine
	desiredMachine *clusterv1.Machine
	// currentInfraMachine is the InfraMachine as it is. desiredInfraMachine is the same object
	// unless the infrastructure template rotated, in which case it is rebuilt from the current
	// template (see rebuildInfraMachine).
	currentInfraMachine *unstructured.Unstructured
	desiredInfraMachine *unstructured.Unstructured
	// currentTalosConfig is the TalosConfig as it is, desiredTalosConfig the same object with
	// the spec the TalosControlPlane asks for.
	currentTalosConfig *cabptv1.TalosConfig
	desiredTalosConfig *cabptv1.TalosConfig
}

// rebuildsInfraMachine reports whether the plan replaces the InfraMachine's spec, which is the
// case when the infrastructure template rotated.
func (p *inPlacePlan) rebuildsInfraMachine() bool {
	if p.currentInfraMachine == nil || p.desiredInfraMachine == nil {
		return false
	}

	return !reflect.DeepEqual(p.currentInfraMachine.Object["spec"], p.desiredInfraMachine.Object["spec"]) ||
		!reflect.DeepEqual(p.currentInfraMachine.GetAnnotations(), p.desiredInfraMachine.GetAnnotations())
}

// inPlaceDecision is the outcome of offering the outdated control plane Machines to the
// in-place update extension.
//
// Every outdated Machine ends up in one of three places: claimed, rollout, or neither.
// Neither means "wait": the Machine is not touched this reconcile and is offered again on
// the next one. That is the case while another Machine is mid-update, while etcd is
// unhealthy, and for the one Machine the extension put on hold. Both sets empty with outdated
// Machines present is therefore not a bug but the one-at-a-time rule doing its job.
type inPlaceDecision struct {
	// claimed are Machines updating in place, either already mid-update or just triggered.
	// The rollout path must leave them alone.
	claimed collections.Machines
	// rollout are Machines that have to be replaced: in-place updates are off, nothing the
	// extension could take is left, or it declined the change for that Machine.
	rollout collections.Machines
	// hold is set when the extension was asked about a Machine and the answer is to do
	// nothing yet. That Machine is in neither set.
	hold *rolloutHold
	// recheckAfter is set when the update of a Machine was put off for something whose end
	// nothing tells the controller of: an etcd member that does not vote yet, etcd or a control
	// plane component that is not healthy, a remediation that has not got to its replacement.
	// The control plane is reconciled again after that time.
	recheckAfter time.Duration
}

// inPlaceRecheckAfter is when the control plane looks again at an in-place update it put off: as
// soon as a scale operation looks again at the preflight checks that held it.
const inPlaceRecheckAfter = preflightFailedRequeueAfter

// requeueForRecheck makes sure the control plane is reconciled again when an in-place update was
// put off (inPlaceDecision.recheckAfter).
func requeueForRecheck(res ctrl.Result, decision inPlaceDecision) ctrl.Result {
	if decision.recheckAfter <= 0 {
		return res
	}

	return util.LowestNonZeroResult(res, ctrl.Result{RequeueAfter: decision.recheckAfter})
}

// rolloutHold says why an outdated Machine that was offered to the extension is neither updated
// in place nor replaced.
type rolloutHold struct {
	// machine is the name of the Machine that was offered.
	machine string
	// reason is WaitingForRolloutDecisionReason or RolloutBlockedReason.
	reason string
	// message is written for people; it ends up in the MachinesSpecUpToDate condition.
	message string
	// retryAfter is when the extension is asked again.
	retryAfter time.Duration
}

// rolloutHolds remembers the holds the extension asked for, so that it is not asked about a
// Machine again before the time it named. The control plane is reconciled every few seconds
// while a machine is not ready, and on every Machine event; without this each of those
// reconciles would reach an extension that asked to be left alone for minutes.
//
// Only holds are remembered. A Machine that is updated in place stops being offered, and a
// declined Machine is on its way out. The memory does not survive a restart of the controller,
// which then asks once more.
type rolloutHolds struct {
	mu      sync.Mutex
	entries map[client.ObjectKey]heldRollout
	// now is the clock; time.Now unless a test sets it.
	now func() time.Time
}

// heldRollout is a hold together with what it was given for and how long it stands.
type heldRollout struct {
	// generation is the TalosControlPlane generation the extension was asked about.
	generation int64
	until      time.Time
	hold       rolloutHold
}

func (h *rolloutHolds) clock() time.Time {
	if h.now != nil {
		return h.now()
	}

	return time.Now()
}

// get returns the hold that still stands for the Machine, if any, with what is left of its
// time. A hold given for another generation of the TalosControlPlane does not stand: the
// extension answered for the spec it was shown.
func (h *rolloutHolds) get(machine *clusterv1.Machine, generation int64) *rolloutHold {
	h.mu.Lock()
	defer h.mu.Unlock()

	now := h.clock()

	// Holds that ran out go, whichever Machine they were for: a Machine that was deleted
	// while on hold is never asked about again.
	for key, held := range h.entries {
		if !held.until.After(now) {
			delete(h.entries, key)
		}
	}

	held, ok := h.entries[client.ObjectKeyFromObject(machine)]
	if !ok || held.generation != generation {
		return nil
	}

	hold := held.hold
	hold.retryAfter = held.until.Sub(now)

	return &hold
}

// record remembers the hold for the Machine; a nil hold forgets what was remembered.
func (h *rolloutHolds) record(machine *clusterv1.Machine, generation int64, hold *rolloutHold) {
	h.mu.Lock()
	defer h.mu.Unlock()

	key := client.ObjectKeyFromObject(machine)

	if hold == nil {
		delete(h.entries, key)

		return
	}

	if h.entries == nil {
		h.entries = map[client.ObjectKey]heldRollout{}
	}

	h.entries[key] = heldRollout{
		generation: generation,
		until:      h.clock().Add(hold.retryAfter),
		hold:       *hold,
	}
}

// rolloutBlockedRecheck is how long a blocked rollout waits before the extension is asked again.
// It is the time KubeadmControlPlane keeps a CanUpdateMachine answer for. A change to the
// TalosControlPlane spec asks at once.
const rolloutBlockedRecheck = 5 * time.Minute

// requeueForHold makes sure the control plane is reconciled again when the hold ends. Nothing
// else would bring it back: the Machines do not change while the extension makes up its mind.
func requeueForHold(res ctrl.Result, hold *rolloutHold) ctrl.Result {
	if hold == nil {
		return res
	}

	return util.LowestNonZeroResult(res, ctrl.Result{RequeueAfter: hold.retryAfter})
}

// markRolloutHold records the hold in the MachinesSpecUpToDate condition.
func markRolloutHold(tcp *controlplanev1.TalosControlPlane, hold *rolloutHold) {
	conditions.Set(tcp, metav1.Condition{
		Type:    string(controlplanev1.MachinesSpecUpToDateCondition),
		Status:  metav1.ConditionFalse,
		Reason:  hold.reason,
		Message: hold.message,
	})
}

// canUpdateResult is the extension's answer to the CanUpdateMachine hook for one Machine.
type canUpdateResult struct {
	// canUpdate is true when the extension's patches cover the whole change.
	canUpdate bool
	// retryAfter above zero means the extension has not decided yet and asks to be called
	// again after that time. Nothing else in the answer counts then.
	retryAfter time.Duration
	// affectsAvailability says whether the update takes the Machine away for a while. An
	// extension that says nothing is taken to mean it does.
	affectsAvailability bool
	// allowedOperations are the ways the extension lets the Machine be brought up to date.
	// Nil means it has no opinion and both are allowed, an empty list that none is.
	allowedOperations *[]runtimehooksv1.MachineUpdateOperation
	// message is what the extension had to say.
	message string
}

// allows reports whether the extension lets the Machine be brought up to date this way.
func (c canUpdateResult) allows(operation runtimehooksv1.MachineUpdateOperation) bool {
	return c.allowedOperations == nil || slices.Contains(*c.allowedOperations, operation)
}

// waiting is the hold for a decision the extension has not made yet.
func (c canUpdateResult) waiting(machine *clusterv1.Machine) *rolloutHold {
	return &rolloutHold{
		machine:    machine.Name,
		reason:     controlplanev1.WaitingForRolloutDecisionReason,
		message:    withExtensionMessage(fmt.Sprintf("Waiting for the CanUpdateMachine hook to decide how Machine %s can be updated", machine.Name), c.message),
		retryAfter: c.retryAfter,
	}
}

// blocked is the hold for a Machine the extension lets be neither updated in place nor
// replaced. It is only asked for when a replacement is not allowed.
func (c canUpdateResult) blocked(machine *clusterv1.Machine) *rolloutHold {
	var why string

	switch {
	case !c.allows(runtimehooksv1.MachineUpdateOperationUpdateInPlace):
		why = "neither replace nor in-place update operations are allowed"
	case !c.canUpdate:
		why = "replace operation is not allowed and not all changes can be updated in-place"
	default:
		why = "replace operation is not allowed"
	}

	return &rolloutHold{
		machine:    machine.Name,
		reason:     controlplanev1.RolloutBlockedReason,
		message:    withExtensionMessage(fmt.Sprintf("Rollout of Machine %s is blocked by the CanUpdateMachine hook: %s", machine.Name, why), c.message),
		retryAfter: rolloutBlockedRecheck,
	}
}

func withExtensionMessage(message, fromExtension string) string {
	if fromExtension == "" {
		return message
	}

	return message + ": " + fromExtension
}

func newInPlaceDecision() inPlaceDecision {
	return inPlaceDecision{claimed: collections.New(), rollout: collections.New()}
}

// reconcileInPlaceUpdates offers the outdated control plane Machines to the in-place update
// extension, one at a time, and says which of them the rollout path may replace.
//
// The rollout path used to receive every outdated Machine the extension had not claimed. On
// a three-node control plane that meant one Machine updating in place while the other two
// were deleted and re-provisioned in the same reconcile, which is the concurrent control
// plane change the one-at-a-time rule exists to prevent. Now only Machines the extension
// explicitly declined, or cannot be offered at all, are handed over, and nothing is handed
// over while an in-place update is in flight.
//
// TalosControlPlane has to implement this itself because it is not KubeadmControlPlane: the
// owner half of the in-place update contract lives in each control plane provider, while
// only the executor half (calling the UpdateMachine hook) is provided by core Cluster API.
func (r *TalosControlPlaneReconciler) reconcileInPlaceUpdates(
	ctx context.Context,
	tcp *controlplanev1.TalosControlPlane,
	controlPlane *ControlPlane,
	outdated collections.Machines,
) (inPlaceDecision, error) {
	decision := newInPlaceDecision()

	if !features.Gates.Enabled(features.InPlaceUpdates) || r.RuntimeClient == nil {
		// Exactly the pre-in-place behaviour: everything outdated is rolled out.
		decision.rollout = outdated

		return decision, nil
	}

	// Finish a trigger that stopped half way, as KubeadmControlPlane does. Triggering an update is
	// several writes, the mark on the Machine first and the pending UpdateMachine hook last, and
	// Cluster API does nothing with a marked Machine until that hook is pending: left alone, the
	// Machine would stay marked, and waited for, for good. The extension is not asked again. It
	// agreed when the update was triggered; what is written now is what the TalosControlPlane asks
	// for now, which is what it agreed to unless the spec changed in between. KubeadmControlPlane
	// completes a trigger the same way.
	for _, machine := range machinesToCompleteTrigger(controlPlane.Machines).SortedByCreationTimestamp() {
		r.Log.WithValues("machine", klog.KObj(machine)).Info("completing the trigger of an in-place update")

		plan, err := r.buildInPlacePlan(ctx, tcp, controlPlane, machine)
		if err == nil {
			// The Machine is marked already, with what was decided then: affectsAvailability is
			// not written again.
			err = r.triggerInPlaceUpdate(ctx, plan, true)
		}

		if err != nil {
			// The reconcile fails and is retried, and nothing else happens to the machines until
			// this one is on its way or gone. That can last: the TalosConfig of the Machine may
			// be missing, or its infrastructure template may have changed since to a kind that
			// cannot be rebuilt. The RollingOut condition says so meanwhile; deleting the Machine
			// has it replaced.
			rolloutReportFrom(ctx).internalError = fmt.Sprintf("Failed to complete triggering the in-place update of Machine %s: %s", machine.Name, err)

			return decision, fmt.Errorf("failed to complete triggering the in-place update of %s: %w", klog.KObj(machine), err)
		}
	}

	// Machines already mid-update stay claimed so the rollout path leaves them alone until
	// the core Machine controller clears the annotation.
	//
	// Every Machine of the control plane is looked at, not only the outdated ones: triggering
	// the update writes the desired spec, so a Machine that is being updated is as a rule no
	// longer outdated. It is still the one whose node may go down any moment. A Machine that is
	// on its way out is not waited for as one that is updating, since Cluster API stops updating
	// it; it is waited for as one that is leaving, below.
	decision.claimed = machinesUpdatingInPlace(controlPlane.Machines)

	// One control plane machine at a time. An in-place update can reboot the node (a Talos
	// upgrade always does), so concurrent updates would risk etcd quorum. The remaining
	// outdated Machines wait; they are offered again once this one has finished.
	if len(decision.claimed) > 0 {
		return decision, nil
	}

	// And none while a Machine is being deleted, which is what the preflight checks hold every
	// scale operation to. The health checks below leave a deleting Machine out and count its etcd
	// member as present, and that member may be down: it is, when the Machine was remediated in
	// the middle of its own update. Taking another node down then costs etcd its quorum. The
	// deletion ends with the Machine gone, which brings the control plane back.
	if deleting := controlPlane.Machines.Filter(collections.HasDeletionTimestamp); len(deleting) > 0 {
		names := deleting.Names()
		slices.Sort(names)

		r.Log.Info("deferring in-place updates, a machine is being deleted", "deleting", names)

		return decision, nil
	}

	// Nor while the control plane is short of a Machine: one is gone, remediated, replaced or
	// deleted by hand, and the Machine that takes its place does not exist yet. etcd has a member
	// fewer then, the health checks below find all that is left of it healthy, and an update
	// would take one more away: one member of two left up, where there should be three. Like
	// KubeadmControlPlane, the control plane is brought back to its size first. Nothing is claimed
	// or handed to the rollout here, so the scale up that follows this in reconcileMachines gets
	// its turn, and the new Machine brings the control plane back.
	if replicas := int(tcp.Spec.GetReplicas()); len(controlPlane.Machines) < replicas || remediationInProgress(tcp) {
		r.Log.Info("deferring in-place updates, the control plane is brought back to its size first",
			"machines", len(controlPlane.Machines), "replicas", replicas, "remediationInProgress", remediationInProgress(tcp))

		decision.recheckAfter = inPlaceRecheckAfter

		return decision, nil
	}

	candidate := r.nextInPlaceCandidate(controlPlane, outdated)
	if candidate == nil {
		// Nothing left the extension could take: the Machines have no node yet, or their
		// infrastructure template rotated and their InfraMachine kind cannot be rebuilt (see
		// infraIdentityFields). Those need a replacement, as they always did.
		decision.rollout = outdated

		return decision, nil
	}

	// Only start an update while etcd is healthy across the whole control plane, for the
	// same reason: the node is about to become temporarily unavailable. An unhealthy etcd
	// defers the decision; it must never turn into a rollout, which would make it worse.
	health, err := r.etcdHealthcheck(ctx, tcp, machineList(controlPlane.Machines))
	if err != nil {
		r.Log.WithValues("machine", klog.KObj(candidate)).Info("deferring in-place update, etcd is not healthy", "error", err.Error())

		decision.recheckAfter = inPlaceRecheckAfter

		return decision, nil
	}

	// Every Machine has to run a member that votes. The member of a Machine that has just joined
	// is a learner until etcd promotes it: its service is healthy, and it counts for nothing when
	// another member goes down. Two voting members and a learner are a cluster of two.
	//
	// The member lists are looked at as well as the count. The count only knows a learner whose
	// Machine it can tell, and a Machine that has just joined may have no node and no host name
	// to tell it by yet. The promotion is etcd's business and changes no object the controller
	// watches, so the control plane has to come back and look.
	if health.healthy < health.machines || health.hasLearner() {
		r.Log.WithValues("machine", klog.KObj(candidate)).Info("deferring in-place update, an etcd member is not a voting member yet",
			"votingMembers", health.healthy, "machines", health.machines)

		decision.recheckAfter = inPlaceRecheckAfter

		return decision, nil
	}

	// And while the control plane components of every other machine are healthy, like KCP's
	// preflight checks before a rollout: an update that left a kube-apiserver broken must not
	// roll on to the next machine. The candidate itself is exempt, the update may be exactly
	// what repairs it.
	others := controlPlane.Machines.Filter(func(m *clusterv1.Machine) bool { return m.Name != candidate.Name })

	if err := r.nodesHealthcheck(ctx, tcp, healthCheckable(machineList(others))); err != nil {
		r.Log.WithValues("machine", klog.KObj(candidate)).Info("deferring in-place update, control plane components are not healthy", "error", err.Error())

		decision.recheckAfter = inPlaceRecheckAfter

		return decision, nil
	}

	return r.offerInPlace(ctx, tcp, controlPlane, candidate)
}

// offerInPlace asks the extension whether it can absorb the change to one Machine and, if
// so, triggers the update. A declined Machine is the only thing that goes to the rollout
// path from here, and only that one Machine: the rest are re-offered once the replacement
// has settled.
//
// From Cluster API v1.15 the extension has two more things to say, and both can leave the
// Machine on hold, neither updated nor replaced: it may not have decided yet
// (retryAfterSeconds), and it may rule out an operation (allowedOperations). A replacement it
// ruled out does not happen, whether or not it can absorb the change.
func (r *TalosControlPlaneReconciler) offerInPlace(
	ctx context.Context,
	tcp *controlplanev1.TalosControlPlane,
	controlPlane *ControlPlane,
	candidate *clusterv1.Machine,
) (inPlaceDecision, error) {
	decision := newInPlaceDecision()
	log := r.Log.WithValues("machine", klog.KObj(candidate))

	// A hold the extension asked for stands until the time it named, or until the
	// TalosControlPlane changes. The extension is not asked again before.
	if hold := r.rolloutHolds.get(candidate, tcp.Generation); hold != nil {
		decision.hold = hold

		return decision, nil
	}

	plan, err := r.buildInPlacePlan(ctx, tcp, controlPlane, candidate)
	if err != nil {
		return decision, err
	}

	answer, err := r.canUpdateMachine(ctx, plan, controlPlane)
	if err != nil {
		// The reconcile fails and is retried. Meanwhile the RollingOut condition says what the
		// rollout is stuck on, in the words KubeadmControlPlane uses.
		rolloutReportFrom(ctx).internalError = fmt.Sprintf("Blocked by CanUpdateMachine hook for Machine %s: %s", candidate.Name, err)

		return decision, err
	}

	switch {
	case answer.retryAfter > 0:
		// The extension has not decided yet. Until it has, the Machine is neither updated
		// nor replaced: a replacement now could be exactly what the extension is about to
		// rule out.
		decision.hold = answer.waiting(candidate)
		log.Info("in-place update extension has not decided yet, waiting", "retryAfter", answer.retryAfter, "message", answer.message)
	case answer.canUpdate && answer.allows(runtimehooksv1.MachineUpdateOperationUpdateInPlace):
		if err := r.triggerInPlaceUpdate(ctx, plan, answer.affectsAvailability); err != nil {
			return decision, err
		}

		decision.claimed.Insert(candidate)
	case answer.allows(runtimehooksv1.MachineUpdateOperationReplace):
		log.Info("in-place update not possible for this change, falling back to rollout", "message", answer.message)
		decision.rollout.Insert(candidate)
	default:
		decision.hold = answer.blocked(candidate)
		log.Info("in-place update extension allows neither an in-place update nor a replacement, rollout is blocked", "message", decision.hold.message)
	}

	r.rolloutHolds.record(candidate, tcp.Generation, decision.hold)

	return decision, nil
}

// nextInPlaceCandidate picks an outdated Machine that is eligible to be considered for an
// in-place update.
//
// A Machine whose InfraMachine was cloned from a superseded template is a candidate only if
// its InfraMachine can be rebuilt from the current template (canRebuildInfraMachine). The
// in-place update then rewrites the InfraMachine and its cloned-from annotations, and that is
// what makes it up to date. For any other kind a rotated template still means a replacement:
// claiming such a Machine would leave it outdated forever and spin.
func (r *TalosControlPlaneReconciler) nextInPlaceCandidate(controlPlane *ControlPlane, outdated collections.Machines) *clusterv1.Machine {
	matchesTemplate := MatchesTemplateClonedFrom(controlPlane.infraObjects, controlPlane.TCP)

	for _, machine := range outdated.SortedByCreationTimestamp() {
		if machine.DeletionTimestamp != nil {
			continue
		}

		if !matchesTemplate(machine) && !canRebuildInfraMachine(controlPlane.infraObjects[machine.Name]) {
			continue
		}

		if !machine.Status.NodeRef.IsDefined() {
			continue
		}

		return machine
	}

	return nil
}

// buildInPlacePlan computes the desired Machine, InfraMachine and TalosConfig for a Machine.
//
// The desired state comes from the same fields MachinesWithOutdatedRolloutSpec compares
// against, so that a Machine judged outdated is judged up to date once the plan is applied.
// The InfraMachine is carried through unchanged unless its infrastructure template rotated;
// then it is rebuilt from the current template (rebuildInfraMachine).
func (r *TalosControlPlaneReconciler) buildInPlacePlan(
	ctx context.Context,
	tcp *controlplanev1.TalosControlPlane,
	controlPlane *ControlPlane,
	machine *clusterv1.Machine,
) (*inPlacePlan, error) {
	desiredMachine := machine.DeepCopy()
	desiredMachine.Spec.Version = tcp.Spec.Version

	currentInfraMachine := controlPlane.infraObjects[machine.Name]

	plan := &inPlacePlan{
		machine:             machine,
		desiredMachine:      desiredMachine,
		currentInfraMachine: currentInfraMachine,
		desiredInfraMachine: currentInfraMachine,
	}

	if currentInfraMachine != nil && !MatchesTemplateClonedFrom(controlPlane.infraObjects, tcp)(machine) {
		desiredInfraMachine, err := rebuildInfraMachine(ctx, r.Client, tcp, currentInfraMachine)
		if err != nil {
			return nil, fmt.Errorf("cannot plan in-place update for %s: %w", klog.KObj(machine), err)
		}

		plan.desiredInfraMachine = desiredInfraMachine
	}

	current, ok := controlPlane.talosConfigs[machine.Name]
	if !ok {
		return nil, fmt.Errorf("cannot plan in-place update for %s: TalosConfig not found", klog.KObj(machine))
	}

	desiredTalosConfig := current.DeepCopy()
	desiredTalosConfig.Spec = tcp.Spec.ControlPlaneConfig.ControlPlaneConfig
	plan.currentTalosConfig = current
	plan.desiredTalosConfig = desiredTalosConfig

	return plan, nil
}

// canUpdateMachine asks the registered extension whether it can absorb the whole change.
//
// The extension answers with per-object patches describing what it can handle. Applying
// those patches to the current objects and comparing against desired is what decides
// canUpdate: anything left over means the extension declined some part of the change. What
// happens to the Machine then, and whether a covered change is made in place at all, is for
// offerInPlace to decide from the rest of the answer.
func (r *TalosControlPlaneReconciler) canUpdateMachine(ctx context.Context, plan *inPlacePlan, controlPlane *ControlPlane) (canUpdateResult, error) {
	extensions, err := r.RuntimeClient.GetAllExtensions(ctx, runtimehooksv1.CanUpdateMachine, plan.machine)
	if err != nil {
		return canUpdateResult{}, err
	}

	switch len(extensions) {
	case 0:
		// Nothing registered: in-place updates are simply not available.
		return canUpdateResult{}, nil
	case 1:
	default:
		return canUpdateResult{}, fmt.Errorf("found %d CanUpdateMachine extensions, only one is supported", len(extensions))
	}

	currentTalosConfig := controlPlane.talosConfigs[plan.machine.Name]

	req := &runtimehooksv1.CanUpdateMachineRequest{
		Current: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               *cleanMachine(plan.machine),
			InfrastructureMachine: rawFrom(plan.currentInfraMachine),
			BootstrapConfig:       rawFrom(currentTalosConfig),
		},
		Desired: runtimehooksv1.CanUpdateMachineRequestObjects{
			Machine:               *cleanMachine(plan.desiredMachine),
			InfrastructureMachine: rawFrom(plan.desiredInfraMachine),
			BootstrapConfig:       rawFrom(plan.desiredTalosConfig),
		},
	}

	resp := &runtimehooksv1.CanUpdateMachineResponse{}
	if err := r.RuntimeClient.CallExtension(ctx, runtimehooksv1.CanUpdateMachine, plan.machine, extensions[0], req, resp); err != nil {
		return canUpdateResult{}, err
	}

	if resp.Status == runtimehooksv1.ResponseStatusFailure {
		return canUpdateResult{}, fmt.Errorf("CanUpdateMachine hook failed: %s", resp.Message)
	}

	// The decision is still in progress. Patches and allowed operations of such an answer
	// are not looked at, like KubeadmControlPlane does not.
	if resp.RetryAfterSeconds > 0 {
		return canUpdateResult{
			retryAfter: time.Duration(resp.RetryAfterSeconds) * time.Second,
			message:    resp.Message,
		}, nil
	}

	machineCovered, err := patchReaches(req.Current.Machine, req.Desired.Machine, resp.MachinePatch)
	if err != nil {
		return canUpdateResult{}, err
	}

	bootstrapCovered, err := patchReachesRaw(req.Current.BootstrapConfig, req.Desired.BootstrapConfig, resp.BootstrapConfigPatch)
	if err != nil {
		return canUpdateResult{}, err
	}

	infraCovered, err := patchReachesRaw(req.Current.InfrastructureMachine, req.Desired.InfrastructureMachine, resp.InfrastructureMachinePatch)
	if err != nil {
		return canUpdateResult{}, err
	}

	return canUpdateResult{
		canUpdate:           machineCovered && bootstrapCovered && infraCovered,
		affectsAvailability: ptr.Deref(resp.AffectsAvailability, true),
		allowedOperations:   resp.AllowedOperations,
		message:             resp.Message,
	}, nil
}

// patchReaches reports whether applying patch to current produces desired.
func patchReaches(current, desired any, patch runtimehooksv1.Patch) (bool, error) {
	currentJSON, err := json.Marshal(current)
	if err != nil {
		return false, err
	}

	desiredJSON, err := json.Marshal(desired)
	if err != nil {
		return false, err
	}

	return jsonReaches(currentJSON, desiredJSON, patch)
}

func patchReachesRaw(current, desired runtime.RawExtension, patch runtimehooksv1.Patch) (bool, error) {
	if len(current.Raw) == 0 && len(desired.Raw) == 0 {
		return true, nil
	}

	return jsonReaches(current.Raw, desired.Raw, patch)
}

func jsonReaches(currentJSON, desiredJSON []byte, patch runtimehooksv1.Patch) (bool, error) {
	patched := currentJSON

	if patch.IsDefined() {
		var err error

		switch patch.PatchType {
		case runtimehooksv1.JSONMergePatchType:
			patched, err = jsonpatch.MergePatch(currentJSON, patch.Patch)
		case runtimehooksv1.JSONPatchType:
			decoded, decodeErr := jsonpatch.DecodePatch(patch.Patch)
			if decodeErr != nil {
				return false, decodeErr
			}

			patched, err = decoded.Apply(currentJSON)
		default:
			return false, fmt.Errorf("unsupported patch type %q", patch.PatchType)
		}

		if err != nil {
			return false, err
		}
	}

	var got, want any

	if err := json.Unmarshal(patched, &got); err != nil {
		return false, err
	}

	if err := json.Unmarshal(desiredJSON, &want); err != nil {
		return false, err
	}

	return reflect.DeepEqual(got, want), nil
}

// cleanMachine reduces a Machine to the identity and spec the hook contract carries, so that
// status churn cannot make two otherwise identical Machines look different.
func cleanMachine(machine *clusterv1.Machine) *clusterv1.Machine {
	out := &clusterv1.Machine{}
	out.APIVersion = clusterv1.GroupVersion.String()
	out.Kind = "Machine"
	out.Name = machine.Name
	out.Namespace = machine.Namespace
	out.Labels = machine.Labels
	out.Annotations = machine.Annotations
	out.Spec = *machine.Spec.DeepCopy()

	return out
}

// rawFrom renders an object into the wire form the hook contract uses, keeping only
// apiVersion, kind, identity and spec.
func rawFrom(obj any) runtime.RawExtension {
	if obj == nil || reflect.ValueOf(obj).IsNil() {
		return runtime.RawExtension{}
	}

	encoded, err := json.Marshal(obj)
	if err != nil {
		return runtime.RawExtension{}
	}

	var full map[string]any
	if err := json.Unmarshal(encoded, &full); err != nil {
		return runtime.RawExtension{}
	}

	trimmed := map[string]any{
		"apiVersion": full["apiVersion"],
		"kind":       full["kind"],
		"spec":       full["spec"],
	}

	if metadata, ok := full["metadata"].(map[string]any); ok {
		trimmed["metadata"] = map[string]any{
			"name":      metadata["name"],
			"namespace": metadata["namespace"],
		}
	}

	out, err := json.Marshal(trimmed)
	if err != nil {
		return runtime.RawExtension{}
	}

	return runtime.RawExtension{Raw: out}
}

// machineList converts a Machine collection into the slice form the health checks take.
func machineList(machines collections.Machines) []clusterv1.Machine {
	out := make([]clusterv1.Machine, 0, len(machines))

	for _, machine := range machines {
		out = append(out, *machine)
	}

	return out
}

// machinesUpdatingInPlace returns the Machines that are mid in-place update and are not being
// deleted.
func machinesUpdatingInPlace(machines collections.Machines) collections.Machines {
	return machines.Filter(collections.Not(collections.HasDeletionTimestamp), isUpdatingInPlace)
}

// machinesToCompleteTrigger returns the Machines whose in-place update was begun and never
// released to Cluster API: marked as updating, without a pending UpdateMachine hook. Cluster API
// removes the mark before it clears the hook, so this is never the state of an update that is
// completing. A Machine that is being deleted is left as it is.
func machinesToCompleteTrigger(machines collections.Machines) collections.Machines {
	return machines.Filter(collections.Not(collections.HasDeletionTimestamp), func(machine *clusterv1.Machine) bool {
		_, marked := machine.Annotations[clusterv1.UpdateInProgressAnnotation]

		return marked && !hooks.IsPending(runtimehooksv1.UpdateMachine, machine)
	})
}

// isUpdatingInPlace reports whether a Machine is mid in-place update.
func isUpdatingInPlace(machine *clusterv1.Machine) bool {
	if _, ok := machine.Annotations[clusterv1.UpdateInProgressAnnotation]; ok {
		return true
	}

	return hooks.IsPending(runtimehooksv1.UpdateMachine, machine)
}
