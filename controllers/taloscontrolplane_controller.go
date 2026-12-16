// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	cabptv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta1"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/controllers/external"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/certs"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/kubeconfig"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/paused"
	"sigs.k8s.io/cluster-api/util/secret"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/internal/runtimeclient"
)

const requeueDuration = 30 * time.Second

// TalosControlPlaneReconciler reconciles a TalosControlPlane object
type TalosControlPlaneReconciler struct {
	client.Client
	APIReader    client.Reader
	Log          logr.Logger
	Scheme       *runtime.Scheme
	ClusterCache clustercache.ClusterCache
	Recorder     events.EventRecorder

	// RuntimeClient calls Cluster API runtime extensions. It is nil unless the InPlaceUpdates
	// feature gate is enabled, and in-place updates are skipped when it is.
	RuntimeClient runtimeclient.Caller

	// rolloutHolds remembers what the in-place update extension asked to wait for, see offerInPlace.
	rolloutHolds rolloutHolds

	// EtcdCleanupTimeout is how long the pre-terminate hook keeps retrying etcd member removal
	// before it fails open and releases the hook anyway. Zero means defaultEtcdCleanupTimeout.
	EtcdCleanupTimeout time.Duration

	// etcdDialer overrides how Talos clients are opened for etcd operations. Nil in production,
	// where talosconfigForMachines is used; tests set it to inject a fake.
	etcdDialer func(ctx context.Context, tcp *controlplanev1.TalosControlPlane, machines ...clusterv1.Machine) (etcdCalls, error)

	// etcdDataChecker overrides how the presence of etcd data on a machine is checked (see
	// hasEtcdDataOn). Nil in production; tests set it to inject a fake.
	etcdDataChecker func(ctx context.Context, tcp *controlplanev1.TalosControlPlane, machine clusterv1.Machine) (bool, error)

	// bootstrapper overrides how the Talos bootstrap request is sent to a machine (see
	// bootstrapMachine). Nil in production; tests set it to inject a fake.
	bootstrapper func(ctx context.Context, tcp *controlplanev1.TalosControlPlane, machine clusterv1.Machine) error
}

func (r *TalosControlPlaneReconciler) SetupWithManager(mgr ctrl.Manager, options controller.Options) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&controlplanev1.TalosControlPlane{}).
		Owns(&clusterv1.Machine{}).
		Watches(
			&clusterv1.Cluster{},
			handler.EnqueueRequestsFromMapFunc(r.ClusterToTalosControlPlane),
		).
		WithOptions(options).
		Complete(r)
}

// +kubebuilder:rbac:groups=runtime.cluster.x-k8s.io,resources=extensionconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create;patch;update
// +kubebuilder:rbac:groups=core,resources=configmaps,namespace=kube-system,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=rbac,resources=roles,namespace=kube-system,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=rbac,resources=rolebindings,namespace=kube-system,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io;bootstrap.cluster.x-k8s.io;controlplane.cluster.x-k8s.io,resources=*,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=clusters;clusters/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines;machines/status,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,verbs=get;list;watch

func (r *TalosControlPlaneReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, reterr error) {
	logger := r.Log.WithValues("namespace", req.Namespace, "talosControlPlane", req.Name)

	// Fetch the TalosControlPlane instance.
	tcp := &controlplanev1.TalosControlPlane{}
	if err := r.APIReader.Get(ctx, req.NamespacedName, tcp); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}

	// Fetch the Cluster.
	cluster, err := util.GetOwnerCluster(ctx, r.Client, tcp.ObjectMeta)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to retrieve owner Cluster from the API Server")

			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}

	if cluster == nil {
		logger.Info("cluster Controller has not yet set OwnerRef")
		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}
	logger = logger.WithValues("cluster", cluster.Name)

	// Say on the object whether it is paused, as the v1beta2 contract asks, and leave it alone
	// while it is. A change of the answer is written here and reconciled on the event the write
	// causes, so nothing else is touched in the same pass.
	if isPaused, requeue, err := paused.EnsurePausedCondition(ctx, r.Client, cluster, tcp); err != nil || isPaused || requeue {
		if err != nil {
			logger.Error(err, "failed to record whether the object is paused")

			return ctrl.Result{}, err
		}

		if isPaused {
			logger.Info("reconciliation is paused for this object")

			return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
		}

		return ctrl.Result{}, nil
	}

	// Wait for the cluster infrastructure to be provisioned before creating machines.
	// The set-once initialization field is used instead of the InfrastructureReady
	// condition, as the condition can go back to false during the cluster lifecycle
	// and would deadlock the control plane bootstrap.
	if !ptr.Deref(cluster.Status.Initialization.InfrastructureProvisioned, false) {
		logger.Info("cluster infra not provisioned")

		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}

	// Initialize the patch helper.
	patchHelper, err := patch.NewHelper(tcp, r.Client)
	if err != nil {
		logger.Error(err, "failed to configure the patch helper")
		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}

	// Add finalizer first if not exist to avoid the race condition between init and delete
	if ensureTalosControlPlaneFinalizers(tcp) {

		// patch and return right away instead of reusing the main defer,
		// because the main defer may take too much time to get cluster status

		if err := patchTalosControlPlane(ctx, patchHelper, tcp, patch.WithStatusObservedGeneration{}); err != nil {
			logger.Error(err, "failed to add finalizer to TalosControlPlane")
			return ctrl.Result{}, err
		}

		return ctrl.Result{}, nil
	}

	// What this reconcile finds out about a rollout or a scale operation that stands still is
	// collected for the conditions the status update below works out.
	ctx = withRolloutReport(ctx)

	defer func() {
		r.Log.Info("attempting to set control plane status")

		// Always attempt to update status.
		if err := r.updateStatus(ctx, tcp, cluster); err != nil {
			logger.Error(err, "failed to update TalosControlPlane Status")

			reterr = kerrors.NewAggregate([]error{reterr, err})
		}

		// Always attempt to Patch the TalosControlPlane object and status after each reconciliation.
		if err := patchTalosControlPlane(ctx, patchHelper, tcp, patch.WithStatusObservedGeneration{}); err != nil {
			logger.Error(err, "failed to patch TalosControlPlane")
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}

		// TODO: remove this as soon as we have a proper remote cluster cache in place.
		// Make TCP to requeue in case status is not ready, so we can check for node status without waiting for a full resync (by default 10 minutes).
		// Only requeue if we are not going in exponential backoff due to error, or if we are not already re-queueing, or if the object has a deletion timestamp.
		if reterr == nil && res.RequeueAfter <= 0 && tcp.ObjectMeta.DeletionTimestamp.IsZero() {
			if ready := ptr.Deref(tcp.Status.ReadyReplicas, 0); ready == 0 || ready < ptr.Deref(tcp.Status.Replicas, 0) {
				res = ctrl.Result{RequeueAfter: 20 * time.Second}
			}
		}

		logger.Info("successfully updated control plane status")
	}()

	if !tcp.ObjectMeta.DeletionTimestamp.IsZero() {
		// Handle deletion reconciliation loop.
		return r.reconcileDelete(ctx, cluster, tcp)
	}

	return r.reconcile(ctx, cluster, tcp)
}

func (r *TalosControlPlaneReconciler) reconcile(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane) (res ctrl.Result, err error) {
	logger := ctrl.LoggerFrom(ctx, "cluster", cluster.Name)
	logger.Info("reconcile TalosControlPlane")

	// TODO: handle proper adoption of Machines
	ownedMachines, err := r.getControlPlaneMachinesForCluster(ctx, util.ObjectKey(cluster))
	if err != nil {
		logger.Error(err, "failed to retrieve control plane machines for cluster")

		return ctrl.Result{}, err
	}

	// Machine deletion hooks are serviced before anything else in this reconcile. A Machine held
	// at the pre-terminate phase blocks its InfraMachine from being deleted, and every gate below
	// -- a missing or unresolvable infrastructure template, an unpublished control plane
	// endpoint, unhealthy nodes or etcd -- can be failing exactly when a control plane Machine is
	// on its way out. Returning ahead of the handler would park such a deletion indefinitely,
	// with the fail-open deadline never even started. Nothing the handler needs comes from those
	// gates: it works off the Machines and their status addresses alone.
	hookResult, hookErr := r.reconcileMachinePreTerminateHooks(ctx, cluster, tcp, &ownedMachines)
	if hookErr != nil {
		logger.Error(hookErr, "failed to reconcile machine pre-terminate hooks")
	}

	// Update ownerrefs on infra templates
	if err := r.reconcileExternalReference(ctx, tcp.Spec.MachineTemplate.Spec.InfrastructureRef, cluster); err != nil {
		if apierrors.IsNotFound(errors.Cause(err)) {
			rolloutReportFrom(ctx).infraTemplateNotFound = true
		}

		return ctrl.Result{}, kerrors.NewAggregate([]error{hookErr, err})
	}

	// If ControlPlaneEndpoint is not set, return early
	if !cluster.Spec.ControlPlaneEndpoint.IsValid() {
		logger.Info("cluster does not yet have a ControlPlaneEndpoint defined")

		return hookResult, hookErr
	}

	if len(ownedMachines.Items) > 0 {
		machinesForConditions := make([]*clusterv1.Machine, 0, len(ownedMachines.Items))
		for i := range ownedMachines.Items {
			machinesForConditions = append(machinesForConditions, &ownedMachines.Items[i])
		}

		if err := conditions.SetAggregateCondition(
			machinesForConditions,
			tcp,
			string(clusterv1.MachineReadyCondition),
			conditions.TargetConditionType(controlplanev1.MachinesAllReadyCondition),
		); err != nil {
			return ctrl.Result{}, errors.Wrap(err, "failed to aggregate machine readiness conditions")
		}
	}

	var (
		errs        = hookErr
		result      = hookResult
		phaseResult ctrl.Result

		// etcdStatuses is what the etcd health check recorded on each machine, which remediation judges etcd quorum
		// by instead of inspecting etcd again.
		etcdStatuses map[string]etcdMachineStatus
	)

	// run all similar reconcile steps in the loop and pick the lowest RetryAfter, aggregate errors and check the requeue flags.
	// Remediation and scaling both delete Machines, so they run together as the last step, which deletes at most one Machine.
	for _, phase := range []func(context.Context, *clusterv1.Cluster, *controlplanev1.TalosControlPlane, *clusterv1.MachineList) (ctrl.Result, error){
		func(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (ctrl.Result, error) {
			result, statuses, err := r.reconcileEtcdMembers(ctx, cluster, tcp, machines)
			etcdStatuses = statuses

			return result, err
		},
		r.reconcileNodeHealth,
		r.reconcileConditions,
		r.reconcileKubeconfig,
		func(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (ctrl.Result, error) {
			return r.reconcileRemediationAndMachines(ctx, cluster, tcp, machines, etcdStatuses)
		},
	} {
		phaseResult, err = phase(ctx, cluster, tcp, &ownedMachines)
		if err != nil {
			errs = kerrors.NewAggregate([]error{errs, err})
		}

		result = util.LowestNonZeroResult(result, phaseResult)
	}

	if result.RequeueAfter != 0 {
		if err != nil {
			r.Log.Error(err, "reconcile failed", "requeue after", result.RequeueAfter.String(), "error", err.Error())
		}

		return result, nil
	}

	return result, errs
}

// ClusterToTalosControlPlane is a handler.ToRequestsFunc to be used to enqueue requests for reconciliation
// for TalosControlPlane based on updates to a Cluster.
func (r *TalosControlPlaneReconciler) ClusterToTalosControlPlane(_ context.Context, o client.Object) []ctrl.Request {
	c, ok := o.(*clusterv1.Cluster)
	if !ok {
		r.Log.Error(nil, fmt.Sprintf("expected a Cluster but got a %T", o))
		return nil
	}

	controlPlaneRef := c.Spec.ControlPlaneRef
	if controlPlaneRef.IsDefined() && controlPlaneRef.Kind == "TalosControlPlane" {
		return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: c.Namespace, Name: controlPlaneRef.Name}}}
	}

	return nil
}

func (r *TalosControlPlaneReconciler) reconcileDelete(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane) (ctrl.Result, error) {
	// Get list of all control plane machines
	ownedMachines, err := r.getControlPlaneMachinesForCluster(ctx, util.ObjectKey(cluster))
	if err != nil {
		r.Log.Error(err, "failed to retrieve control plane machines for cluster")

		return ctrl.Result{}, err
	}

	// If no control plane machines remain, remove the finalizer
	if len(ownedMachines.Items) == 0 {
		removeTalosControlPlaneFinalizers(tcp)
		return ctrl.Result{}, r.Client.Update(ctx, tcp)
	}

	for i := range ownedMachines.Items {
		ownedMachine := &ownedMachines.Items[i]

		// The whole control plane is going away, so etcd membership is not resolved member by
		// member: removing members one at a time during a full teardown is wrong (the last one
		// has nobody to forfeit leadership to) and slow. Release the hook first so it cannot
		// wedge the cascade, exactly like KCP's reconcileDelete does with /kcp-cleanup.
		if err := r.releasePreTerminateHook(ctx, ownedMachine); err != nil {
			r.Log.Error(err, "failed to release the pre-terminate hook", "machine", ownedMachine.Name)

			return ctrl.Result{}, err
		}

		// Already deleting this machine
		if !ownedMachine.ObjectMeta.DeletionTimestamp.IsZero() {
			continue
		}
		// Submit deletion request
		if err := r.Client.Delete(ctx, ownedMachine); err != nil && !apierrors.IsNotFound(err) {
			r.Log.Error(err, "failed to cleanup owned machine")
			return ctrl.Result{}, err
		}
	}

	conditions.Set(tcp, metav1.Condition{
		Type:   string(controlplanev1.ResizedCondition),
		Status: metav1.ConditionFalse,
		Reason: clusterv1.DeletingReason,
	})
	// Requeue the deletion so we can check to make sure machines got cleaned up
	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

func (r *TalosControlPlaneReconciler) getControlPlaneMachinesForCluster(ctx context.Context, cluster client.ObjectKey) (clusterv1.MachineList, error) {
	selector := map[string]string{
		clusterv1.ClusterNameLabel:         cluster.Name,
		clusterv1.MachineControlPlaneLabel: "",
	}

	machineList := clusterv1.MachineList{}
	if err := r.Client.List(
		ctx,
		&machineList,
		client.InNamespace(cluster.Namespace),
		client.MatchingLabels(selector),
	); err != nil {
		return machineList, err
	}

	return machineList, nil
}

func ensureTalosControlPlaneFinalizers(tcp *controlplanev1.TalosControlPlane) bool {
	changed := false

	if !controllerutil.ContainsFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizer) {
		controllerutil.AddFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizer)
		changed = true
	}

	if controllerutil.ContainsFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizerLegacy) {
		controllerutil.RemoveFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizerLegacy)
		changed = true
	}

	return changed
}

func removeTalosControlPlaneFinalizers(tcp *controlplanev1.TalosControlPlane) {
	controllerutil.RemoveFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizer)
	controllerutil.RemoveFinalizer(tcp, controlplanev1.TalosControlPlaneFinalizerLegacy)
}

// logFailureDomainSelection logs the failure domain picked for a new control plane machine, and
// whether the cluster offers enough failure domains to spread the control plane at all.
//
// A control plane which cannot be spread comes from how the infrastructure provider populates the
// cluster failure domains rather than from this controller, and it is next to impossible to
// diagnose from the outside, so it is worth a log line on every machine creation.
func (r *TalosControlPlaneReconciler) logFailureDomainSelection(tcp *controlplanev1.TalosControlPlane, controlPlane *ControlPlane, machine *clusterv1.Machine) {
	logger := r.Log.WithValues("namespace", tcp.Namespace, "talosControlPlane", tcp.Name, "machine", machine.Name)

	if machine.Spec.FailureDomain == "" {
		logger.Info("cluster reports no failure domains, control plane machines will not be spread")

		return
	}

	eligible := failureDomainNames(controlPlane.FailureDomains())

	logger = logger.WithValues("failureDomain", machine.Spec.FailureDomain, "eligibleFailureDomains", eligible)

	logger.Info("picked failure domain for the new control plane machine")

	markedForControlPlane := slices.ContainsFunc(controlPlane.Cluster.Status.FailureDomains, func(failureDomain clusterv1.FailureDomain) bool {
		return ptr.Deref(failureDomain.ControlPlane, false)
	})
	if !markedForControlPlane {
		logger.Info("no failure domain is marked for the control plane, falling back to all cluster failure domains")
	}

	if desiredReplicas := int(tcp.Spec.GetReplicas()); len(eligible) < desiredReplicas {
		logger.Info("fewer control plane failure domains than desired replicas, the control plane cannot be fully spread",
			"desiredReplicas", desiredReplicas)
	}
}

func (r *TalosControlPlaneReconciler) bootControlPlane(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, controlPlane *ControlPlane) (ctrl.Result, error) {
	// Since the cloned resource should eventually have a controller ref for the Machine, we create an
	// OwnerReference here without the Controller field set
	infraCloneOwner := &metav1.OwnerReference{
		APIVersion: controlplanev1.GroupVersion.String(),
		Kind:       "TalosControlPlane",
		Name:       tcp.Name,
		UID:        tcp.UID,
	}

	machineName, err := tcp.Spec.GenerateMachineName(cluster.Name, tcp.Name)
	if err != nil {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesCreatedCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.MachineGenerationFailedReason,
			Message: fmt.Sprintf("Failed to generate machine name: %v", err),
		})

		return ctrl.Result{}, err
	}

	// Clone the infrastructure template. The infrastructureRef is a CAPI v1beta2
	// ContractVersionedObjectReference, so we resolve the concrete APIVersion via
	// contract labels before delegating to external.CreateFromTemplate.
	templateObj, err := external.GetObjectFromContractVersionedRef(ctx, r.Client, tcp.Spec.MachineTemplate.Spec.InfrastructureRef, tcp.Namespace)
	if err != nil {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesCreatedCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.InfrastructureTemplateCloningFailedReason,
			Message: fmt.Sprintf("Failed to retrieve infrastructure template: %v", err),
		})

		// A missing template is a user-recoverable misconfiguration; back off instead of
		// returning the error so the controller does not hot-loop at MaxConcurrentReconciles.
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}

		return ctrl.Result{}, err
	}

	templateRef := corev1.ObjectReference{
		APIVersion: templateObj.GetAPIVersion(),
		Kind:       templateObj.GetKind(),
		Name:       templateObj.GetName(),
		Namespace:  templateObj.GetNamespace(),
	}
	_, infraRef, err := external.CreateFromTemplate(ctx, &external.CreateFromTemplateInput{
		Client:      r.Client,
		TemplateRef: &templateRef,
		Namespace:   tcp.Namespace,
		Name:        machineName,
		OwnerRef:    infraCloneOwner,
		ClusterName: cluster.Name,
		Labels: map[string]string{
			clusterv1.MachineControlPlaneLabel: "",
		},
	})
	if err != nil {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesCreatedCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.InfrastructureTemplateCloningFailedReason,
			Message: fmt.Sprintf("Failed to clone infrastructure template: %v", err),
		})

		return ctrl.Result{}, err
	}

	bootstrapConfig := &tcp.Spec.ControlPlaneConfig.ControlPlaneConfig

	// Clone the bootstrap configuration
	bootstrapRef, err := r.generateTalosConfig(ctx, tcp, machineName, bootstrapConfig)
	if err != nil {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesCreatedCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.BootstrapTemplateCloningFailedReason,
			Message: fmt.Sprintf("Failed to create bootstrap configuration: %v", err),
		})

		return ctrl.Result{}, err
	}

	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      machineName,
			Namespace: tcp.Namespace,
			Labels:    controlPlaneMachineLabelsForCluster(tcp, cluster.Name),
			// Carries the pre-terminate etcd cleanup hook, so the Machine is protected from
			// the moment it exists rather than from the next reconcile.
			Annotations: r.desiredMachineAnnotations(tcp),
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(tcp, controlplanev1.GroupVersion.WithKind("TalosControlPlane")),
			},
		},
		Spec: clusterv1.MachineSpec{
			ClusterName:       cluster.Name,
			Version:           tcp.Spec.Version,
			InfrastructureRef: infraRef,
			ReadinessGates:    copyMachineReadinessGates(tcp.Spec.MachineTemplate.Spec.ReadinessGates),
			Deletion:          buildMachineDeletionSpec(tcp.Spec.MachineTemplate.Spec.Deletion),
			Bootstrap: clusterv1.Bootstrap{
				ConfigRef: *bootstrapRef,
			},
		},
	}

	machine.Spec.FailureDomain = controlPlane.NextFailureDomainForScaleUp(ctx)

	r.logFailureDomainSelection(tcp, controlPlane, machine)

	if err := r.Client.Create(ctx, machine); err != nil {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesCreatedCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.MachineGenerationFailedReason,
			Message: fmt.Sprintf("Failed to create machine: %v", err),
		})

		return ctrl.Result{}, errors.Wrap(err, "Failed to create machine")
	}

	// The Machine replacing a remediated Machine exists, with the remediation recorded on it (see
	// desiredMachineAnnotations): the remediation is complete as far as the TalosControlPlane is
	// concerned, and the next one may start.
	if err := r.clearRemediationInProgress(ctx, tcp); err != nil {
		return ctrl.Result{RequeueAfter: 20 * time.Second}, err
	}

	// The taints follow at once and not on the next reconcile: a taint that is put on a node only
	// when the node is initialized has to be on the Machine before there is a node. They are not
	// part of the create, which would make them the creator's and not taintsFieldManager's. Should
	// this fail, every later reconcile tries again (reconcileMachinesTaints).
	if err := r.reconcileMachineTaints(ctx, tcp, machine); err != nil {
		return ctrl.Result{RequeueAfter: 20 * time.Second}, err
	}

	return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
}

// hasEtcdData reports whether the node the context addresses has an etcd data directory.
func hasEtcdData(ctx context.Context, c *talosclient.Client) (bool, error) {
	list, err := c.LS(ctx, &machineapi.ListRequest{Root: "/var/lib/etcd/member"})
	if err != nil {
		return false, err
	}

	_, err = list.Recv()

	switch {
	case err == nil:
		// any entry at all means the directory exists
		return true, nil
	case errors.Is(err, io.EOF) || talosclient.StatusCode(err) == codes.Canceled:
		return false, nil
	default:
		return false, err
	}
}

func (r *TalosControlPlaneReconciler) generateTalosConfig(ctx context.Context, tcp *controlplanev1.TalosControlPlane, name string, spec *cabptv1.TalosConfigSpec) (*clusterv1.ContractVersionedObjectReference, error) {
	owner := metav1.OwnerReference{
		APIVersion:         controlplanev1.GroupVersion.String(),
		Kind:               "TalosControlPlane",
		Name:               tcp.Name,
		UID:                tcp.UID,
		BlockOwnerDeletion: new(true),
	}

	bootstrapConfig := &cabptv1.TalosConfig{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       tcp.Namespace,
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Spec: *spec,
	}

	if err := r.Client.Create(ctx, bootstrapConfig); err != nil {
		return nil, errors.Wrap(err, "Failed to create bootstrap configuration")
	}

	bootstrapRef := &clusterv1.ContractVersionedObjectReference{
		APIGroup: cabptv1.GroupVersion.Group,
		Kind:     "TalosConfig",
		Name:     bootstrapConfig.GetName(),
	}

	return bootstrapRef, nil
}

func (r *TalosControlPlaneReconciler) updateStatus(ctx context.Context, tcp *controlplanev1.TalosControlPlane, cluster *clusterv1.Cluster) error {
	clusterSelector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			clusterv1.ClusterNameLabel:         cluster.Name,
			clusterv1.MachineControlPlaneLabel: "",
		},
	}

	selector, err := metav1.LabelSelectorAsSelector(clusterSelector)
	if err != nil {
		// Since we are building up the LabelSelector above, this should not fail
		return errors.Wrap(err, "failed to parse label selector")
	}
	// Copy label selector to its status counterpart in string format.
	// This is necessary for CRDs including scale subresources.
	tcp.Status.Selector = selector.String()

	ownedMachines, err := r.getControlPlaneMachinesForCluster(ctx, util.ObjectKey(cluster))
	if err != nil {
		return err
	}

	r.reconcileRemediationStatus(tcp, collections.FromMachineList(&ownedMachines))

	nonDeletingMachines := collections.FromMachineList(&ownedMachines).Filter(collections.Not(collections.HasDeletionTimestamp))
	replicas := int32(nonDeletingMachines.Len())

	// set basic data that does not require interacting with the workload cluster
	tcp.Status.Replicas = new(replicas)
	tcp.Status.ReadyReplicas = ptr.To[int32](0)
	tcp.Status.AvailableReplicas = ptr.To[int32](0)
	tcp.Status.UpToDateReplicas = ptr.To[int32](0)

	// Return early if the deletion timestamp is set, we don't want to try to connect to the workload cluster.
	if !tcp.DeletionTimestamp.IsZero() {
		// What is left of the control plane is still said: it is scaling down to nothing.
		setRolloutConditions(tcp, collections.FromMachineList(&ownedMachines), rolloutReportFrom(ctx))

		return nil
	}

	// A machine that is on its way out still runs its version, so all of them count here, as they
	// do for the Kubeadm control plane: an upgrade is over when the last old machine is gone, not
	// when its deletion was asked for.
	setStatusVersions(tcp, collections.FromMachineList(&ownedMachines))

	controlPlane, err := newControlPlane(ctx, r.Client, cluster, tcp, nonDeletingMachines)
	if err != nil {
		r.Log.Info("failed to compute updated replica status", "error", err)
	} else {

		// Set the v1beta2 UpToDate condition on each owned control plane Machine.
		// Core Machine controller skips UpToDate for stand-alone Machines, so the
		// control plane provider must compute it; otherwise dependent workloads
		// (MachineDeployment rollout gating, Cluster status aggregation) stall.
		if err := controlPlane.reconcileMachineUpToDateConditions(ctx, r.Client); err != nil {
			r.Log.Info("failed to reconcile machine UpToDate conditions", "error", err)
		}
	}

	// RollingOut, ScalingUp and ScalingDown are read from the Machines, the UpToDate conditions just set
	// included, and from what this reconcile found a rollout or a scale operation to be waiting for.
	setRolloutConditions(tcp, collections.FromMachineList(&ownedMachines), rolloutReportFrom(ctx))

	// Count replica states from owned Machine conditions. This is the source of truth and
	// is independent of workload-cluster reachability, so AvailableReplicas / UpToDateReplicas /
	// ReadyReplicas remain consistent with Replicas even when the workload API is unreachable.
	var availableReplicas, upToDateReplicas, readyReplicas int32
	for i := range ownedMachines.Items {
		machine := &ownedMachines.Items[i]
		if !machine.DeletionTimestamp.IsZero() {
			continue
		}
		if conditions.IsTrue(machine, clusterv1.MachineAvailableCondition) {
			availableReplicas++
		}
		if conditions.IsTrue(machine, clusterv1.MachineUpToDateCondition) {
			upToDateReplicas++
		}
		if conditions.IsTrue(machine, clusterv1.MachineReadyCondition) {
			readyReplicas++
		}
	}

	tcp.Status.AvailableReplicas = new(availableReplicas)
	tcp.Status.UpToDateReplicas = new(upToDateReplicas)
	tcp.Status.ReadyReplicas = new(readyReplicas)

	// The Initialized condition always reflects the status field, whatever the probe below finds.
	defer setInitializedCondition(tcp)

	// Like KCP, the control plane is not reported initialized while its only machine is on its way
	// out: the API server may answer in the short window between the deletion being requested and
	// the machine going away, and a control plane initialized with no machine left is one whose
	// replacement can never bootstrap, since bootstrapping only happens before initialization.
	if !ptr.Deref(tcp.Status.Initialization.ControlPlaneInitialized, false) && initializationOnHold(ownedMachines.Items) {
		return nil
	}

	// Probe workload cluster reachability to set Initialized + AvailableCondition. Failure here
	// only suppresses the AvailableCondition; replica counters stay accurate.
	c, err := r.ClusterCache.GetClient(ctx, util.ObjectKey(cluster))
	if err != nil {
		r.Log.Info("failed to get kubeconfig for the cluster", "error", err)

		return nil
	}

	nodeSelector := labels.NewSelector()
	req, err := labels.NewRequirement(constants.LabelNodeRoleControlPlane, selection.Exists, []string{})
	if err != nil {
		return err
	}

	if err := c.List(ctx, &corev1.NodeList{}, &client.ListOptions{LabelSelector: nodeSelector.Add(*req)}); err != nil {
		r.Log.Info("failed to list controlplane nodes", "error", err)

		return nil
	}

	// if we were able to fetch some resources via control plane endpoint,
	// workload cluster control plane endpoint is available
	if !ptr.Deref(tcp.Status.Initialization.ControlPlaneInitialized, false) {
		r.Log.Info("control plane initialized: the API server answers through the control plane endpoint")
	}

	tcp.Status.Initialization.ControlPlaneInitialized = new(true)
	conditions.Set(tcp, metav1.Condition{
		Type:   string(controlplanev1.AvailableCondition),
		Status: metav1.ConditionTrue,
		Reason: controlplanev1.AvailableReason,
	})

	r.Log.Info("ready replicas", "count", readyReplicas)

	return nil
}

// initializationOnHold reports whether the control plane must not be reported initialized yet
// even if its API server answers: when its only machine is being deleted or has been handed
// over for remediation. Like KCP's setControlPlaneInitialized.
func initializationOnHold(machines []clusterv1.Machine) bool {
	if len(machines) != 1 {
		return false
	}

	m := &machines[0]

	return !m.DeletionTimestamp.IsZero() || collections.IsUnhealthyAndOwnerRemediated(m)
}

// setInitializedCondition mirrors status.initialization.controlPlaneInitialized on the
// Initialized condition.
func setInitializedCondition(tcp *controlplanev1.TalosControlPlane) {
	if ptr.Deref(tcp.Status.Initialization.ControlPlaneInitialized, false) {
		conditions.Set(tcp, metav1.Condition{
			Type:   string(controlplanev1.InitializedCondition),
			Status: metav1.ConditionTrue,
			Reason: controlplanev1.InitializedReason,
		})

		return
	}

	conditions.Set(tcp, metav1.Condition{
		Type:    string(controlplanev1.InitializedCondition),
		Status:  metav1.ConditionFalse,
		Reason:  controlplanev1.NotInitializedReason,
		Message: "Waiting for the API server to answer through the control plane endpoint",
	})
}

func (r *TalosControlPlaneReconciler) reconcileExternalReference(ctx context.Context, ref clusterv1.ContractVersionedObjectReference, cluster *clusterv1.Cluster) error {
	if !strings.HasSuffix(ref.Kind, clusterv1.TemplateSuffix) {
		return nil
	}

	obj, err := external.GetObjectFromContractVersionedRef(ctx, r.Client, ref, cluster.Namespace)
	if err != nil {
		return err
	}

	objPatchHelper, err := patch.NewHelper(obj, r.Client)
	if err != nil {
		return err
	}

	obj.SetOwnerReferences(util.EnsureOwnerRef(obj.GetOwnerReferences(), metav1.OwnerReference{
		APIVersion: clusterv1.GroupVersion.String(),
		Kind:       "Cluster",
		Name:       cluster.Name,
		UID:        cluster.UID,
	}))

	return objPatchHelper.Patch(ctx, obj)
}

func (r *TalosControlPlaneReconciler) reconcileKubeconfig(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (ctrl.Result, error) {
	endpoint := cluster.Spec.ControlPlaneEndpoint
	if endpoint.IsZero() {
		return ctrl.Result{}, nil
	}

	clusterName := util.ObjectKey(cluster)
	existingKubeconfig, err := secret.GetFromNamespacedName(ctx, r.Client, clusterName, secret.Kubeconfig)

	switch {
	case apierrors.IsNotFound(err):
		createErr := kubeconfig.CreateSecretWithOwner(
			ctx,
			r.Client,
			clusterName,
			endpoint.String(),
			*metav1.NewControllerRef(tcp, controlplanev1.GroupVersion.WithKind("TalosControlPlane")),
		)
		if createErr != nil {
			if errors.Is(createErr, kubeconfig.ErrDependentCertificateNotFound) {
				r.Log.Info("could not find secret", "secret", secret.ClusterCA, "cluster", clusterName.Name, "namespace", clusterName.Namespace)

				return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
			}

			return ctrl.Result{}, createErr
		}
	case err != nil:
		return ctrl.Result{RequeueAfter: 20 * time.Second}, fmt.Errorf("failed to retrieve kubeconfig Secret for Cluster %q in namespace %q: %w", clusterName.Name, clusterName.Namespace, err)
	default:
		// kubeconfig is already generated
		needsRotation, err := kubeconfig.NeedsClientCertRotation(existingKubeconfig, certs.ClientCertificateRenewalDuration)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to figure out if we need to regenerate cluster client cert: %w", err)
		}

		if !needsRotation {
			return ctrl.Result{}, nil
		}

		r.Log.Info("kubeconfig certificate rotation", "secret", secret.Kubeconfig, "cluster", clusterName.Name, "namespace", clusterName.Namespace)

		err = kubeconfig.RegenerateSecret(ctx, r.Client, existingKubeconfig)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to regenerate kubeconfig: %w", err)
		}
	}

	return ctrl.Result{}, nil
}

// reconcileEtcdMembers removes orphaned etcd members, checks etcd health into the EtcdClusterHealthy condition, and
// returns what the health check recorded on each machine (see etcdHealth.statuses), also when it failed.
func (r *TalosControlPlaneReconciler) reconcileEtcdMembers(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (ctrl.Result, map[string]etcdMachineStatus, error) {
	var errs error
	// Audit the etcd member list to remove any nodes that no longer exist
	if err := r.auditEtcd(ctx, tcp, util.ObjectKey(cluster)); err != nil {
		errs = kerrors.NewAggregate([]error{errs, err})
	}

	health, err := r.etcdHealthcheck(ctx, tcp, machines.Items)
	if err != nil {
		// The reason tells a degraded etcd cluster from one that lost quorum, or could not be inspected.
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.EtcdClusterHealthyCondition),
			Status:  metav1.ConditionFalse,
			Reason:  health.conditionReason(),
			Message: fmt.Sprintf("Failed to perform etcd healthcheck: %v", err),
		})
		errs = kerrors.NewAggregate([]error{errs, err})
	} else {
		conditions.Set(tcp, metav1.Condition{
			Type:   string(controlplanev1.EtcdClusterHealthyCondition),
			Status: metav1.ConditionTrue,
			Reason: controlplanev1.EtcdClusterHealthyReason,
		})
	}

	if errs != nil {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, health.statuses, errs
	}

	return ctrl.Result{}, health.statuses, nil
}

func (r *TalosControlPlaneReconciler) reconcileNodeHealth(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (result ctrl.Result, err error) {
	if err := r.nodesHealthcheck(ctx, tcp, healthCheckable(machines.Items)); err != nil {
		reason := controlplanev1.ControlPlaneComponentsInspectionFailedReason

		var unhealthy *errServiceUnhealthy
		if errors.As(err, &unhealthy) {
			reason = controlplanev1.ControlPlaneComponentsUnhealthyReason
		}

		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.ControlPlaneComponentsHealthyCondition),
			Status:  metav1.ConditionFalse,
			Reason:  reason,
			Message: fmt.Sprintf("Failed to perform control plane healthcheck: %v", err),
		})

		return ctrl.Result{RequeueAfter: 10 * time.Second}, err
	} else {
		conditions.Set(tcp, metav1.Condition{
			Type:   string(controlplanev1.ControlPlaneComponentsHealthyCondition),
			Status: metav1.ConditionTrue,
			Reason: controlplanev1.ControlPlaneComponentsHealthyReason,
		})
	}

	return ctrl.Result{}, nil
}

func (r *TalosControlPlaneReconciler) reconcileConditions(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) (result ctrl.Result, err error) {
	if !conditions.Has(tcp, string(controlplanev1.AvailableCondition)) {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.AvailableCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.WaitingForTalosBootReason,
			Message: "Waiting for Talos to bootstrap",
		})
	}

	if !conditions.Has(tcp, string(controlplanev1.MachinesBootstrapped)) {
		conditions.Set(tcp, metav1.Condition{
			Type:    string(controlplanev1.MachinesBootstrapped),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.WaitingForMachinesReason,
			Message: "Waiting for machines to bootstrap",
		})
	}

	return ctrl.Result{}, nil
}

func (r *TalosControlPlaneReconciler) reconcileMachineTemplateState(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) error {
	desiredLabels := controlPlaneMachineLabelsForCluster(tcp, cluster.Name)
	desiredAnnotations := copyStringMap(tcp.Spec.MachineTemplate.ObjectMeta.Annotations)
	desiredReadinessGates := copyMachineReadinessGates(tcp.Spec.MachineTemplate.Spec.ReadinessGates)
	desiredDeletionSpec := buildMachineDeletionSpec(tcp.Spec.MachineTemplate.Spec.Deletion)

	for i := range machines.Items {
		machine := &machines.Items[i]
		if !machine.DeletionTimestamp.IsZero() {
			continue
		}

		patchHelper, err := patch.NewHelper(machine, r.Client)
		if err != nil {
			return err
		}

		changed := false

		if machine.Labels == nil {
			machine.Labels = map[string]string{}
		}

		for key, value := range desiredLabels {
			if machine.Labels[key] != value {
				machine.Labels[key] = value
				changed = true
			}
		}

		if len(desiredAnnotations) > 0 {
			if machine.Annotations == nil {
				machine.Annotations = map[string]string{}
			}

			for key, value := range desiredAnnotations {
				if machine.Annotations[key] != value {
					machine.Annotations[key] = value
					changed = true
				}
			}
		}

		if !reflect.DeepEqual(machine.Spec.ReadinessGates, desiredReadinessGates) {
			machine.Spec.ReadinessGates = copyMachineReadinessGates(desiredReadinessGates)
			changed = true
		}

		if !reflect.DeepEqual(machine.Spec.Deletion, desiredDeletionSpec) {
			machine.Spec.Deletion = desiredDeletionSpec
			changed = true
		}

		if changed {
			if err := patchHelper.Patch(ctx, machine); err != nil {
				return err
			}
		}
	}

	return nil
}

// reconcileMachinesTaints puts the taints of the machine template on every Machine that is not
// being deleted, and goes on to the next Machine when one fails.
func (r *TalosControlPlaneReconciler) reconcileMachinesTaints(ctx context.Context, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList) error {
	var errs []error

	for i := range machines.Items {
		machine := &machines.Items[i]
		if !machine.DeletionTimestamp.IsZero() {
			continue
		}

		if err := r.reconcileMachineTaints(ctx, tcp, machine); err != nil {
			errs = append(errs, err)
		}
	}

	return kerrors.NewAggregate(errs)
}

// reconcileMachines updates, rolls out and scales the control plane Machines. etcdStatuses is what the etcd health
// check of this reconcile recorded on each Machine, which the scale-up preflight checks consult while a remediation
// is in progress.
func (r *TalosControlPlaneReconciler) reconcileMachines(ctx context.Context, cluster *clusterv1.Cluster, tcp *controlplanev1.TalosControlPlane, machines *clusterv1.MachineList, etcdStatuses map[string]etcdMachineStatus) (res ctrl.Result, err error) {
	logger := r.Log.WithValues("namespace", tcp.Namespace, "talosControlPlane", tcp.Name)

	// If we've made it this far, we can assume that all ownedMachines are up to date
	numMachines := len(machines.Items)
	desiredReplicas := int(tcp.Spec.GetReplicas())

	controlPlane, err := newControlPlane(ctx, r.Client, cluster, tcp, collections.FromMachineList(machines))
	if err != nil {
		return ctrl.Result{}, err
	}

	controlPlane.etcdStatuses = etcdStatuses

	if err := r.reconcileMachineTemplateState(ctx, cluster, tcp, machines); err != nil {
		return ctrl.Result{}, err
	}

	// The taints hold nothing up. A Machine may be refused its taints for good, as every Machine is
	// while Cluster API runs with the MachineTaintPropagation feature gate off and this provider
	// with it on, and a control plane that stopped here could not bootstrap its first machine or
	// replace one it has just remediated. The failure is returned once the rest has had its turn,
	// so the reconcile is retried, and it is recorded on the TalosControlPlane.
	if taintsErr := r.reconcileMachinesTaints(ctx, tcp, machines); taintsErr != nil {
		r.recordEvent(tcp, corev1.EventTypeWarning, "MachineTaintsNotApplied", "ReconcileTaints", taintsErr.Error())

		defer func() {
			err = kerrors.NewAggregate([]error{err, taintsErr})
		}()
	}

	// The first machine is bootstrapped as soon as it can be reached, before anything else is
	// considered: nothing can register a node, join etcd or pass the preflight checks until it
	// runs etcd and the API server. It is the Talos counterpart of `kubeadm init` running on
	// KCP's first machine, which KCP waits for through the same preflight checks.
	if numMachines > 0 {
		if result, err := r.reconcileBootstrap(ctx, tcp, machines.Items); err != nil || !result.IsZero() {
			return result, err
		}
	}

	outdated := controlPlane.MachinesNeedingRollout()

	// Offer outdated machines to the in-place update extension first. It claims the one it
	// is updating and names the ones that have to be replaced; everything else waits. The
	// rollout path only ever sees what it names, so a machine is never replaced while
	// another is being updated in place.
	decision, err := r.reconcileInPlaceUpdates(ctx, tcp, controlPlane, outdated)
	if err != nil {
		return ctrl.Result{}, err
	}

	// An update that was put off for something no object reports the end of is looked at again.
	defer func() {
		if err == nil {
			res = requeueForRecheck(res, decision)
		}
	}()

	if hold := decision.hold; hold != nil {
		// The extension was asked about a machine and its answer is to do nothing yet: it has not decided, or it
		// allows neither an in-place update nor a replacement. The machine waits like any other outdated machine
		// that is neither claimed nor rolled out, and the control plane comes back when the extension is to be
		// asked again.
		logger.Info("rollout of an outdated machine is on hold", "machine", hold.machine, "reason", hold.reason, "retryAfter", hold.retryAfter)
		markRolloutHold(controlPlane.TCP, hold)

		rolloutReportFrom(ctx).hold = hold

		defer func() {
			if err == nil {
				res = requeueForHold(res, hold)
			}
		}()
	}

	if len(decision.claimed) > 0 {
		// A machine is being updated in place. Like KubeadmControlPlane, the control plane waits for that to
		// complete before it does anything else to its machines: the node may go down any moment, and neither
		// another update nor a change of the etcd membership, which is what adding or removing a machine comes to,
		// may meet it down. The update ends with a change to the Machine, which brings the control plane back.
		waiting := outdated.Difference(decision.claimed)
		updating := decision.claimed.Names()
		slices.Sort(updating)

		logger.Info("waiting for machines to be updated in place", "machines", updating, "outdated", waiting.Names())
		message := fmt.Sprintf("Updating %s in place", strings.Join(updating, ", "))
		if len(waiting) > 0 {
			message += fmt.Sprintf(" (%d replicas with outdated spec waiting)", len(waiting))
		}

		conditions.Set(controlPlane.TCP, metav1.Condition{
			Type:    string(controlplanev1.MachinesSpecUpToDateCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.InPlaceUpdateInProgressReason,
			Message: message,
		})

		return ctrl.Result{}, nil
	}

	needRollout := decision.rollout

	if len(needRollout) > 0 {
		logger.Info("rolling out control plane machines", "needRollout", needRollout.Names())
		conditions.Set(controlPlane.TCP, metav1.Condition{
			Type:    string(controlplanev1.MachinesSpecUpToDateCondition),
			Status:  metav1.ConditionFalse,
			Reason:  controlplanev1.RollingUpdateInProgressReason,
			Message: fmt.Sprintf("Rolling %d replicas with outdated spec (%d replicas up to date)", len(needRollout), len(controlPlane.Machines)-len(outdated)),
		})

		return r.upgradeControlPlane(ctx, cluster, tcp, controlPlane, needRollout)
	} else if len(outdated) == 0 {
		if conditions.Has(controlPlane.TCP, string(controlplanev1.MachinesSpecUpToDateCondition)) {
			conditions.Set(controlPlane.TCP, metav1.Condition{
				Type:   string(controlplanev1.MachinesSpecUpToDateCondition),
				Status: metav1.ConditionTrue,
				Reason: controlplanev1.MachinesSpecUpToDateReason,
			})
		}
	}

	switch {
	// We are creating the first replica
	case numMachines < desiredReplicas && numMachines == 0:
		return r.initializeControlPlane(ctx, cluster, tcp, controlPlane)
	// We are scaling up
	case numMachines < desiredReplicas && numMachines > 0:
		return r.scaleUpControlPlane(ctx, cluster, tcp, controlPlane)
	// We are scaling down
	case numMachines > desiredReplicas:
		if decision.hold != nil {
			// The scale down picks its own machine to delete, and may pick the one on hold: that would be the
			// replacement the extension did not allow, or has not decided about. Like KubeadmControlPlane, no
			// machine is taken away until the hold is over.
			logger.Info("not scaling down while the rollout of a machine is on hold", "machine", decision.hold.machine, "reason", decision.hold.reason)

			return ctrl.Result{}, nil
		}

		res, err = r.scaleDownControlPlane(ctx, tcp, controlPlane, collections.Machines{})
		if err != nil {
			if res.RequeueAfter > 0 {
				logger.Info("failed to scale down control plane", "error", err)

				return res, nil
			}
		}

		return res, err
	default:
		if conditions.Has(tcp, string(controlplanev1.MachinesAllReadyCondition)) {
			conditions.Set(tcp, metav1.Condition{
				Type:   string(controlplanev1.ResizedCondition),
				Status: metav1.ConditionTrue,
				Reason: controlplanev1.ResizedReason,
			})
		}

		conditions.Set(tcp, metav1.Condition{
			Type:   string(controlplanev1.MachinesCreatedCondition),
			Status: metav1.ConditionTrue,
			Reason: controlplanev1.MachinesCreatedReason,
		})
	}

	return ctrl.Result{}, nil
}

func controlPlaneMachineLabelsForCluster(tcp *controlplanev1.TalosControlPlane, clusterName string) map[string]string {
	labels := copyStringMap(tcp.Spec.MachineTemplate.ObjectMeta.Labels)
	if labels == nil {
		labels = map[string]string{}
	}

	labels[clusterv1.ClusterNameLabel] = clusterName
	labels[clusterv1.MachineControlPlaneLabel] = ""
	labels[clusterv1.MachineControlPlaneNameLabel] = mustFormatValue(tcp.Name)

	return labels
}

func mustFormatValue(str string) string {
	if len(validation.IsValidLabelValue(str)) == 0 {
		return str
	}

	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(str))

	return fmt.Sprintf("%x", hasher.Sum32())
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}

	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}

	return out
}

func copyMachineReadinessGates(in []clusterv1.MachineReadinessGate) []clusterv1.MachineReadinessGate {
	if len(in) == 0 {
		return nil
	}

	out := make([]clusterv1.MachineReadinessGate, len(in))
	copy(out, in)

	return out
}

func buildMachineDeletionSpec(deletion controlplanev1.TalosControlPlaneMachineTemplateDeletionSpec) clusterv1.MachineDeletionSpec {
	return clusterv1.MachineDeletionSpec{
		NodeDrainTimeoutSeconds:        copyInt32Pointer(deletion.NodeDrainTimeoutSeconds),
		NodeVolumeDetachTimeoutSeconds: copyInt32Pointer(deletion.NodeVolumeDetachTimeoutSeconds),
		NodeDeletionTimeoutSeconds:     copyInt32Pointer(deletion.NodeDeletionTimeoutSeconds),
	}
}

func copyInt32Pointer(in *int32) *int32 {
	if in == nil {
		return nil
	}

	out := *in
	return &out
}

func patchTalosControlPlane(ctx context.Context, patchHelper *patch.Helper, tcp *controlplanev1.TalosControlPlane, opts ...patch.Option) error {
	// Always update the readyCondition by summarizing the state of other conditions.
	if err := conditions.SetSummaryCondition(
		tcp,
		tcp,
		clusterv1.ReadyCondition,
		conditions.ForConditionTypes{
			string(controlplanev1.MachinesCreatedCondition),
			string(controlplanev1.ResizedCondition),
			string(controlplanev1.MachinesAllReadyCondition),
			string(controlplanev1.AvailableCondition),
			string(controlplanev1.MachinesBootstrapped),
		},
	); err != nil {
		return errors.Wrap(err, "failed to set summary Ready condition")
	}

	opts = append(opts,
		patch.WithOwnedConditions{Conditions: []string{
			string(controlplanev1.MachinesCreatedCondition),
			string(clusterv1.ReadyCondition),
			string(controlplanev1.ResizedCondition),
			string(controlplanev1.MachinesAllReadyCondition),
			string(controlplanev1.AvailableCondition),
			string(controlplanev1.MachinesBootstrapped),
			string(controlplanev1.RemediatingCondition),
			string(controlplanev1.InitializedCondition),
			controlplanev1.RollingOutCondition,
			controlplanev1.ScalingUpCondition,
			controlplanev1.ScalingDownCondition,
			clusterv1.PausedCondition,
		}},
	)

	// Patch the object, ignoring conflicts on the conditions owned by this controller.
	return patchHelper.Patch(
		ctx,
		tcp,
		opts...,
	)
}
