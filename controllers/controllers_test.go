// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	bootstrapv1 "github.com/siderolabs/cluster-api-bootstrap-provider-talos/api/v1beta2"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/stretchr/testify/suite"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/secret"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	controlplanev1 "github.com/siderolabs/cluster-api-control-plane-provider-talos/api/v1beta2"
	"github.com/siderolabs/cluster-api-control-plane-provider-talos/controllers"
)

type ControllersSuite struct {
	suite.Suite

	machineServices map[string]*machineService

	// machineServicesMu guards machineServices against the updaters adding to it while a
	// reconcile reads it (see anyMachineBootstrapped).
	machineServicesMu sync.Mutex
	secretsBundle     *secrets.Bundle
	ctx               context.Context
	cancel            context.CancelFunc
}

func (suite *ControllersSuite) SetupSuite() {
	var err error

	suite.ctx, suite.cancel = context.WithTimeout(context.Background(), time.Minute*10)

	suite.secretsBundle, err = secrets.NewBundle(secrets.NewFixedClock(time.Now()), config.TalosVersionCurrent)
	suite.Require().NoError(err)

	suite.machineServices = map[string]*machineService{}
}

func (suite *ControllersSuite) TearDownSuite() {
	suite.cancel()
}

func (suite *ControllersSuite) startMachineServer() (*machineService, string) {
	machineService, machineAddress, err := startMachineServer(suite.ctx, suite.secretsBundle)
	suite.Require().NoError(err)

	suite.machineServicesMu.Lock()
	suite.machineServices[machineAddress] = machineService
	suite.machineServicesMu.Unlock()

	return machineService, machineAddress
}

func (suite *ControllersSuite) TestClusterToTalosControlPlane() {
	g := NewWithT(suite.T())
	fakeClient := newFakeClient()

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})
	cluster.Spec = clusterv1.ClusterSpec{
		ControlPlaneRef: clusterv1.ContractVersionedObjectReference{
			APIGroup: controlplanev1.GroupVersion.Group,
			Kind:     "TalosControlPlane",
			Name:     "tcp-foo",
		},
	}

	expectedResult := []ctrl.Request{
		{
			NamespacedName: client.ObjectKey{
				Namespace: cluster.Namespace,
				Name:      cluster.Spec.ControlPlaneRef.Name},
		},
	}

	r := newReconciler(fakeClient)

	got := r.ClusterToTalosControlPlane(context.Background(), cluster)
	g.Expect(got).To(Equal(expectedResult))
}

func (suite *ControllersSuite) TestClusterToTalosControlPlaneNoControlPlane() {
	g := NewWithT(suite.T())
	fakeClient := newFakeClient()

	r := newReconciler(fakeClient)

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})

	got := r.ClusterToTalosControlPlane(context.Background(), cluster)
	g.Expect(got).To(BeNil())
}

func (suite *ControllersSuite) TestClusterToTalosControlPlaneOtherControlPlane() {
	g := NewWithT(suite.T())
	fakeClient := newFakeClient()

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})
	cluster.Spec = clusterv1.ClusterSpec{
		ControlPlaneRef: clusterv1.ContractVersionedObjectReference{
			APIGroup: controlplanev1.GroupVersion.Group,
			Kind:     "OtherControlPlane",
			Name:     "other-foo",
		},
	}

	r := &controllers.TalosControlPlaneReconciler{
		Client:    fakeClient,
		APIReader: fakeClient,
	}

	got := r.ClusterToTalosControlPlane(context.Background(), cluster)
	g.Expect(got).To(BeNil())
}

func (suite *ControllersSuite) TestReconcilePaused() {
	g := NewWithT(suite.T())

	clusterName := "foo"

	// Test: cluster is paused and tcp is not
	cluster := newCluster(&types.NamespacedName{Namespace: metav1.NamespaceDefault, Name: clusterName})
	cluster.Spec.Paused = new(true)
	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: metav1.NamespaceDefault,
			Name:      clusterName,
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "Cluster",
					APIVersion: clusterv1.GroupVersion.String(),
					Name:       clusterName,
				},
			},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{
			Version: "v1.16.6",
			MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Kind:     "GenericInfrastructureMachineTemplate",
						APIGroup: "infrastructure.cluster.x-k8s.io",
						Name:     "paused-template",
					},
				},
			},
		},
	}
	tcp.Default(suite.T().Context(), tcp)
	_, err := tcp.ValidateCreate(suite.T().Context(), tcp)
	g.Expect(err).To(Succeed())
	fakeClient := newFakeClient(tcp.DeepCopy(), cluster.DeepCopy())
	r := newReconciler(fakeClient)

	_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())

	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(metav1.NamespaceDefault))).To(Succeed())
	g.Expect(machineList.Items).To(BeEmpty())

	// Test: tcp is paused and cluster is not
	cluster.Spec.Paused = new(false)
	tcp.ObjectMeta.Annotations = map[string]string{}
	tcp.ObjectMeta.Annotations[clusterv1.PausedAnnotation] = "paused"
	_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
}

func (suite *ControllersSuite) TestReconcileClusterNoEndpoints() {
	g := NewWithT(suite.T())

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})
	cluster.Status.Initialization = clusterv1.ClusterInitializationStatus{
		InfrastructureProvisioned: new(true),
	}

	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      "foo",
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "Cluster",
					APIVersion: clusterv1.GroupVersion.String(),
					Name:       cluster.Name,
				},
			},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{
			Version: "v1.16.6",
			MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Kind:     "UnknownInfraMachine",
						APIGroup: "test.example.com",
						Name:     "foo",
					},
				},
			},
		},
	}

	tcp.Default(suite.T().Context(), tcp)
	_, err := tcp.ValidateCreate(suite.T().Context(), tcp)
	g.Expect(err).To(Succeed())

	ca := corev1.Secret{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Secret",
			APIVersion: corev1.SchemeGroupVersion.Version,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo-ca",
			Namespace: "default",
		},
		Data: map[string][]byte{
			"talosconfig": make([]byte, 0),
		},
	}

	tcp.Status.Conditions = []metav1.Condition{notPaused()}
	fakeClient := newFakeClient(tcp.DeepCopy(), cluster.DeepCopy(), ca.DeepCopy())
	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	// this first requeue is to add finalizer
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(r.Client.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

	result, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())

	g.Expect(result).To(Equal(ctrl.Result{Requeue: false, RequeueAfter: 20 * time.Second}))
	g.Expect(r.Client.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())

	// Always expect that the Finalizer is set on the passed in resource
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

	g.Expect(tcp.Status.Selector).NotTo(BeEmpty())

	_, err = secret.GetFromNamespacedName(suite.ctx, fakeClient, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: "foo"}, secret.ClusterCA)
	g.Expect(err).NotTo(HaveOccurred())

	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(metav1.NamespaceDefault))).To(Succeed())
	g.Expect(machineList.Items).To(BeEmpty())
}

func (suite *ControllersSuite) TestReconcileInfrastructureReadyConditionFalse() {
	g := NewWithT(suite.T())

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})
	cluster.Spec = clusterv1.ClusterSpec{
		ControlPlaneEndpoint: clusterv1.APIEndpoint{
			Host: "test.local",
			Port: 9999,
		},
	}
	cluster.Status.Initialization = clusterv1.ClusterInitializationStatus{
		InfrastructureProvisioned: new(true),
	}
	// The InfrastructureReady condition may go back to false while control plane
	// machines are still bootstrapping; it must not block reconciliation.
	conditions.Set(cluster, metav1.Condition{
		Type:   clusterv1.ClusterInfrastructureReadyCondition,
		Status: metav1.ConditionFalse,
		Reason: "LoadBalancerNotReady",
	})

	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      "foo",
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "Cluster",
					APIVersion: clusterv1.GroupVersion.String(),
					Name:       cluster.Name,
				},
			},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{
			Version: "v1.16.6",
			MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Kind:     "UnknownInfraMachine",
						APIGroup: "test.example.com",
						Name:     "foo",
					},
				},
			},
		},
	}

	tcp.Default(suite.T().Context(), tcp)
	_, err := tcp.ValidateCreate(suite.T().Context(), tcp)
	g.Expect(err).To(Succeed())

	tcp.Status.Conditions = []metav1.Condition{notPaused()}
	fakeClient := newFakeClient(tcp.DeepCopy(), cluster.DeepCopy())
	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	// the first pass must proceed past the infrastructure gate and add the finalizer
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(r.Client.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))
}

func (suite *ControllersSuite) TestReconcileInfrastructureNotProvisioned() {
	g := NewWithT(suite.T())

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: metav1.NamespaceDefault})
	cluster.Spec = clusterv1.ClusterSpec{
		ControlPlaneEndpoint: clusterv1.APIEndpoint{
			Host: "test.local",
			Port: 9999,
		},
	}
	// A true InfrastructureReady condition alone must not unblock reconciliation
	// while status.initialization.infrastructureProvisioned is unset.
	conditions.Set(cluster, metav1.Condition{
		Type:   clusterv1.ClusterInfrastructureReadyCondition,
		Status: metav1.ConditionTrue,
		Reason: clusterv1.ReadyReason,
	})

	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      "foo",
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "Cluster",
					APIVersion: clusterv1.GroupVersion.String(),
					Name:       cluster.Name,
				},
			},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{
			Version: "v1.16.6",
			MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Kind:     "UnknownInfraMachine",
						APIGroup: "test.example.com",
						Name:     "foo",
					},
				},
			},
		},
	}

	tcp.Default(suite.T().Context(), tcp)
	_, err := tcp.ValidateCreate(suite.T().Context(), tcp)
	g.Expect(err).To(Succeed())

	tcp.Status.Conditions = []metav1.Condition{notPaused()}
	fakeClient := newFakeClient(tcp.DeepCopy(), cluster.DeepCopy())
	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{RequeueAfter: 20 * time.Second}))
	g.Expect(r.Client.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(BeEmpty())
}

func (suite *ControllersSuite) TestReconcileCreatesMachineFromMachineTemplateContract() {
	fakeClient := newFakeClient()

	cluster, tcp, _ := suite.setupCluster(fakeClient, "test-machine-template-contract", ptr.To[int32](1))

	g := NewWithT(suite.T())

	patchHelper, err := patch.NewHelper(tcp, fakeClient)
	g.Expect(err).To(BeNil())

	tcp.Spec.MachineTemplate = controlplanev1.TalosControlPlaneMachineTemplate{
		ObjectMeta: clusterv1.ObjectMeta{
			Labels: map[string]string{
				"example.siderolabs.dev/control-plane": "true",
			},
			Annotations: map[string]string{
				"example.siderolabs.dev/annotation": "present",
			},
		},
		Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
			InfrastructureRef: tcp.Spec.MachineTemplate.Spec.InfrastructureRef,
			ReadinessGates: []clusterv1.MachineReadinessGate{
				{ConditionType: "APIServerReady"},
			},
			Deletion: controlplanev1.TalosControlPlaneMachineTemplateDeletionSpec{
				NodeDrainTimeoutSeconds:        ptr.To[int32](30),
				NodeVolumeDetachTimeoutSeconds: ptr.To[int32](40),
				NodeDeletionTimeoutSeconds:     ptr.To[int32](50),
			},
			Taints: []clusterv1.MachineTaint{
				{Key: "example.siderolabs.dev/dedicated", Effect: corev1.TaintEffectNoSchedule, Propagation: clusterv1.MachineTaintPropagationOnInitialization},
			},
		},
	}
	g.Expect(patchHelper.Patch(suite.ctx, tcp)).To(Succeed())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{}))

	result, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())

	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())
	g.Expect(machineList.Items).To(HaveLen(1))

	machine := machineList.Items[0]
	g.Expect(machine.Labels["example.siderolabs.dev/control-plane"]).To(Equal("true"))
	g.Expect(machine.Annotations["example.siderolabs.dev/annotation"]).To(Equal("present"))
	// Every control plane Machine is born with the pre-terminate etcd cleanup hook.
	g.Expect(machine.Annotations).To(HaveKey(controllers.PreTerminateHookCleanupAnnotation))
	g.Expect(machine.Labels[clusterv1.ClusterNameLabel]).To(Equal(cluster.Name))
	g.Expect(machine.Labels[clusterv1.MachineControlPlaneLabel]).To(Equal(""))
	g.Expect(machine.Labels[clusterv1.MachineControlPlaneNameLabel]).NotTo(BeEmpty())
	g.Expect(machine.Spec.ReadinessGates).To(Equal(tcp.Spec.MachineTemplate.Spec.ReadinessGates))
	// A taint that is only put on a node when the node is initialized has to be on the Machine
	// before there is a node: it is written with the Machine, not on a later reconcile.
	g.Expect(machine.Spec.Taints).To(Equal(tcp.Spec.MachineTemplate.Spec.Taints))
	g.Expect(machine.Spec.Deletion.NodeDrainTimeoutSeconds).To(HaveValue(Equal(int32(30))))
	g.Expect(machine.Spec.Deletion.NodeVolumeDetachTimeoutSeconds).To(HaveValue(Equal(int32(40))))
	g.Expect(machine.Spec.Deletion.NodeDeletionTimeoutSeconds).To(HaveValue(Equal(int32(50))))
	g.Expect(machine.Spec.InfrastructureRef.Name).To(Equal(machine.Name))
	g.Expect(machine.Spec.Bootstrap.ConfigRef).NotTo(BeNil())
	g.Expect(machine.Spec.Bootstrap.ConfigRef.Name).To(Equal(machine.Name))

	g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Status.UpToDateReplicas).To(HaveValue(BeEquivalentTo(1)))
}

func (suite *ControllersSuite) TestReconcileCreatesMachineFromCustomMachineNamingStrategy() {
	fakeClient := newFakeClient()

	cluster, tcp, _ := suite.setupCluster(fakeClient, "test-machine-naming-strategy", ptr.To[int32](1))

	g := NewWithT(suite.T())

	patchHelper, err := patch.NewHelper(tcp, fakeClient)
	g.Expect(err).To(BeNil())

	tcp.Spec.MachineNamingStrategy = &controlplanev1.MachineNamingStrategy{
		Template: "{{ .cluster.name }}-control-plane-{{ .random }}",
	}
	g.Expect(patchHelper.Patch(suite.ctx, tcp)).To(Succeed())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{}))

	result, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())

	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())
	g.Expect(machineList.Items).To(HaveLen(1))

	machine := machineList.Items[0]
	g.Expect(machine.Name).To(HavePrefix(cluster.Name + "-control-plane-"))
	g.Expect(machine.Spec.InfrastructureRef.Name).To(Equal(machine.Name))
	g.Expect(machine.Spec.Bootstrap.ConfigRef).NotTo(BeNil())
	g.Expect(machine.Spec.Bootstrap.ConfigRef.Name).To(Equal(machine.Name))
}

func (suite *ControllersSuite) TestReconcileMigratesLegacyFinalizer() {
	fakeClient := newFakeClient()

	cluster, tcp, _ := suite.setupCluster(fakeClient, "test-migrate-legacy-finalizer", ptr.To[int32](1))

	g := NewWithT(suite.T())

	patchHelper, err := patch.NewHelper(tcp, fakeClient)
	g.Expect(err).To(BeNil())

	tcp.Finalizers = []string{controlplanev1.TalosControlPlaneFinalizerLegacy}
	g.Expect(patchHelper.Patch(suite.ctx, tcp)).To(Succeed())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{}))

	g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))
	g.Expect(tcp.Finalizers).NotTo(ContainElement(controlplanev1.TalosControlPlaneFinalizerLegacy))
}

func (suite *ControllersSuite) TestReconcileInitializeControlPlane() {
	fakeClient := newFakeClient()

	cluster, tcp, infrastructureMachineTemplate := suite.setupCluster(fakeClient, "test-reconcile-init", nil)

	g := NewWithT(suite.T())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	// this first requeue is to add finalizer
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(r.APIReader.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

	machineService, machineAddress := suite.startMachineServer()

	m, n := createMachineNodePair("foo-machine1", cluster, tcp, true, machineAddress)
	g.Expect(fakeClient.Create(suite.ctx, m)).To(Succeed())
	g.Expect(fakeClient.Create(suite.ctx, n)).To(Succeed())

	g.Expect(createSecrets(suite.ctx, fakeClient, cluster, suite.secretsBundle, machineAddress))

	// fake etcd service state running
	machineService.setServiceListResponse(&machine.ServiceListResponse{
		Messages: []*machine.ServiceList{
			{
				Services: []*machine.ServiceInfo{
					{
						Id:    "etcd",
						State: "running",
						Events: &machine.ServiceEvents{
							Events: []*machine.ServiceEvent{
								{
									Msg:   "running",
									State: "Running",
								},
							},
						},
						Health: &machine.ServiceHealth{
							Healthy: true,
						},
					},
				},
			},
		},
	})

	// fake etcd members list
	machineService.setEtcdMembersResponse(&machine.EtcdMemberListResponse{
		Messages: []*machine.EtcdMembers{
			{
				Members: []*machine.EtcdMember{
					{
						Id:       1,
						Hostname: "foo-machine1",
					},
				},
			},
		},
	})

	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		suite.markMachinesReady(g, fakeClient, cluster.Namespace)
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())
		// Expect the referenced infrastructure template to have a Cluster Owner Reference.
		g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(infrastructureMachineTemplate), infrastructureMachineTemplate)).To(Succeed())
		g.Expect(infrastructureMachineTemplate.GetOwnerReferences()).To(ContainElement(metav1.OwnerReference{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Cluster",
			Name:       cluster.Name,
			UID:        cluster.UID,
		}))

		// Always expect that the Finalizer is set on the passed in resource
		g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

		g.Expect(tcp.Status.Selector).NotTo(BeEmpty())
		g.Expect(tcp.Status.Replicas).To(HaveValue(BeEquivalentTo(1)))
		g.Expect(tcp.Status.UpToDateReplicas).To(HaveValue(BeEquivalentTo(1)))
		g.Expect(conditions.IsTrue(tcp, string(controlplanev1.AvailableCondition))).To(BeTrue())
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(1)))

		machineList := &clusterv1.MachineList{}
		g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())
		g.Expect(machineList.Items).To(HaveLen(1))

		machine := machineList.Items[0]
		g.Expect(machine.Name).To(HavePrefix(tcp.Name))
	}, time.Second).Should(Succeed())
}

func (suite *ControllersSuite) TestRollingUpdate() {
	fakeClient := newFakeClient()

	cluster, tcp, infrastructureMachineTemplate := suite.setupCluster(fakeClient, "test-rolling-update", ptr.To[int32](2))

	g := NewWithT(suite.T())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	// this first requeue is to add finalizer
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(r.APIReader.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

	var eg errgroup.Group

	ctx, cancel := context.WithTimeout(suite.ctx, time.Minute)
	defer cancel()

	// background loop that maintains the state of Talos API responses, adds node refs and addresses to the machine, creates node response
	// it basically adjusts the state to be consistent for a running and healthy cluster
	eg.Go(func() error {
		suite.runUpdater(ctx, fakeClient, cluster)

		return nil
	})

	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		suite.markMachinesReady(g, fakeClient, cluster.Namespace)
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())
		// Expect the referenced infrastructure template to have a Cluster Owner Reference.
		g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(infrastructureMachineTemplate), infrastructureMachineTemplate)).To(Succeed())
		g.Expect(infrastructureMachineTemplate.GetOwnerReferences()).To(ContainElement(metav1.OwnerReference{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Cluster",
			Name:       cluster.Name,
			UID:        cluster.UID,
		}))

		// Always expect that the Finalizer is set on the passed in resource
		g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

		g.Expect(tcp.Status.Selector).NotTo(BeEmpty())
		g.Expect(tcp.Status.Replicas).To(HaveValue(BeEquivalentTo(2)))
		g.Expect(tcp.Status.UpToDateReplicas).To(HaveValue(BeEquivalentTo(2)))
		g.Expect(conditions.IsTrue(tcp, string(controlplanev1.AvailableCondition))).To(BeTrue())
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(2)))

		machineList := &clusterv1.MachineList{}
		g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())
		g.Expect(machineList.Items).To(HaveLen(2))

		machine := machineList.Items[0]
		g.Expect(machine.Name).To(HavePrefix(tcp.Name))

		// A control plane at rest says so in the conditions Cluster API reads from it.
		expectAtRest(g, tcp)
	}, time.Second).Should(Succeed())

	patchHelper, err := patch.NewHelper(tcp, fakeClient)
	tcp.Spec.Version = "v1.25.4"

	g.Expect(err).To(BeNil())
	g.Expect(patchHelper.Patch(suite.ctx, tcp)).To(Succeed())

	// The rollout shows in the RollingOut condition, with the reason the machines give.
	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())

		rollingOut := conditions.Get(tcp, controlplanev1.RollingOutCondition)
		g.Expect(rollingOut).NotTo(BeNil())
		g.Expect(rollingOut.Status).To(Equal(metav1.ConditionTrue))
		g.Expect(rollingOut.Message).To(ContainSubstring("not up-to-date replicas"))
		g.Expect(rollingOut.Message).To(ContainSubstring("* Version"))
	}, 10*time.Second).Should(Succeed())

	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		suite.markMachinesReady(g, fakeClient, cluster.Namespace)
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(2)))

		machines := suite.getMachines(fakeClient, cluster)
		for _, machine := range machines {
			g.Expect(machine.Spec.Version).To(BeEquivalentTo(tcp.Spec.Version))
		}

		// And is over when the last machine is replaced and the surplus one is gone.
		expectAtRest(g, tcp)
	}, time.Minute).Should(Succeed())

	for _, machine := range suite.getMachines(fakeClient, cluster) {
		talosconfig := &bootstrapv1.TalosConfig{}

		g.Expect(fakeClient.Get(suite.ctx, client.ObjectKey{Name: machine.Spec.Bootstrap.ConfigRef.Name, Namespace: machine.Namespace}, talosconfig)).NotTo(HaveOccurred())

		// The typed read above follows this file's import. This one names the version: the one
		// the README asks the bootstrap provider to serve.
		written := &unstructured.Unstructured{}
		written.SetAPIVersion("bootstrap.cluster.x-k8s.io/v1beta2")
		written.SetKind("TalosConfig")
		g.Expect(fakeClient.Get(suite.ctx, client.ObjectKeyFromObject(talosconfig), written)).To(Succeed())

		patchHelper, err := patch.NewHelper(talosconfig, fakeClient)
		talosconfig.Spec.TalosVersion = "v1.5.0"

		g.Expect(err).To(BeNil())
		g.Expect(patchHelper.Patch(suite.ctx, talosconfig)).To(Succeed())
	}

	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		suite.markMachinesReady(g, fakeClient, cluster.Namespace)
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(2)))

		machines := suite.getMachines(fakeClient, cluster)
		for _, machine := range machines {
			g.Expect(machine.Spec.Version).To(BeEquivalentTo(tcp.Spec.Version))
		}
	}, time.Minute).Should(Succeed())

	cancel()
	g.Expect(eg.Wait()).To(Succeed())
}

func (suite *ControllersSuite) TestUppercaseHostnames() {
	fakeClient := newFakeClient()

	cluster, tcp, infrastructureMachineTemplate := suite.setupCluster(fakeClient, "test-uppercase-hostnames", ptr.To[int32](3))

	g := NewWithT(suite.T())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	// this first requeue is to add finalizer
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(r.APIReader.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
	g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

	var eg errgroup.Group

	ctx, cancel := context.WithTimeout(suite.ctx, time.Minute)
	defer cancel()

	// background loop that maintains the state of Talos API responses, adds node refs and addresses to the machine, creates node response
	// it basically adjusts the state to be consistent for a running and healthy cluster
	eg.Go(func() error {
		suite.runUpdater(ctx, fakeClient, cluster)

		return nil
	})

	g.Eventually(func(g Gomega) {
		_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		suite.markMachinesReady(g, fakeClient, cluster.Namespace)
		g.Expect(r.APIReader.Get(suite.ctx, client.ObjectKey{Name: tcp.Name, Namespace: tcp.Namespace}, tcp)).To(Succeed())
		// Expect the referenced infrastructure template to have a Cluster Owner Reference.
		g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(infrastructureMachineTemplate), infrastructureMachineTemplate)).To(Succeed())
		g.Expect(infrastructureMachineTemplate.GetOwnerReferences()).To(ContainElement(metav1.OwnerReference{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Cluster",
			Name:       cluster.Name,
			UID:        cluster.UID,
		}))

		// Always expect that the Finalizer is set on the passed in resource
		g.Expect(tcp.Finalizers).To(ContainElement(controlplanev1.TalosControlPlaneFinalizer))

		g.Expect(tcp.Status.Selector).NotTo(BeEmpty())
		g.Expect(tcp.Status.Replicas).To(HaveValue(BeEquivalentTo(3)))
		g.Expect(tcp.Status.Versions).To(Equal([]clusterv1.StatusVersion{{Version: tcp.Spec.Version, Replicas: 3}}))
		g.Expect(tcp.Status.Version).To(HaveValue(Equal(tcp.Spec.Version))) //nolint:staticcheck // the deprecated field is still reported.
		g.Expect(tcp.Status.UpToDateReplicas).To(HaveValue(BeEquivalentTo(3)))
		g.Expect(conditions.IsTrue(tcp, string(controlplanev1.AvailableCondition))).To(BeTrue())
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(3)))

		machineList := &clusterv1.MachineList{}
		g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())
		g.Expect(machineList.Items).To(HaveLen(3))

		machine := machineList.Items[0]
		g.Expect(machine.Name).To(HavePrefix(tcp.Name))
	}, time.Second).Should(Succeed())

	cancel()
	g.Expect(eg.Wait()).To(Succeed())

	time.Sleep(time.Second * 1)

	_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})

	removedMachines := map[uint64]any{}

	for _, m := range suite.getMachines(fakeClient, cluster) {
		ms, ok := suite.machineServices[m.Status.Addresses[0].Address]
		g.Expect(ok).To(BeTrue())

		for k := range ms.getEtcdRemoveMemberRequests() {
			removedMachines[k] = struct{}{}
		}
	}

	g.Expect(len(removedMachines)).To(BeEquivalentTo(0), "unexpected etcd remove member requests count was called")
}

// A node can only register once the bootstrapped machine runs etcd and the API server, which
// the simulated infrastructure of the other tests glosses over by handing every Machine a Node
// the moment it exists. With that dependency modelled, the first machine has to be bootstrapped
// before the scale-up preflight checks can ever pass, and it has to be bootstrapped exactly once.
func (suite *ControllersSuite) TestBootstrapsTheFirstMachineBeforeScalingUp() {
	fakeClient := newFakeClient()
	cluster, tcp, _ := suite.setupCluster(fakeClient, "test-bootstrap-first", ptr.To[int32](3))

	g := NewWithT(suite.T())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	// The workload API server only answers once a node was bootstrapped, which is what makes the
	// control plane initialized; the fake cluster cache would otherwise answer from the start.
	r.ClusterCache = &bootstrapGatedClusterCache{
		ClusterCache: r.ClusterCache,
		ready:        func() bool { return suite.anyMachineBootstrapped(fakeClient, cluster) },
	}

	// The first reconcile adds the finalizer; the second creates the first machine, with
	// nothing else to go on: that is the machine that has to be bootstrapped.
	result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result).To(Equal(ctrl.Result{}))

	_, err = r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
	g.Expect(err).NotTo(HaveOccurred())

	initial := suite.getMachines(fakeClient, cluster)
	g.Expect(initial).To(HaveLen(1), "the control plane is initialized with a single machine")
	first := initial[0].Name

	var eg errgroup.Group

	ctx, cancel := context.WithTimeout(suite.ctx, time.Minute)
	defer cancel()

	eg.Go(func() error {
		suite.runBootstrapAwareUpdater(ctx, fakeClient, cluster)

		return nil
	})

	g.Eventually(func(g Gomega) {
		_, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())

		suite.markMachinesReady(g, fakeClient, cluster.Namespace)

		g.Expect(r.APIReader.Get(suite.ctx, util.ObjectKey(tcp), tcp)).To(Succeed())
		g.Expect(tcp.Status.Replicas).To(HaveValue(BeEquivalentTo(3)))
		g.Expect(tcp.Status.ReadyReplicas).To(HaveValue(BeEquivalentTo(3)))
	}, 15*time.Second).Should(Succeed())

	cancel()
	g.Expect(eg.Wait()).To(Succeed())

	machines := suite.getMachines(fakeClient, cluster)
	g.Expect(machines).To(HaveLen(3))

	g.Expect(tcp.Status.Bootstrapped).To(BeTrue())
	g.Expect(tcp.Status.BootstrappedMachine).To(Equal(first), "the first machine is the bootstrapped one")
	g.Expect(conditions.IsTrue(tcp, string(controlplanev1.MachinesBootstrapped))).To(BeTrue())
	g.Expect(conditions.IsTrue(tcp, string(controlplanev1.InitializedCondition))).To(BeTrue())

	bootstrapCalls := 0

	for _, m := range machines {
		ms, ok := suite.machineServices[m.Status.Addresses[0].Address]
		g.Expect(ok).To(BeTrue())

		calls := ms.getBootstrapCalls()
		bootstrapCalls += calls

		if m.Name == first {
			g.Expect(calls).To(Equal(1), "the first machine receives the bootstrap request")
		} else {
			g.Expect(calls).To(BeZero(), "a joining machine is never bootstrapped")
		}
	}

	g.Expect(bootstrapCalls).To(Equal(1))
}

// expectAtRest expects the conditions of a control plane that is neither rolling out nor
// changing the number of its machines.
func expectAtRest(g Gomega, tcp *controlplanev1.TalosControlPlane) {
	for conditionType, reason := range map[string]string{
		controlplanev1.RollingOutCondition:  controlplanev1.NotRollingOutReason,
		controlplanev1.ScalingUpCondition:   controlplanev1.NotScalingUpReason,
		controlplanev1.ScalingDownCondition: controlplanev1.NotScalingDownReason,
	} {
		condition := conditions.Get(tcp, conditionType)
		g.Expect(condition).NotTo(BeNil(), conditionType)
		g.Expect(condition.Status).To(Equal(metav1.ConditionFalse), "%s: %s", conditionType, condition.Message)
		g.Expect(condition.Reason).To(Equal(reason), conditionType)
	}
}

// bootstrapGatedClusterCache refuses workload cluster clients until ready reports true, the way a
// real workload API server cannot be reached before a node was bootstrapped.
type bootstrapGatedClusterCache struct {
	clustercache.ClusterCache

	ready func() bool
}

func (c *bootstrapGatedClusterCache) GetClient(ctx context.Context, cluster client.ObjectKey) (client.Client, error) {
	if !c.ready() {
		return nil, errors.New("the workload API server does not answer: no node was bootstrapped")
	}

	return c.ClusterCache.GetClient(ctx, cluster)
}

// anyMachineBootstrapped reports whether the fake Talos node of any of the cluster's machines
// received a bootstrap request. Nodes of other tests are not looked at.
func (suite *ControllersSuite) anyMachineBootstrapped(fakeClient client.Client, cluster *clusterv1.Cluster) bool {
	machineList := &clusterv1.MachineList{}
	if err := fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace)); err != nil {
		return false
	}

	suite.machineServicesMu.Lock()
	defer suite.machineServicesMu.Unlock()

	for _, m := range machineList.Items {
		for _, addr := range m.Status.Addresses {
			if ms, ok := suite.machineServices[addr.Address]; ok && ms.getBootstrapCalls() > 0 {
				return true
			}
		}
	}

	return false
}

// runBootstrapAwareUpdater plays the infrastructure and the nodes: a machine gets an address as
// soon as it exists, but registers a node only once some machine received the bootstrap request,
// as real nodes can only register with an API server that runs.
func (suite *ControllersSuite) runBootstrapAwareUpdater(ctx context.Context, fakeClient client.Client, cluster *clusterv1.Cluster) {
	g := NewWithT(suite.T())

	ticker := time.NewTicker(time.Millisecond * 100)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			machines := suite.getMachines(fakeClient, cluster)

			bootstrapped := false

			for _, machine := range machines {
				if len(machine.Status.Addresses) == 0 {
					continue
				}

				if ms, ok := suite.machineServices[machine.Status.Addresses[0].Address]; ok && ms.getBootstrapCalls() > 0 {
					bootstrapped = true
				}
			}

			for _, machine := range machines {
				if len(machine.Status.Addresses) == 0 {
					_, address := suite.startMachineServer()

					patchHelper, err := patch.NewHelper(&machine, fakeClient)
					g.Expect(err).To(BeNil())

					machine.Status.Addresses = []clusterv1.MachineAddress{{Address: address, Type: clusterv1.MachineInternalIP}}

					g.Expect(patchHelper.Patch(suite.ctx, &machine)).To(Succeed())

					// The cluster secrets exist after the first machine; the endpoints the
					// provider dials come from the machine addresses, not from the secret.
					_ = createSecrets(suite.ctx, fakeClient, cluster, suite.secretsBundle, address)

					continue
				}

				if !machine.Status.NodeRef.IsDefined() {
					if !bootstrapped {
						continue
					}

					patchHelper, err := patch.NewHelper(&machine, fakeClient)
					g.Expect(err).To(BeNil())

					machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: machine.Name}

					g.Expect(patchHelper.Patch(suite.ctx, &machine)).To(Succeed())
					g.Expect(fakeClient.Create(ctx, createNode(&machine, true))).To(Succeed())
				}

				address := machine.Status.Addresses[0].Address

				suite.setEtcdRunning(address)
				suite.updateEtcdMembers(fakeClient, cluster)
				suite.addBootEvents(fakeClient, cluster)
			}
		}
	}
}

func (suite *ControllersSuite) runUpdater(ctx context.Context, fakeClient client.Client, cluster *clusterv1.Cluster) {
	g := NewWithT(suite.T())

	ticker := time.NewTicker(time.Millisecond * 100)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			machines := suite.getMachines(fakeClient, cluster)
			for _, machine := range machines {
				if len(machine.Status.Addresses) == 0 {
					_, address := suite.startMachineServer()

					patchHelper, err := patch.NewHelper(&machine, fakeClient)
					machine.Status.Addresses = []clusterv1.MachineAddress{
						{
							Address: address,
							Type:    clusterv1.MachineInternalIP,
						},
					}
					machine.Status.NodeRef = clusterv1.MachineNodeReference{
						Name: machine.Name,
					}

					g.Expect(err).To(BeNil())
					g.Expect(patchHelper.Patch(suite.ctx, &machine)).To(Succeed())

					g.Expect(fakeClient.Create(ctx, createNode(&machine, true))).To(Succeed())

					g.Expect(createSecrets(suite.ctx, fakeClient, cluster, suite.secretsBundle, address))
				}

				address := machine.Status.Addresses[0].Address

				suite.setEtcdRunning(address)
				suite.updateEtcdMembers(fakeClient, cluster)
				suite.addBootEvents(fakeClient, cluster)
			}
		}
	}
}

func (suite *ControllersSuite) getMachines(fakeClient client.Client, cluster *clusterv1.Cluster) []clusterv1.Machine {
	g := NewWithT(suite.T())
	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(cluster.Namespace))).To(Succeed())

	return machineList.Items
}

// markMachinesReady stamps MachineReadyCondition=True on all owned Machines, simulating the
// core Machine controller which is not running in the fake-client suite. The TalosControlPlane
// status loop now derives ReadyReplicas from this condition rather than from workload-cluster
// Node listings.
func (suite *ControllersSuite) markMachinesReady(g Gomega, fakeClient client.Client, namespace string) {
	machineList := &clusterv1.MachineList{}
	g.Expect(fakeClient.List(suite.ctx, machineList, client.InNamespace(namespace))).To(Succeed())

	for i := range machineList.Items {
		m := &machineList.Items[i]
		// Only mark machines that runUpdater has finished provisioning (addresses populated).
		// Otherwise post-Eventually code paths that index Status.Addresses[0] panic on machines
		// the updater goroutine has not yet caught up to.
		if len(m.Status.Addresses) == 0 {
			continue
		}
		if conditions.IsTrue(m, clusterv1.MachineReadyCondition) {
			continue
		}
		patchHelper, err := patch.NewHelper(m, fakeClient)
		g.Expect(err).To(Succeed())
		conditions.Set(m, metav1.Condition{
			Type:   clusterv1.MachineReadyCondition,
			Status: metav1.ConditionTrue,
			Reason: clusterv1.MachineReadyReason,
		})
		conditions.Set(m, metav1.Condition{
			Type:   clusterv1.MachineAvailableCondition,
			Status: metav1.ConditionTrue,
			Reason: clusterv1.MachineAvailableReason,
		})
		g.Expect(patchHelper.Patch(suite.ctx, m)).To(Succeed())
	}
}

func (suite *ControllersSuite) updateEtcdMembers(fakeClient client.Client, cluster *clusterv1.Cluster) {
	g := NewWithT(suite.T())

	machines := suite.getMachines(fakeClient, cluster)

	members := make([]*machine.EtcdMember, 0, len(machines))

	for id, m := range machines {
		members = append(members, &machine.EtcdMember{
			Id:       uint64(id),
			Hostname: strings.ToUpper(m.Name),
		})
	}

	for _, m := range machines {
		if len(m.Status.Addresses) == 0 {
			continue
		}

		ms, ok := suite.machineServices[m.Status.Addresses[0].Address]
		g.Expect(ok).To(BeTrue())

		ms.setEtcdMembersResponse(&machine.EtcdMemberListResponse{
			Messages: []*machine.EtcdMembers{
				{
					Members: members,
				},
			},
		})
	}
}

func (suite *ControllersSuite) addBootEvents(fakeClient client.Client, cluster *clusterv1.Cluster) {
	g := NewWithT(suite.T())

	machines := suite.getMachines(fakeClient, cluster)

	bootDoneEvents := map[string][]*machine.SequenceEvent{}

	for _, m := range machines {
		bootDoneEvents[m.Name] = []*machine.SequenceEvent{
			{
				Sequence: "boot",
				Action:   machine.SequenceEvent_START,
			}, {
				Sequence: "boot",
				Action:   machine.SequenceEvent_STOP,
			},
		}
	}

	for _, m := range machines {
		if len(m.Status.Addresses) == 0 {
			continue
		}

		ms, ok := suite.machineServices[m.Status.Addresses[0].Address]
		g.Expect(ok).To(BeTrue())

		ms.resetSequenceEvents()

		for name, events := range bootDoneEvents {
			g.Expect(ms.addSequenceEvents(name, events...)).To(Succeed())
		}
	}
}

func (suite *ControllersSuite) setEtcdRunning(address string) {
	g := NewWithT(suite.T())

	ms, ok := suite.machineServices[address]
	g.Expect(ok).To(BeTrue())

	ms.setServiceListResponse(
		&machine.ServiceListResponse{
			Messages: []*machine.ServiceList{
				{
					Services: []*machine.ServiceInfo{
						{
							Id:    "etcd",
							State: "running",
							Events: &machine.ServiceEvents{
								Events: []*machine.ServiceEvent{
									{
										Msg:   "running",
										State: "Running",
									},
								},
							},
							Health: &machine.ServiceHealth{
								Healthy: true,
							},
						},
					},
				},
			},
		})
}

func (suite *ControllersSuite) setupCluster(fakeClient client.Client, ns string, replicas *int32) (*clusterv1.Cluster, *controlplanev1.TalosControlPlane, *unstructured.Unstructured) {
	t := suite.T()

	setup := func(t *testing.T, g *WithT) *corev1.Namespace {
		t.Helper()

		t.Log("Creating the namespace")

		ns := &corev1.Namespace{
			TypeMeta: metav1.TypeMeta{
				APIVersion: corev1.SchemeGroupVersion.Version,
				Kind:       "Namespace",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name: ns,
			},
		}

		g.Expect(fakeClient.Create(suite.ctx, ns)).To(Succeed())

		return ns
	}

	g := NewWithT(t)
	namespace := setup(t, g)

	cluster := newCluster(&types.NamespacedName{Name: "foo", Namespace: namespace.Name})
	cluster.Spec = clusterv1.ClusterSpec{
		ControlPlaneEndpoint: clusterv1.APIEndpoint{
			Host: "test.local",
			Port: 9999,
		},
	}
	g.Expect(fakeClient.Create(suite.ctx, cluster)).To(Succeed())
	patchHelper, err := patch.NewHelper(cluster, fakeClient)
	g.Expect(err).To(BeNil())
	cluster.Status.Initialization = clusterv1.ClusterInitializationStatus{
		InfrastructureProvisioned: new(true),
	}
	g.Expect(patchHelper.Patch(suite.ctx, cluster)).To(Succeed())

	genericInfrastructureMachineTemplateCRD := untypedCRD(schema.GroupVersionKind{
		Group:   "infrastructure.cluster.x-k8s.io",
		Version: "v1beta1",
		Kind:    "GenericInfrastructureMachineTemplate",
	})
	g.Expect(fakeClient.Create(suite.ctx, genericInfrastructureMachineTemplateCRD)).To(Succeed())

	genericInfrastructureMachineTemplate := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"kind":       "GenericInfrastructureMachineTemplate",
			"apiVersion": "infrastructure.cluster.x-k8s.io/v1beta1",
			"metadata": map[string]interface{}{
				"name":      "infra-foo",
				"namespace": cluster.Namespace,
			},
			"spec": map[string]interface{}{
				"template": map[string]interface{}{
					"spec": map[string]interface{}{
						"hello": "world",
					},
				},
			},
		},
	}
	g.Expect(fakeClient.Create(suite.ctx, genericInfrastructureMachineTemplate)).To(Succeed())

	tcp := &controlplanev1.TalosControlPlane{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      "foo",
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "Cluster",
					APIVersion: clusterv1.GroupVersion.String(),
					Name:       cluster.Name,
					UID:        cluster.UID,
				},
			},
		},
		Spec: controlplanev1.TalosControlPlaneSpec{
			Replicas: replicas,
			Version:  "v1.16.6",
			MachineTemplate: controlplanev1.TalosControlPlaneMachineTemplate{
				Spec: controlplanev1.TalosControlPlaneMachineTemplateSpec{
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						Kind:     genericInfrastructureMachineTemplate.GetKind(),
						APIGroup: genericInfrastructureMachineTemplate.GroupVersionKind().Group,
						Name:     genericInfrastructureMachineTemplate.GetName(),
					},
				},
			},
			ControlPlaneConfig: controlplanev1.ControlPlaneConfig{},
			RolloutStrategy: &controlplanev1.RolloutStrategy{
				Type: "RollingUpdate",
				RollingUpdate: &controlplanev1.RollingUpdate{
					MaxSurge: &intstr.IntOrString{
						IntVal: 1,
					},
				},
			},
		},
		Status: controlplanev1.TalosControlPlaneStatus{Conditions: []metav1.Condition{notPaused()}},
	}
	g.Expect(fakeClient.Create(suite.ctx, tcp)).To(Succeed())

	return cluster, tcp, genericInfrastructureMachineTemplate
}

func TestSuite(t *testing.T) {
	suite.Run(t, &ControllersSuite{})
}

// A paused cluster is looked at again after a fixed interval, not through the rate limiter.
func (suite *ControllersSuite) TestReconcileRequeuesAPausedClusterAfterAFixedInterval() {
	g := NewWithT(suite.T())

	fakeClient := newFakeClient()
	cluster, tcp, _ := suite.setupCluster(fakeClient, "test-paused", nil)

	g.Expect(fakeClient.Get(suite.ctx, util.ObjectKey(cluster), cluster)).To(Succeed())
	cluster.Spec.Paused = new(true)
	g.Expect(fakeClient.Update(suite.ctx, cluster)).To(Succeed())

	r := newReconciler(fakeClient, withCluster(util.ObjectKey(cluster)))

	// The paused check runs before the finalizer is added, so one reconcile is enough, and the
	// answer is the same on the pass that records the pause as on the ones that find it recorded.
	for range 2 {
		result, err := r.Reconcile(suite.ctx, ctrl.Request{NamespacedName: util.ObjectKey(tcp)})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result).To(Equal(ctrl.Result{RequeueAfter: 20 * time.Second}))
	}
}
