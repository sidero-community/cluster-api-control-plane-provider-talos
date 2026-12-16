# cluster-api-control-plane-provider-talos

<!-- textlint-disable -->
> [!CAUTION]
> Sidero Labs is no longer actively developing Cluster API Control Plane Provider Talos.
>
> For an alternative, please see [Omni](https://github.com/siderolabs/omni.git).
>
> Unless you have an existing support contract covering Cluster API Control Plane Provider Talos, all support will be provided by the community (including questions in our Slack workspace).
<!-- textlint-enable -->

## Intro

The Cluster API Control Plane Provider Talos (CACPPT) is a project by [Sidero Labs](https://www.SideroLabs.com/) that provides a [Cluster API](https://github.com/kubernetes-sigs/cluster-api)(CAPI) control plane provider for use in deploying Talos Linux-based Kubernetes nodes across any environment.
Given some basic info, this provider will generate control plane configurations for a given cluster and reconcile the necessary custom resources for CAPI to pick up the generated data.

## Corequisites

There are a few corequisites and assumptions that go into using this project:

- [Cluster API](https://github.com/kubernetes-sigs/cluster-api)
- [Cluster API Bootstrap Provider Talos](https://github.com/sidero-community/cluster-api-bootstrap-provider-talos)
- [Cluster API Provider Metal](https://github.com/siderolabs/cluster-api-provider-metal) (optional)

## Compatibility with Cluster API and Kubernetes Versions

This provider's versions are compatible with the following versions of Cluster API:

|                                              | v1alpha3 (v0.3) | v1alpha4 (v0.4) | v1beta1 (v1.x) | v1beta2 (v1.12+) |
| -------------------------------------------- | --------------- | --------------- | -------------- | ---------------- |
| Control Plane Provider Talos v1alpha3 (v0.2) | ✓               |                 |                |                  |
| Control Plane Provider Talos v1alpha3 (v0.3) |                 | ✓               |                |                  |
| Control Plane Provider Talos v1alpha3 (v0.4) |                 |                 | ✓              |                  |
| Control Plane Provider Talos v1alpha3 (v0.5) |                 |                 | ✓              |                  |
| Control Plane Provider Talos v1alpha3 (v0.6) |                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.7) |                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.8) |                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.9) |                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.10)|                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.11)|                 |                 |                | ✓                |
| Control Plane Provider Talos v1alpha3 (v0.12)|                 |                 |                | ✓                |
| Control Plane Provider Talos v1beta2 (v0.13) |                 |                 |                | ✓                |

The `v0.6.x`, `v0.7.x`, `v0.8.x`, `v0.9.x`, `v0.10.x`, `v0.11.x` and `v0.12.x` release series target the Cluster API `v1beta2` contract (CAPI core `v1.12+`; `v0.8.x` and `v0.9.x` are built against `v1.14.2`, `v0.10.x`, `v0.11.x` and `v0.12.x` against `v1.14.3`, which adds Kubernetes 1.37 for management and workload clusters).
The `v0.13.x` series targets the same contract and is built against CAPI `v1.15.0`.
Released `v0.5.x` artifacts remain on `v1beta1`; `config/metadata/metadata.yaml` advertises the `v0.6` series as `v1beta2`.

The `v0.8.x` series drops `spec.controlPlaneConfig.init` (deprecated since v0.4.0) and the
`status.deprecated.v1beta1` block; v1alpha3 clients still see the old-shape status, derived from
the v1beta2 fields (until `v0.13.x`, which no longer serves `v1alpha3`).

The `v0.9.x` series follows the Kubeadm Control Plane provider's machine lifecycle (see
[Machine deletion and etcd](#machine-deletion-and-etcd)) and removes the
`--enable-machine-pre-terminate-hook` flag: the hook is always on.

The `v0.10.x` series remediates control plane machines that a `MachineHealthCheck` hands over
(see [Remediation](#remediation)) and adds `spec.remediation`; it is built against CAPI `v1.14.3`
and controller-runtime `v0.25`.

The `v0.11.x` series checks the control plane static pods (kube-apiserver, kube-controller-manager,
kube-scheduler) as part of the control plane health check, holds the next in-place update until
they are ready on the other machines, and remediates a machine in the middle of its own in-place
update; it requires the bootstrap provider `v0.10.0` or later for the latter. From `v0.11.1`, a
machine whose infrastructure template rotated is also offered for an in-place update, when the
provider-set fields of its InfraMachine kind are known (TinkerbellMachine: `hardwareName`, plus
the contract's `providerID`). Its InfraMachine is rebuilt from the current template with those
fields kept, the update extension decides whether the change can be absorbed, and a declined
change is a replacement as before. The `UpToDate` condition of an outdated control plane
machine now says which check it fails.

The `v0.12.x` series accepts `restrictJoin` in `controlPlaneConfig.controlplane`, which ties
joining Kubernetes to a living Cluster API Machine; it requires the bootstrap provider `v0.11.0`
or later.

The `v0.13.x` series is built against CAPI `v1.15.0`, adds the API version
`controlplane.cluster.x-k8s.io/v1beta2` and stops serving `v1alpha3` (see
[API versions](#api-versions)); it requires the bootstrap provider `v0.13.0` or later.

This provider's versions are able to install and manage the following versions of Kubernetes:

|                                              | v1.16 | v1.17 | v1.18 | v1.19 | v1.20 | v1.21 | v1.22 | v1.23 | v1.24 | v1.25 | v1.26 | v1.27 | v1.28 | v1.29 | v1.30 | v1.31 | v1.32 | v1.33 | v1.34 | v1.35 | v1.36 | v1.37 |
| -------------------------------------------  | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| Control Plane Provider Talos v1alpha3 (v0.2) | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.3) | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.4) |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.5) |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.6) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.7) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.8) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.9) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.10)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.11)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.12)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1beta2 (v0.13) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |

This provider's versions are compatible with the following versions of Talos:

|                                              | v0.11 | v0.12  | v0.13 | v0.14 | v1.0  | v1.1  | v1.2  | v1.3  | v1.4  | v1.5  | v1.6  | v1.7  | v1.8  | v1.9  | v1.10 | v1.11 | v1.12 | v1.13 | v1.14 |
| -------------------------------------------- | ----- | ------ | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| Control Plane Provider Talos v1alpha3 (v0.2) | ✓     | ✓      |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.3) | ✓     | ✓      | ✓     |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.4) | ✓     | ✓      | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |       |       |       |       |       |       |       |       |       |       |
| Control Plane Provider Talos v1alpha3 (v0.5) |       |        |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.6) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.7) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     |       |
| Control Plane Provider Talos v1alpha3 (v0.8) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.9) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.10)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.11)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1alpha3 (v0.12)|       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |
| Control Plane Provider Talos v1beta2 (v0.13) |       |        |       |       |       |       |       |       |       |       |       |       |       |       | ✓     | ✓     | ✓     | ✓     | ✓     | ✓     |

### API versions

The provider serves `TalosControlPlane` and `TalosControlPlaneTemplate` in two API versions:

| API version | Cluster API contract | Notes |
| ----------- | -------------------- | ----- |
| `controlplane.cluster.x-k8s.io/v1beta2` | v1beta2 | The version objects are stored in, and the one Cluster API works with. Use it for new manifests. |
| `controlplane.cluster.x-k8s.io/v1beta1` | v1beta2 | The same `spec` as `v1beta2`; existing manifests keep working unchanged. Its `status` has no `versions`, and does not tell a count of zero `replicas` or `readyReplicas` from a count that was never reported. |
| `controlplane.cluster.x-k8s.io/v1alpha3` | | The upstream shape of `TalosControlPlane`. Not served from v0.13 on: the API server refuses a manifest that names it. |

An upgrade to a release that has `v1beta2` needs no change to existing objects, and defaulting and
validation apply to every version. When it starts, the provider also looks after its own
CustomResourceDefinitions: objects that are still stored in an API version that is no longer the
storage version are rewritten in the current one, and field ownership recorded for an API version
that is no longer served is cleaned up. `--skip-crd-migration-phases=StorageVersionMigration,CleanupManagedFields` turns
off either step, or both.

The machine configuration under `spec.controlPlaneConfig.controlplane` is the bootstrap provider's
`TalosConfigSpec`, and each API version here takes it from the bootstrap provider's API version of
the same name: `v1beta2` from `bootstrap.cluster.x-k8s.io/v1beta2`, `v1beta1` from `v1beta1`.
The provider also reads and writes the TalosConfigs of its machines as
`bootstrap.cluster.x-k8s.io/v1beta2`. It therefore needs a bootstrap provider that serves that API
version, which is `v0.13.0` or later: upgrade the bootstrap provider first, or both together. Next to a bootstrap provider
that does not serve it, the control plane provider cannot read or create a TalosConfig: it stops
updating the status of its TalosControlPlanes, and neither adds, replaces nor updates a machine,
until the bootstrap provider is upgraded.

`v1alpha3`, the upstream shape, is no longer served from v0.13 on. Before upgrading, change every
`TalosControlPlane` manifest that still names `controlplane.cluster.x-k8s.io/v1alpha3` to
`v1beta1`, which v0.12 serves as well, or to `v1beta2` after the upgrade. The reference to the
infrastructure template is written differently there: `spec.infrastructureTemplate` with an
`apiVersion` becomes `spec.machineTemplate.spec.infrastructureRef` with `apiGroup`, `kind` and
`name`. Objects that exist need nothing: they are stored in a newer version already, whichever
version they were written in. The version stays in the CRD, unserved, with its conversion.

The reason is server-side apply. `v1alpha3` has no place for most of the `spec` and carried the
rest in an annotation, and while a field manager that had written through `v1alpha3` was on a
TalosControlPlane (`kubectl get taloscontrolplane <name> -o yaml --show-managed-fields` shows
each manager with its `apiVersion`), an apply could not take such a field away: the API server
converts the object to every version a field manager wrote in and back to work out what to
remove, and the field returned from the annotation. The taints of the machine template that a
Cluster with a managed topology sets were among them. With the version unserved, the provider
takes those field managers off the objects when it starts, and an apply removes what it leaves
out again.

A field that only such a field manager had set has no owner afterwards. `kubectl apply`, Helm,
Cluster API's managed topology and anything else that sends the whole object are not affected. A
server-side apply of a part of an object is: when it leaves out the last field it owned in a
struct, the API server removes the struct, and the fields without an owner in it go too. Apply
the whole object once after the upgrade and its fields have an owner again.

## Building and Installing

This control plane provider can be installed with clusterctl:

```bash
clusterctl init -c talos -b talos -i <infra-provider-of-choice>
```

If you encounter the following error, this is caused by a rename of our GitHub org from `talos-systems` to `siderolabs`.

```bash
$ clusterctl init -b talos -c talos -i sidero
Fetching providers
Error: failed to get provider components for the "talos" provider: target namespace can't be defaulted. Please specify a target namespace
```

This can be worked around by adding the following to `~/.cluster-api/clusterctl.yaml` and rerunning the init command:

```yaml
providers:
  - name: "talos"
    url: "https://github.com/sidero-community/cluster-api-bootstrap-provider-talos/releases/latest/bootstrap-components.yaml"
    type: "BootstrapProvider"
  - name: "talos"
    url: "https://github.com/sidero-community/cluster-api-control-plane-provider-talos/releases/latest/control-plane-components.yaml"
    type: "ControlPlaneProvider"
  - name: "sidero"
    url: "https://github.com/siderolabs/sidero/releases/latest/infrastructure-components.yaml"
    type: "InfrastructureProvider"
```

If you are going to use this provider as part of Sidero management plane, please refer to [Sidero Docs](https://www.sidero.dev/docs/v0.4/getting-started/install-clusterapi/)
on how to install and configure it.

This project can be built simply by running `make release` from the root directory.
Building requires Go 1.26+ (the `v0.8.x` and `v0.9.x` series depend on CAPI `v1.14.2` / controller-runtime `v0.24`, `v0.10.x`, `v0.11.x` and `v0.12.x` on CAPI `v1.14.3` / controller-runtime `v0.25`, `v0.13.x` on CAPI `v1.15.0` / controller-runtime `v0.25`).
Doing so will create a file called `_out/control-plane-components.yaml`.
If you wish, you can tweak settings by editing the release yaml.
This file can then be installed into your management cluster with `kubectl apply -f _out/control-plane-components.yaml`.

Note that CACPPT should be deployed as part of a set of controllers for Cluster API.
You will need at least the upstream CAPI components, the Talos bootstrap provider, and an infrastructure provider for v1beta2 CAPI capabilities.

CACPPT plays the following role in the whole Cluster API architecture:

![Cluster API CACPPT](/docs/images/cacppt.png)

## Usage

### Supported Templates

You can use recommended [Cluster API templates](https://github.com/talos-systems/cluster-api-templates) provided by Sidero Labs.

It contains templates for `AWS` and `GCP`, which are verified by the integration tests.

### Creating Your Own Templates

If you wish to craft your own manifests, here is some important info.

CACPPT supports two API types:

- `TalosControlPlane` for direct control plane resources.
- `TalosControlPlaneTemplate` for ClusterClass / managed topology.

You can create YAML definitions of a `TalosControlPlane` and `kubectl apply` them as part of a larger CAPI cluster deployment.
Below is a bare-minimum example.

A basic config:

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1beta2
kind: TalosControlPlane
metadata:
  name: talos-cp
spec:
  version: v1.31.0
  replicas: 1
  machineNamingStrategy:
    template: "{{ .talosControlPlane.name }}-{{ .random }}"
  machineTemplate:
    spec:
      infrastructureRef:
        apiGroup: infrastructure.cluster.x-k8s.io
        kind: DockerMachineTemplate
        name: talos-cp-machine-template
  controlPlaneConfig:
    controlplane:
      generateType: controlplane
      strategicPatches:
        - |
          machine:
            install:
              disk: /dev/sda
```

Direct `TalosControlPlane` resources must reference an infrastructure machine template via
`spec.machineTemplate.spec.infrastructureRef`.
See your infrastructure provider for how to craft the referenced machine template.

`spec.machineNamingStrategy` controls the names used for control plane `Machine` objects.
The corresponding infrastructure machine and Talos bootstrap config reuse the same name.
If you omit the field, the default template is `{{ .talosControlPlane.name }}-{{ .random }}`.
Custom templates must include `{{ .random }}` and can use:

- `.cluster.name`
- `.talosControlPlane.name`
- `.random`

`strategicPatches` is an array of strings.
Each patch must be passed as a YAML string, typically via a block scalar (`- |`), not as an inline object.

Note the generateType mentioned above.
This is a required value in the spec for both controlplane and worker ("join") nodes.
For a no-frills control plane config, you can simply specify `controlplane` depending on each config section.
When creating a `TalosControlPlane` this way, you can retrieve the generated Talos client config from the corresponding `TalosConfig` object after creation, for example with `kubectl get talosconfig talos-cp-xxxx -o jsonpath='{.status.talosConfig}'`.

If you wish to do something more complex, we allow for the ability to supply an entire Talos machine config file to the resource.
This can be done by setting `controlPlaneConfig.controlplane.generateType` to `none` and specifying a `data` field.
This config file can be generated with `talosctl gen config` and then edited to supply the various options you may desire.
When you provide `data` this way, the bootstrap provider uses the supplied Talos machine configuration as-is instead of generating one for you.

`controlPlaneConfig.controlplane` accepts every field of the bootstrap provider's `TalosConfigSpec`, including `imageFactory`: the Talos Image Factory schematic (extensions, extra kernel arguments, overlay, bootloader) the control plane machines install and upgrade with. The bootstrap provider registers the schematic and renders the installer image from it (an `UnattendedInstallConfig` document from Talos 1.14, `machine.install.image` before); see its README for the field reference. Changing the block rolls the control plane like any other `controlPlaneConfig` change.

It also accepts `restrictJoin` (bootstrap provider v0.11 or later), which ties joining Kubernetes to a living Cluster API Machine: each control plane machine's kubelet registers its Node with the Machine's UID as a label, and an admission policy the bootstrap provider keeps in the workload cluster only admits living Machines. Control plane machines keep the cluster-wide bootstrap token, which they define. Without it, a cluster whose workers set `restrictJoin` admits control plane machines by the name of their existing Node, and the policy only warns while a new control plane machine joins. See "Restricting which machines can join" in the bootstrap provider's README.

`resetOnDelete` is part of the bootstrap provider's spec as well, and so the field is accepted here. The bootstrap provider resets worker machines only, so a control plane machine is deleted as it would be without the field. Setting or clearing it is still a `controlPlaneConfig` change, and rolls the control plane like any other.

An example of a more complex config:

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1beta2
kind: TalosControlPlane
metadata:
  name: talos-0
  labels:
    cluster.x-k8s.io/cluster-name: talos
spec:
  controlPlaneConfig:
    controlplane:
      generateType: none
      data: |
        version: v1alpha1
        machine:
          type: controlplane
        cluster:
          token: xxxxxx
        ...
```

When you manage the full machine configuration yourself, you should also keep track of the Talos client configuration you generated alongside it.


### ClusterClass / managed topology

For managed topology, define a `TalosControlPlaneTemplate` and reference it from a `ClusterClass`.
These examples use `cluster.x-k8s.io/v1beta2`, which matches the contract targeted by the `v0.6.x` release series.
The template example below intentionally omits `machineTemplate.spec.infrastructureRef`; for ClusterClass-managed topology, that reference comes from `ClusterClass.spec.controlPlane.machineInfrastructure.templateRef`.
`TalosControlPlaneTemplate.spec.template.spec` is immutable after creation, so create a new template resource when you need to roll out a spec change.

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1beta2
kind: TalosControlPlaneTemplate
metadata:
  name: talos-cp-template
spec:
  template:
    spec:
      machineNamingStrategy:
        template: "{{ .talosControlPlane.name }}-{{ .random }}"
      machineTemplate:
        metadata:
          labels:
            example.siderolabs.dev/control-plane: "true"
      controlPlaneConfig:
        controlplane:
          generateType: controlplane
          strategicPatches:
            - |
              machine:
                install:
                  disk: /dev/sda
---
apiVersion: cluster.x-k8s.io/v1beta2
kind: ClusterClass
metadata:
  name: talos-quickstart
spec:
  controlPlane:
    naming:
      template: "{{ .cluster.name }}-control-plane"
    templateRef:
      apiVersion: controlplane.cluster.x-k8s.io/v1beta2
      kind: TalosControlPlaneTemplate
      name: talos-cp-template
    machineInfrastructure:
      templateRef:
        apiVersion: infrastructure.cluster.x-k8s.io/v1beta2
        kind: DockerMachineTemplate
        name: talos-cp-machine-template
---
apiVersion: cluster.x-k8s.io/v1beta2
kind: Cluster
metadata:
  name: talos-topology
spec:
  topology:
    classRef:
      name: talos-quickstart
    version: v1.31.0
    controlPlane:
      replicas: 3
```

For ClusterClass / topology, the infrastructure machine template is supplied via
`ClusterClass.spec.controlPlane.machineInfrastructure.templateRef`, and the topology controller
populates `TalosControlPlane.spec.machineTemplate.spec.infrastructureRef` on the generated
concrete control plane object.

For naming in managed topology there are two levels:

- `ClusterClass.spec.controlPlane.naming.template` controls the generated `TalosControlPlane` name.
- `TalosControlPlaneTemplate.spec.template.spec.machineNamingStrategy` controls the generated control plane `Machine`, infrastructure machine, and Talos bootstrap config names.

With the example above, a cluster named `talos-topology` produces a concrete `TalosControlPlane`
named `talos-topology-control-plane`, and control plane machines named
`talos-topology-control-plane-xxxxx`.

See `config/samples/topology_v1beta2_clusterclass_with_taloscontrolplanetemplate.yaml` for a ClusterClass / Cluster fragment including workers.
That sample assumes the referenced infrastructure and worker bootstrap templates already exist.

### Failure domains

Control plane machines are spread across the failure domains the cluster reports in
`status.failureDomains`, the way the Kubeadm Control Plane provider spreads its machines. Only the
domains marked `controlPlane: true` are used; when the infrastructure provider marks none of them,
all of them are. A new machine goes to the domain holding the fewest up-to-date machines, with ties
broken by the fewest machines overall, and a scale-down removes a machine from the domain holding
the most, so a rolling update does not drain a domain. Every machine creation logs the domain
picked and the domains that were eligible, and says so when the cluster reports no failure domains
or fewer than the desired replicas, since a control plane that cannot be spread is a property of
the infrastructure provider rather than of this controller.

### Status and conditions

A `TalosControlPlane` reports what the Cluster API v1beta2 control plane contract asks for, the
way the Kubeadm Control Plane provider does:

- `status.versions` counts the machines by the Kubernetes version their node runs, and by the
  version of their spec until the node reports one; `status.version` is the lowest of them.
  `status.replicas`, `readyReplicas`, `availableReplicas` and `upToDateReplicas` count the
  machines that are not being deleted, the last three from the conditions on the Machines. They
  are left out until the machines have been counted for the first time, which does not happen
  while the control plane is paused or its Cluster's infrastructure is not provisioned, so a zero
  is a count of zero. A control plane that is being deleted reports the last three as zero.
- `Paused` says whether the control plane is paused, by `Cluster.spec.paused` or by the
  `cluster.x-k8s.io/paused` annotation on the TalosControlPlane, and a paused control plane is
  not touched.
- `RollingOut` is true while a machine is not up to date. Its message counts those machines and
  gives the reasons they give, a change of version first, and before them what the rollout is
  waiting for: a failed preflight check, or an in-place update extension that has not decided
  (`WaitingForRolloutDecision`), allows neither an in-place update nor a replacement
  (`RolloutBlocked`) or could not be asked (`InternalError`).
- `ScalingUp` and `ScalingDown` are true while there are fewer or more machines than
  `spec.replicas`, a machine in deletion counted as there. The message says from how many to how
  many, what holds it up, and which machines have been in deletion for more than 15 minutes. Both
  are `Unknown` while `spec.replicas` is not set.

Each control plane `Machine` gets the `UpToDate` condition. It is false with the checks the
machine fails while its spec is outdated, and false with reason `Updating` while the machine is
on its way to its spec: an in-place update of it is in progress, or its node does not run the
Kubernetes version of `Machine.spec.version` yet (`Machine.status.version`, which Cluster API
reads from the node). A machine only counts in `status.upToDateReplicas` once it is there.

Cluster API takes a control plane to be upgrading for as long as `spec.version` is above one of
the versions in `status.versions`. Meanwhile it holds the upgrade of the workers of a managed
topology, and, in any cluster, a MachineSet creates no new machines (its `ControlPlaneIsStable`
preflight check). With the versions read from the nodes, the workers follow the control plane
once no control plane node runs an older version any more, and not when the last Machine object
was changed.

The control plane changes one machine at a time. While a machine is being updated in place,
nothing else is started: no other in-place update, no replacement, and no scaling up or down.
Remediation waits for the update as well, unless the machine it would delete is the one that is
being updated.

An in-place update takes a node away for a while, so none is started while the control plane is
short of one already:

- while a machine is being deleted;
- while there are fewer machines than `spec.replicas`, or the replacement of a remediated machine
  is still to be created. The control plane is scaled up first;
- while etcd or the control plane components of another machine are not healthy, or a machine's
  etcd member is still a learner that does not vote.

An update that is held back is looked at again every ten seconds.

An in-place update is started by several writes. Should the provider stop between them, it
completes them when it is back, before anything else. If it cannot, because the machine's
TalosConfig is gone or its infrastructure template has changed to one the machine cannot be
moved to, `RollingOut` says so with reason `InternalError` and the control plane does nothing
else to its machines; deleting that Machine has it replaced.

### Node taints

`spec.machineTemplate.spec.taints` lists taints for the control plane nodes, in the form Cluster
API uses for `Machine.spec.taints`:

```yaml
spec:
  machineTemplate:
    spec:
      taints:
      - key: example.com/dedicated
        value: control-plane
        effect: NoSchedule
        propagation: Always
```

The provider writes them to its Machines, and the Machine controller of Cluster API puts them on
the nodes: a taint with `propagation: Always` is kept on the node and taken off it when it leaves
the list, one with `OnInitialization` is put on the node once, when the node is initialized. A
change to the list reaches the existing machines without replacing or rebooting them. Taints that
someone else put on a Machine stay: the provider adds and removes only its own.

In a managed topology the list is filled from `Cluster.spec.topology.controlPlane.taints`, or
from `ClusterClass.spec.controlPlane.taints` when the Cluster names none. A
`TalosControlPlaneTemplate` can carry a list of its own at
`spec.template.spec.machineTemplate.spec.taints`.

The field is there in the API versions `v1beta1` and `v1beta2`, on both kinds, so a ClusterClass
that still names the `v1beta1` template passes taints on as well. The keys Cluster API refuses on
a Machine are refused here as well (`node.kubernetes.io/*` except
`node.kubernetes.io/out-of-service`, `node.cloudprovider.kubernetes.io/*`,
`node.cluster.x-k8s.io/uninitialized`, `node.cluster.x-k8s.io/outdated-revision` and
`node-role.kubernetes.io/master`), and so are taints altogether while the
`MachineTaintPropagation` feature gate is off. The gate is on by default, for this provider
(`--feature-gates`) and for Cluster API. Keep the two the same: with the gate off in Cluster API
alone, the provider accepts taints that its Machines are then refused. The control plane goes on
working without them; every reconcile ends with an error and a `MachineTaintsNotApplied` event on
the TalosControlPlane until the gates agree or the taints are taken out.

Talos puts `node-role.kubernetes.io/control-plane:NoSchedule` on control plane nodes itself,
unless the machine configuration sets `cluster.allowSchedulingOnControlPlanes`. That taint needs
no entry here, and an entry for it with `propagation: Always` would work against a machine
configuration that allows scheduling.

### Bootstrapping the first machine

A Talos control plane starts with one explicit step that kubeadm-based control planes get from
`kubeadm init`: one node has to receive the Talos bootstrap request, which starts etcd on it, and
every other node joins that etcd. The provider follows the Kubeadm Control Plane provider's order
of operations around it:

1. With no machines, the first machine is created, without preflight checks — there is nothing
   to protect yet.
2. As soon as that machine reports an address, and before any other machine is created, it is
   bootstrapped. The provider first checks every reachable machine for an etcd data directory:
   a machine that has one was bootstrapped already (the controller may have restarted between
   the request and the status update, or the objects may have been moved with `clusterctl move`)
   and is recorded instead, and while a reachable machine cannot be asked nothing is
   bootstrapped, since two bootstrapped machines are two etcd clusters.
3. `status.bootstrappedMachine` records the machine, the way the Kubeadm bootstrap provider's
   init lock records the init machine. Should that `Machine` be gone before the control plane is
   initialized, the lock is released: the machine found to hold etcd data is recorded, and when
   no remaining machine holds any, another machine is bootstrapped. The release waits until every
   remaining machine reports an address and could be asked. An initialized control plane is
   never bootstrapped, as KCP never runs its init path once initialized: one whose status lost
   the record is simply recorded as bootstrapped again.
4. The remaining replicas are created one at a time by the regular scale-up, whose preflight
   checks wait for the previous machine's node, healthy components and a healthy etcd — exactly
   as KCP waits for `kubeadm init` and each `kubeadm join` to complete.
5. The control plane is reported initialized (`status.initialization.controlPlaneInitialized`
   and the `Initialized` condition) once the API server answers through the control plane
   endpoint, and never un-initialized. Like KCP, it is not reported initialized while its only
   machine is being deleted or has been handed over for remediation, so that a cluster is never
   initialized with no machine left to bootstrap from.

### Machine deletion and etcd

Control plane `Machine` deletion follows the Kubeadm Control Plane provider's pattern, on every
deletion path — a scale-down, a rollout, a `MachineHealthCheck` remediation, or a plain
`kubectl delete machine`:

1. **Interception.** Every control plane `Machine` this provider owns carries the Cluster API
   pre-terminate lifecycle hook `pre-terminate.delete.hook.machine.cluster.x-k8s.io/tcp-cleanup`
   from the moment it is created. Machines that predate the hook are adopted on the next
   reconcile — with one exception: a `Machine` that is *already* being deleted is never stamped,
   because it may have moved past the pre-terminate phase already. While the annotation is
   present, the core Machine controller holds the `Machine` after the node has been drained and
   its volumes detached, and before the infrastructure provider is allowed to delete the
   `InfraMachine`.
2. **etcd member removal.** At that point the provider verifies through a healthy peer that the
   machine is still a member, checks that removing it leaves etcd with a healthy majority (see
   the quorum safeguard below), asks the machine itself to forfeit leadership and leave, and
   falls back to removing the member through the peer when the machine is already gone.
3. **Infrastructure teardown.** Releasing the hook is all the provider does to let the deletion
   continue. It never removes a member ahead of the deletion request and never deletes workload
   `Node` objects: the core Machine controller deletes the `Node` once the infrastructure is gone.
   A scale-down therefore consists of picking the machine and deleting it, exactly like a manual
   deletion.
4. **Self-healing.** Deleting machines still count as replicas, so nothing is created while a
   deletion is in flight. Once the `Machine` is gone the provider creates a replacement — after
   the preflight checks below pass.

The guarantee is that **etcd membership is resolved before any infrastructure provider powers off
or reprovisions the node, on every deletion path**, and that no deletion or replacement ever
starts while the control plane cannot take it.

Whole-cluster and whole-control-plane teardown skip the etcd work entirely and release the hook
immediately: during a full teardown there is no quorum left to hand membership to.

#### Preflight checks

Like KCP, the provider runs preflight checks before creating or deleting a control plane
`Machine`. A scale operation waits while:

- any control plane `Machine` is being deleted (one membership change at a time),
- any `Machine` has no `Node` yet,
- a control plane component reports an unhealthy service, or
- the `EtcdClusterHealthy` condition is not `True`.

The machine a scale-down is about to delete is exempt from the per-machine checks, so a rollout
can still replace a broken machine. While the checks fail, the `Resized` condition carries the
reason (for example `Scaling up control plane to 3 replicas (actual 2): waiting for machines to
be deleted: cp-2`), a `ControlPlaneUnhealthy` warning event is recorded on the
`TalosControlPlane`, and the operation is retried after 10 seconds.

#### Quorum safeguard

Before a member leaves, the provider counts the remaining machines whose etcd reports healthy —
every owned machine but the one being deleted, including machines that are themselves deleting
while their etcd still runs — against the majority the cluster needs once the member is gone
(`(members - 1) / 2 + 1`). An unreachable machine counts as unhealthy. If that majority would not
survive, the deletion is **held**: the hook stays, an `EtcdQuorumAtRisk` warning event is recorded
on the `Machine`, and the check is retried until the other members recover. Unlike the failures
below, this hold never times out; losing quorum is worse than a parked deletion.

Flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--etcd-cleanup-timeout` | `2m` | How long etcd member removal is retried before the provider gives up. |

The timeout fails open. If neither the graceful leave nor the removal through a peer succeeds
before it expires, the provider emits an `EtcdCleanupOrphaned` warning event on the `Machine` and
releases the hook anyway, so a deletion is never parked forever; the leftover member is collected
by the periodic etcd audit once the cluster is stable again. The clock only measures time spent
actually trying to remove the member: a quorum hold resets it. The other outcomes are reported
as `EtcdMemberLeft`, `EtcdMemberRemovedViaPeer` and `EtcdCleanupSkipped` events.

The escape hatch, if you need a `Machine` to finish deleting right now — including out of a
quorum hold:

```bash
kubectl annotate machine <name> pre-terminate.delete.hook.machine.cluster.x-k8s.io/tcp-cleanup-
```

#### Remediation

A control plane `Machine` that a `MachineHealthCheck` hands to its owner (`HealthCheckSucceeded`
and `OwnerRemediated` both `False`) is remediated the way KCP does it: the provider deletes the
`Machine` and does nothing else. The etcd member leaves through the pre-terminate hook, quorum
safeguard included, the core Machine controller deletes the `Node`, and the regular scale-up
creates the replacement.

Once the control plane is initialized, a machine is only remediated when:

- no other remediation is in progress and the retry limits (below) allow it,
- the cluster topology, if the `Cluster` has one, is not about to propagate a version upgrade,
- no control plane machine is being updated in place, deleted or still provisioning,
- the control plane has more than one machine, and
- removing its etcd member keeps quorum.

The quorum check reads what the etcd health check of the same reconcile recorded, without asking
etcd again: the member list, and which machines run a healthy etcd service. Removing the member must
be committed by a healthy majority of the current voting members, and the members left must still
have a healthy majority. A learner blocks remediation until it is promoted, and a member that
matches no machine counts as unhealthy. The pre-terminate hook checks quorum again, against fresh
statuses, before the member actually leaves.

Before the control plane is initialized those checks cannot run. A machine is still replaced while
nothing was bootstrapped yet, since no etcd exists anywhere, and, once a machine was bootstrapped,
when it never registered a `Node` and another machine is found to hold etcd data, so that the
bootstrapped etcd survives whichever machine it lives on. The bootstrapped machine itself, failing
before the API server comes up, needs an operator, as a single-replica control plane does.

One machine is remediated at a time. When several are flagged, the provider picks the one with the
`cluster.x-k8s.io/remediate-machine` annotation first, then one without a `Node`, then one whose
etcd was not healthy, then the oldest. When a machine waits, its `OwnerRemediated` condition says
why: `RemediationDeferred` for a transient state, `CannotBeRemediated` when etcd quorum, the retry
limit or the bootstrap is at stake, which is also reported as a `CannotRemediateMachine` warning
event on the `TalosControlPlane`. The `Remediating` condition of the `TalosControlPlane`
aggregates the machines waiting for remediation, and `status.lastRemediation` records the last
remediation performed.

The remediation is recorded on the `TalosControlPlane` in the
`controlplane.cluster.x-k8s.io/remediation-in-progress` annotation before the machine is deleted,
and a `RemediatingMachine` event is recorded on the machine. The replacement inherits the record as
`controlplane.cluster.x-k8s.io/remediation-for`, and the annotation goes away when the replacement
is created; until then, no other machine is remediated. While the replacement is to be created, the
scale-up runs a narrower preflight check than usual, as KCP does: not every machine has to be
healthy, but at least one must have all its components healthy for the replacement to join through,
and etcd must keep quorum with one more member. This is what lets a five-replica control plane
recover from two failures when only one of them is flagged.

The retry limits live in `spec.remediation`, with the same meaning as on the `KubeadmControlPlane`:

| Field | Default | Meaning |
| --- | --- | --- |
| `maxRetry` | `3` | How many times a replacement that fails in turn is replaced again. |
| `retryPeriodSeconds` | `300` | Minimum time between two retries. |
| `minHealthyPeriodSeconds` | `3600` | How long a replacement must stay healthy for its own failure to start a new sequence instead of counting as a retry. |

```yaml
apiVersion: controlplane.cluster.x-k8s.io/v1beta2
kind: TalosControlPlane
spec:
  remediation:
    maxRetry: 3
    retryPeriodSeconds: 300
    minHealthyPeriodSeconds: 3600
```

Two settings outside the provider matter as much:

- A remediated machine may never finish draining. Cluster API only skips the drain when the node is
  unreachable; a node whose kubelet still answers while its control plane is down drains until
  `spec.machineTemplate.spec.deletion.nodeDrainTimeoutSeconds` expires, which is unlimited by
  default. Set it, and `nodeVolumeDetachTimeoutSeconds`, so that the deletion reaches the
  pre-terminate hook in bounded time.
- A `MachineHealthCheck` stops flagging machines once more than `unhealthyLessThanOrEqualTo` of
  them are unhealthy (100% by default). For a control plane check, `1` is the right value: with two
  machines down at once, remediation would refuse to touch etcd anyway.

```yaml
apiVersion: cluster.x-k8s.io/v1beta2
kind: MachineHealthCheck
metadata:
  name: talos-control-plane
spec:
  clusterName: talos
  selector:
    matchLabels:
      cluster.x-k8s.io/control-plane: ""
  remediation:
    triggerIf:
      unhealthyLessThanOrEqualTo: 1
  checks:
    nodeStartupTimeoutSeconds: 600
    unhealthyNodeConditions:
      - type: Ready
        status: Unknown
        timeoutSeconds: 300
      - type: Ready
        status: "False"
        timeoutSeconds: 300
```

#### etcd health

The `EtcdClusterHealthy` condition comes from a check that inspects every control plane machine
that is neither deleting nor leaving etcd, concurrently and each within its own five-second
budget, so that one unreachable machine neither hides the health of the others nor stacks its
timeout on theirs. The check verifies membership rather than counting members: every machine must
have an etcd member, matched by any of its names (the `nodeRef` name and every `MachineHostName`
address, so a provider that reports the infrastructure machine name as the hostname still
matches); a member matching no machine is an orphan and is removed; a machine without a `nodeRef`
yet claims exactly one unmatched member; and every member must see the same cluster. When the
check fails, the condition's reason tells a degraded cluster that still has quorum
(`EtcdClusterUnhealthy`) from one that lost it (`EtcdClusterQuorumLost`), and from one where too
few machines could be inspected to know (`EtcdClusterInspectionFailed`). The pre-terminate hook
matches the leaving machine's member by the same names.

#### Coexistence with reset-style hooks

Reset-style pre-terminate hooks (for example a `talos-machine-teardown` hook that wipes the disks
and halts the node) are designed to run **last**, once nothing else needs the machine. This
provider's hook deliberately runs **first**: it does not wait for other pre-terminate hooks to
finish, unlike KCP, which defers to user hooks so that kubelet keeps working while they run.

The reason is that a reset hook takes the node down for good, so the etcd member has to be gone
before it runs — and if both hooks insisted on running last, the deletion would deadlock. So the
ordering is: Cluster API drains the node, this provider removes the etcd member and releases its
hook, and the reset hook then runs on a node that is no longer part of the etcd cluster.

