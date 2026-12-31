# Percona Distribution for PostgreSQL Provider

[![CI](https://github.com/openeverest/provider-percona-postgresql/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/openeverest/provider-percona-postgresql/actions/workflows/ci.yaml)
[![Go Reference](https://pkg.go.dev/badge/github.com/openeverest/provider-percona-postgresql.svg)](https://pkg.go.dev/github.com/openeverest/provider-percona-postgresql)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Run **Percona Distribution for PostgreSQL** on Kubernetes through
[OpenEverest](https://github.com/openeverest/openeverest), backed by the
[Percona Operator for PostgreSQL](https://github.com/percona/percona-postgresql-operator).

## What this is

OpenEverest providers translate a single, technology-agnostic `Instance` custom resource into
the native custom resources of an upstream Kubernetes operator — for databases, but equally
for caches, message queues, object storage, or model-serving runtimes. This repository is the
provider for **PostgreSQL**: it owns the technology-specific knowledge — topologies, versions,
parameters, backup wiring — so that users, the API server, and the UI stay
technology-agnostic.

> [!IMPORTANT]
> **This provider is not standalone.** It requires an OpenEverest installation (core CRDs and
> controller) in the cluster. Installing this chart on its own does nothing.
> See [Install OpenEverest](https://openeverest.io/documentation/current/quick-install.html).

```mermaid
flowchart LR
    U([User / API / UI]) -->|creates| I["Instance<br/>core.openeverest.io"]
    I --> P["provider-percona-postgresql<br/>(this repository)"]
    P -->|reconciles into| O["PerconaPGCluster<br/>pgv2.percona.com/v2"]
    O --> W["Percona Operator for PostgreSQL"]
    W --> R[("Workloads, Services,<br/>Secrets, PVCs")]
    P -->|status, endpoints,<br/>credentials| I
```

The provider watches `Instance` resources whose `spec.providerRef.name` is
`percona-postgresql`, and reports workload health back onto `Instance.status`. It
never manages pods directly — all lifecycle work is delegated to the operator.

## Compatibility

| provider-percona-postgresql | OpenEverest | Percona Operator for PostgreSQL | Kubernetes |
|---|---|---|---|
| `0.10.x` | `2.0.0-rc.1` | `3.1.x` | `1.35`+ |
| `0.9.x` | `2.0.0-alpha.2` | `3.1.x` | `1.35`+ |
| `0.8.x` | `2.0.0-alpha.2` | `3.1.x` | `1.35`+ |
| `0.7.x` | `2.0.0-alpha.1` | `3.1.x` | `1.32` – `1.34` |
| `0.6.x` | `2.0.0-dev.4` | `3.0.x` | `1.30` – `1.34` |
| `0.5.x` | `2.0.0-dev.4` | `3.0.x` | `1.30` – `1.34` |
| `0.4.x` | `2.0.0-dev.4` | `3.0.x` | `1.30` – `1.34` |
| `0.3.x` | `2.0.0-dev.3` | `3.0.x` | `1.30` – `1.34` |
| `0.2.x` | `2.0.0-dev.3` | `3.0.x` | `1.30` – `1.34` |
| `0.1.x` | `2.0.0-dev.2` | `3.0.x` | `1.30` – `1.34` |

## Capabilities

What you can do to a running instance through the `Instance` API. Upgrading the
provider itself is covered under [Installation](#installation).

| Capability | Status | Notes |
|---|---|---|
| Provisioning | ✅ | |
| Horizontal scaling | ✅ | `spec.components.<name>.replicas` |
| Vertical scaling (CPU / memory) | ✅ | `spec.components.<name>.resources` |
| Version upgrades | ✅ | of the deployed PostgreSQL version — change `spec.version`; see [Versions](#versions) |
| Custom configuration | ✅ | `spec.components.engine.parameters.configuration` — see [Custom PostgreSQL configuration](#custom-postgresql-configuration) |
| Exposure | ✅ | `spec.components.<name>.service.type`: `ClusterIP` (default), `LoadBalancer` or `NodePort`, for `engine` and `proxy` independently — both are exposed in the UI. `proxy.service` controls how clients reach pgBouncer (needs `proxy.replicas` ≥ 1) and is how most clients should connect; `engine.service` exposes the PostgreSQL primary and replica Services directly, bypassing pgBouncer, for clients that need a direct connection. `service.annotations` and, for `LoadBalancer`, `service.loadBalancerSourceRanges` are also supported on both, and are exposed in the UI as well, under **Proxy** and **Advanced Configuration** respectively |
| Monitoring | ✅ | via `spec.monitoring.destinations`: PMM 3 (`pmm` class), and Prometheus / VictoriaMetrics (or any metrics class) through `postgres_exporter` and `pgbouncer_exporter` sidecars — see [Monitoring](#monitoring) |
| TLS | ✅ | on by default; generated, from your cert-manager issuer or CA, or your own certificates — see [TLS](#tls) |
| Client access rules (pg_hba) | ✅ | `spec.components.engine.parameters.pgHBA` — which clients may connect to which databases as which users; see [Client access rules](#client-access-rules-pg_hba) |
| Logs | ✅ | on by default for new instances: PostgreSQL and pgBackRest logs streamed by a log collector sidecar — see [Logs](#logs) |

Stateful workloads additionally report:

| Capability | Status | Notes |
|---|---|---|
| Persistent storage | ✅ | `spec.components.engine.storage` |
| Storage expansion | ✅ | when the StorageClass allows volume expansion |
| Backups (on demand) | ✅ | via the `Backup` API |
| Backups (scheduled) | ✅ | via `spec.backup.storages[].schedules` on the `Instance` — see [Backup retention](#backup-retention) |
| Point-in-time recovery | ✅ | via the `Restore` API (`dataSource.pointInTime`) |
| Restore | ✅ | via the `Restore` API (`dataSource.backup` or `dataSource.pointInTime`) |

## Installation

The provider chart is published as an OCI artifact to GitHub Container Registry:

```bash
helm install provider-percona-postgresql \
  oci://ghcr.io/openeverest/charts/provider-percona-postgresql \
  --version 0.10.0 \
  --namespace everest-system
```

- The Percona Operator for PostgreSQL is bundled as a chart dependency and installed by
  default. Set `pg-operator.enabled=false` when the cluster already runs it.
- The chart registers an admission webhook, so an invalid `Instance` is rejected when it is
  written, with every error and its field path. Its serving certificate is generated by the
  chart and kept across upgrades; set `admission.certManager.enabled=true` to have
  cert-manager issue it, or supply one through `admission.certs`. If the provider is down,
  writes are admitted and the `Instance` reports the errors in its `Ready` condition. A
  missing object the `Instance` names, such as its user Secret, is never a reason to reject
  it: `kubectl` prints a warning, and the `Instance` reports it once created.
- The chart is stamped with the OpenEverest it is built for, and the install fails, before
  anything is applied, when the OpenEverest in the cluster does not support it; the error
  names the OpenEverest the chart needs. To install anyway, set
  `compatibility.acknowledge.coreVersion` to the version the error names. It holds on that
  release and the later ones that keep its contract, such as its patch releases, and expires
  with the first OpenEverest release that changes the contract; set ahead of an upgrade, it
  does nothing until that release is installed.
- The chart sets no annotation for any tool itself: `openeverest.annotations` adds
  annotations to the `Provider` and its `BackupClass`. With
  `argocd.argoproj.io/sync-wave: "-1"`, for example, Argo CD applies them before the provider
  and the bundled operator, so an OpenEverest that refuses them stops the sync before
  anything starts.

To install from a checkout instead, `make helm-install` builds the chart dependencies
and installs it against your current kube context.

Upgrade and uninstall:

```bash
helm upgrade provider-percona-postgresql \
  oci://ghcr.io/openeverest/charts/provider-percona-postgresql --version 0.10.0
helm uninstall provider-percona-postgresql --namespace everest-system
```

Uninstalling the chart does **not** delete running `Instance` resources or their data.

## Usage

Verify that the provider registered itself:

```bash
kubectl get providers.core.openeverest.io percona-postgresql
```

Create an instance:

```yaml
apiVersion: core.openeverest.io/v1
kind: Instance
metadata:
  name: my-instance
spec:
  providerRef:
    name: percona-postgresql
  components:
    engine:
      type: postgresql
      replicas: 3
      resources:
        limits:
          memory: 4Gi
        requests:
          cpu: 500m
      storage:
        size: 10Gi
    proxy:
      type: pgbouncer
      replicas: 2
```

Component names are defined by this provider — see [definition/provider.yaml](definition/provider.yaml).
`proxy` is required in the `cluster` topology; use `replicas: 0` to run without pgBouncer.
PgBouncer drops a server connection that has been silent for about 15 seconds, so after a node is
lost clients reconnect to the new primary instead of waiting on the old one.
`components.engine.storage.size` is required: capacity has no default. `storage.type` defaults
to `Persistent`, the only type this provider runs, so `storage: {}` is refused. The rest of the
shape does: an Instance that leaves `replicas` unset runs 2 PostgreSQL instances and 2 pgBouncer
pods.
An Instance with no `resources` runs without requests or limits; `resources: {}` is the same.
When the engine sets `resources`, it must set `limits.memory`; a CPU limit is never required.
On a new cluster, a request left unset is set to its limit; no request may exceed its limit.

| Component | `resources` | `storage` | `schedulingPolicy` |
|---|---|---|---|
| `engine` | `{}` or absent: no requests or limits | `size` required | `{}` means no policy |
| `proxy` | `{}` or absent: no requests or limits | not used | `{}` means no policy |

For a sized database without choosing every value, start from the default preset the chart
installs, `pg-small` (`default: true` in the chart values): v1's small size, with 2 instances
of 1 CPU / 2Gi and 25Gi, and 2 pgBouncer pods of 200m / 128Mi, as limits. The Provider names it
in `spec.topologies.cluster.defaultPreset`, and the wizard pre-fills the same values. Change or
turn off the presets with the chart's `presets` value; the Provider names whichever preset has
`default: true`.

With no `schedulingPolicy`, the operator spreads PostgreSQL pods across nodes and zones
only when it can (`ScheduleAnyway`), so a minimal Instance also runs on a single node.
`spec.version` and `spec.topology` are optional; the provider defaults apply.
More examples live in [examples/](examples/).

Watch it come up and read the connection details:

```bash
kubectl get instance my-instance -w
kubectl get instance my-instance -o jsonpath='{.status.connectionSecretRef.name}'
```

Connection details are in the Secret named by `.status.connectionSecretRef.name`. It has the keys `host`, `port`, `username`, `password` and `uri`.

The `postgres` user gets no per-user schema: the provider renders
`spec.autoCreateUserSchema: false` on every cluster, so the operator leaves name
resolution exactly as stock PostgreSQL does, `public` first in `search_path`. This
also keeps an instance adopted from OpenEverest v1 behaving as it did before adoption
([#152](https://github.com/openeverest/provider-percona-postgresql/issues/152)).

### Status

The provider reports what it observes, and OpenEverest derives the `Instance` conditions from
it the same way for every provider.

| Condition | What this provider reports |
|---|---|
| `Available` | `True` while a PostgreSQL primary serves connections and, when clients connect through PGBouncer, a PGBouncer pod is ready. The primary is read from where Kubernetes routes connections: the EndpointSlices of the Patroni leader Service `<name>-ha`, which the operator's primary Service resolves to and which Patroni points at the pod it elected. So it stays `True` while replicas restart, and follows a failover. It is `Unknown` when those EndpointSlices cannot be read, and `False` while a restore replaces the data, while the cluster is stopped, and while a PGBouncer load balancer has no address yet. The reason says which, for example `NoPrimary` or `NoPGBouncerReady`. |
| `Ready` | `True` once the cluster runs what the `Instance` asks for: the operator reports it ready for the latest generation of the `PerconaPGCluster`, every StatefulSet and the PGBouncer Deployment run their latest pod template, and a primary serves connections. Until then the message says what is being waited for. |
| `Restoring` | `True` while a `Restore` of the `Instance` runs, and while a new `Instance` is seeded from `spec.dataSource`. |
| `Upgrading` | `True` while PostgreSQL pods run another image than the one the `Instance`'s version asks for. |
| `StorageResizing` | `True` while the volumes are being resized. |

The connection details Secret is written the first time the database is available, and kept
current while a change rolls out.

Each component reports `desiredReplicas`, the pods it will have once the cluster runs the `Instance`'s current spec: `engine` is the number of PostgreSQL instances, and `proxy` the number of PGBouncer pods, `0` without PGBouncer. The provider keeps its pgBackRest repositories in object storage, so there is no repository host pod to count.

The `engine` also reports `storage.size`, the size its PostgreSQL data volumes have: the smallest across the instances, so it trails `spec` while a resize is under way, and it is the size to start from for an Instance created before the size was required. OpenEverest itself records `status.topology.type` and each component's `storage.type`.

A problem makes the `Instance` not `Ready`, with a reason that says what is wrong:

| Reason | Cause |
|---|---|
| `PausedOutsideOpenEverest` | `spec.pause` is set on the `PerconaPGCluster`, which stops the database. Nothing but unsetting it there starts it again. |
| `UnmanagedOutsideOpenEverest` | `spec.unmanaged` is set on the `PerconaPGCluster`, so the operator applies no change to the cluster. Nothing but unsetting it there applies the `Instance` again. |
| `StorageResizeRejected` | The API server refused the operator's resize of the volumes, for example because the storage class does not allow volume expansion, or because the size shrinks. |
| `RestoreFailed` | The pgBackRest job that restores the data failed. Its logs say why. |

The operator publishes no error messages in its status, only the conditions above. Pods that crash, cannot pull their image or find no node are reported by OpenEverest from the pods themselves.

## Topologies

<!-- BEGIN GENERATED: topologies -->
| Topology | Default | Description |
|---|---|---|
| `cluster` | ✅ | Primary plus replicas (2 `engine` instances by default), fronted by 2 pgBouncer `proxy` replicas |
<!-- END GENERATED: topologies -->

## Versions

<!-- BEGIN GENERATED: versions -->
| Version bundle | Default | postgresql | pgbouncer |
|---|---|---|---|
| `18.7.1-4` | ✅ | `18.7.1-4` | `1.26.2-6` |
| `19.0.1-4` | | `19.0.1-4` | `1.26.2-6` |
| `19.0.1-2` | | `19.0.1-2` | `1.26.1-2` |
| `18.7.1-2` | | `18.7.1-2` | `1.26.1-2` |
| `18.6.1-3` | | `18.6.1-3` | `1.25.2-8` |
| `18.6.1-1` | | `18.6.1-1` | `1.26.1-2` |
| `18.4-1` | | `18.4-1` | `1.26.1-2` |
| `18.3-1` | | `18.3-1` | `1.26.1-2` |
| `18.1-3` | | `18.1-3` | `1.26.1-2` |
| `17.12.1-4` | | `17.12.1-4` | `1.26.2-6` |
| `17.12.1-2` | | `17.12.1-2` | `1.26.1-2` |
| `17.11.1-3` | | `17.11.1-3` | `1.25.2-8` |
| `17.11.1-1` | | `17.11.1-1` | `1.26.1-2` |
| `17.10-1` | | `17.10-1` | `1.26.1-2` |
| `17.9-1` | | `17.9-1` | `1.26.1-2` |
| `17.7-2` | | `17.7-2` | `1.26.1-2` |
| `16.16-4` | | `16.16-4` | `1.26.2-6` |
| `16.16-2` | | `16.16-2` | `1.26.1-2` |
| `16.15-3` | | `16.15-3` | `1.25.2-8` |
| `16.15-1` | | `16.15-1` | `1.26.1-2` |
| `16.14-1` | | `16.14-1` | `1.26.1-2` |
| `16.13-1` | | `16.13-1` | `1.26.1-2` |
| `16.11-2` | | `16.11-2` | `1.26.1-2` |
| `15.20-4` | | `15.20-4` | `1.26.2-6` |
| `15.20-2` | | `15.20-2` | `1.26.1-2` |
| `15.19-3` | | `15.19-3` | `1.25.2-8` |
| `15.19-1` | | `15.19-1` | `1.26.1-2` |
| `15.18-1` | | `15.18-1` | `1.26.1-2` |
| `15.17-1` | | `15.17-1` | `1.26.1-2` |
| `15.15-2` | | `15.15-2` | `1.26.1-2` |
| `14.25-4` | | `14.25-4` | `1.26.2-6` |
| `14.25-2` | | `14.25-2` | `1.26.1-2` |
| `14.24-3` | | `14.24-3` | `1.25.2-8` |
| `14.24-1` | | `14.24-1` | `1.26.1-2` |
| `14.23-1` | | `14.23-1` | `1.26.1-2` |
| `14.22-1` | | `14.22-1` | `1.26.1-2` |
| `14.20-2` | | `14.20-2` | `1.26.1-2` |
<!-- END GENERATED: versions -->

Source of truth: [definition/versions.yaml](definition/versions.yaml).

PostgreSQL major-version upgrades require a dump/restore or the operator's upgrade job — they
are not a simple `spec.version` bump. Minor upgrades within a major version are rolling.

## Backup retention

A schedule's `retention` becomes pgBackRest's `repo<N>-retention-full` (or `-retention-diff`)
option for its storage. pgBackRest applies it to the whole repository: it counts every full
backup in the storage, on-demand backups and other schedules' backups included, and when
several schedules on one storage set it, the last one in the list wins. To keep a schedule's
retention from expiring other backups, give that schedule a storage of its own.

When pgBackRest expires a backup, the operator deletes its `PerconaPGBackup` and the provider
deletes the `Backup`, on-demand or scheduled. A `Backup` is never taken again under the same
name, and one whose `PerconaPGBackup` disappears before it completes becomes `Failed`.

## Data retention

Deleting an `Instance` deletes its data volumes (the PersistentVolumeClaims) and database
user `Secret`s. To keep them, set `storageReclaimPolicy` on the engine ("Data on deletion"
in the UI):

```yaml
spec:
  components:
    engine:
      parameters:
        storageReclaimPolicy: Retain # default: Delete
```

It covers every data volume, including a local pgBackRest repository, and can be changed
on a running Instance any time before it is deleted.

To start again on kept data, create an `Instance` with the same name in the same namespace:
the operator reattaches the volumes and keeps the passwords from the retained `Secret`s.

- Use the same PostgreSQL major version and storage class, storage no smaller than before,
  and at least as many engine replicas. Leave `spec.dataSource` unset.
- Volumes left behind by an earlier scale-down are reused too and may hold older data.
  Delete them before re-creating the Instance.
- TLS certificates and the CA generated by the operator are not kept. Clients that pinned
  the old CA need the new one.

Kept volumes and `Secret`s are yours to remove once you no longer need them:

```bash
kubectl delete pvc,secret -n <namespace> -l postgres-operator.crunchydata.com/cluster=<name>
```

## Configuration

- **Chart values:** [charts/provider-percona-postgresql/values.yaml](charts/provider-percona-postgresql/values.yaml)
- **Instance parameters:** per-component and per-topology `parameters` schemas, defined under
  [definition/](definition/) and published on the `Provider` resource
  (`kubectl get provider percona-postgresql -o yaml`). The provider rejects an
  Instance that does not match them, and the UI checks the form against them as you type.
  Instance, component, topology and backup parameters are described in the
  [Parameter reference](docs/reference.md).

Technology-specific parameters beyond the shared component fields (replicas, resources,
storage) include `engine.parameters.configuration`, covered in
[Custom PostgreSQL configuration](#custom-postgresql-configuration), and
`engine.parameters.logCollector`, covered in [Logs](#logs).

### Monitoring

Monitoring is configured through `MonitoringDestination`s: each entry of
`spec.monitoring.destinations` sends the instance's monitoring data to one destination.

```yaml
spec:
  monitoring:
    destinations:
      - name: pmm
        destinationRef:
          name: pmm-prod
        # Optional: resources of the PMM client container.
        parameters:
          resources:
            limits:
              memory: 256Mi
      - name: prometheus
        destinationRef:
          name: prometheus
```

The provider declares its monitoring contract in
[definition/monitoring.yaml](definition/monitoring.yaml): the `pmm` integration, and an
exporter metrics endpoint on every `postgresql` and `pgbouncer` component.

- **PMM** (the `pmm` class, installed by the `monitoring-pmm` extension) is rendered by the
  provider into the operator's `spec.pmm`: the server from the destination's `url` parameter,
  the token from the `token` key of its `ServiceAccountToken` credentials Secret, the PMM
  client image from the class. pmm-client does not verify the PMM server certificate, so the
  binding reports `AgentTLSNotVerified`. The destination's and the entry's parameters are
  decoded with the pmm contract module (`github.com/openeverest/monitoring-pmm/api`): a
  parameter it does not know, or a `url` with a path, fails rendering (the binding reports
  Configured `RenderFailed`) instead of being ignored. The instance's PostgreSQL metrics in
  PMM carry `namespace` and `core_openeverest_io_instance` labels, so they can be queried per
  instance.
- **Metrics backends** (for example the `prometheus` and `victoriametrics` classes) run a
  `postgres_exporter` sidecar next to every PostgreSQL pod and a `pgbouncer_exporter` sidecar
  next to every PgBouncer pod while one of the instance's destinations requires metrics. The
  sidecars serve on the `metrics` port (9187 and 9127) and log in as `everest-monitor`, a
  non-superuser role granted `pg_monitor` and `pg_read_all_data`. PgBouncer lists it in
  `stats_users` and authenticates admin-console logins against the `postgres` database
  (`auth_dbname`). The images are pinned by the `postgresExporter` and `pgbouncerExporter`
  component types in [definition/versions.yaml](definition/versions.yaml). The provider
  publishes each component's endpoint in `status.monitoring.sources` once it has a ready pod,
  and the class's extension creates the scrape resources. Adding or removing the sidecars
  restarts the pods one at a time.

- **Monitoring agents that connect to PostgreSQL** (a class requiring `connection`) use the same
  `everest-monitor` role. The provider owns the `<instance>-monitoring-monitor`
  `kubernetes.io/basic-auth` Secret, publishes it as the `monitor` credential profile, and
  publishes a connection endpoint for each PostgreSQL pod with the CA and TLS requirement.
  Editing the Secret's `password` rotates the database password through an idempotent provider
  Job. The role is disabled and the Secret deleted after neither metrics nor a monitoring
  connection is needed.

  The Percona operator's user API can apply `ALTER ROLE` options but cannot grant membership in
  `pg_monitor`. The provider therefore uses an Instance-owned setup Job to create or update the
  role, explicitly removes all superuser capabilities, grants the two read-only monitoring
  roles, and applies the password. This also safely migrates the previous `everest-monitor`
  superuser and its operator-generated Secret on upgrade.

`kubectl get monitoringbindings` lists one binding per destination entry, and the
instance's `MonitoringConfigured` condition reports whether every entry is configured.

### TLS

TLS is on by default. Configure it with the instance-wide `tls` parameter:

```yaml
spec:
  parameters:
    tls:
      mode: requireTLS                            # preferTLS (default) | requireTLS
      # Bring your own certificates, or leave empty to have the operator issue them:
      certificateSecretName: my-tls                # tls.crt, tls.key and ca.crt
      internalCertificateSecretName: my-tls-repl   # same ca.crt, for replication
      # Or have a cert-manager issuer sign them (needs cert-manager):
      # issuer:
      #   name: company-ca
      #   kind: ClusterIssuer                      # or an external issuer's kind
      #   group: cert-manager.io                   # default; e.g. awspca.cert-manager.io
      # Or bring your own CA secret, and let the operator sign with it:
      # rootCASecretName: my-ca                    # root.crt and root.key
```

- **`preferTLS`** (default) lets clients connect to PostgreSQL directly with or without TLS.
  pgBouncer always requires TLS from clients regardless of mode, so most deployments — which
  go through pgBouncer — are unaffected by this setting. **`requireTLS`** rejects any
  non-TLS connection, direct or through pgBouncer.
- **Certificates** are, in order of precedence:
  1. your secrets: `certificateSecretName` and `internalCertificateSecretName` (the client
     certificate members authenticate replication with, CN `_crunchyrepl`), which must
     share the same `ca.crt`. Their subject alternative names must cover the instance's
     service and pod names. The operator never replaces these secrets with its own;
  2. a cert-manager issuer (`issuer`): cert-manager issues the certificates, signed by it.
     The issuer must write its CA to `ca.crt`, as the CA and Vault issuers do. Use a
     `ClusterIssuer`, or an external issuer with its `kind` and `group` (AWS PCA, Google CAS,
     …). A namespaced `Issuer` is rejected: the operator takes it over as its own and
     deletes it with the instance. Create the ClusterIssuer before the instance — the
     operator creates a self-signed ClusterIssuer under a name it can't find;
  3. a CA secret you provide (`rootCASecretName`): the operator issues certificates signed by it;
  4. otherwise the operator issues them: through cert-manager when it is installed, or else
     from a CA it generates once.

  Only one of `certificateSecretName`, `issuer` and `rootCASecretName` can be set. The
  certificate source can't be changed after creation, as a new CA would stop existing
  clients and members from trusting the instance.
- **`additionalNames`** (extra DNS names on the certificates) is part of the common TLS
  shape but is rejected for now: the operator can't add names to the certificates it issues
  ([percona/percona-postgresql-operator#1811](https://github.com/percona/percona-postgresql-operator/issues/1811)).
  Meanwhile, issue a certificate with the names yourself (for example a cert-manager
  `Certificate`) and set `certificateSecretName`.
- **Clients** need only the CA to verify the instance: the connection secret
  (`.status.connectionSecretRef.name`) carries it as `ca.crt`, and its `uri` sets `sslmode`
  to match the mode and how clients reach the instance.

#### Bring your own CA

Have cert-manager sign the instance's certificates with your company CA:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: company-ca
  namespace: cert-manager          # cert-manager's cluster resource namespace
type: kubernetes.io/tls
data:
  tls.crt: <base64 CA certificate>
  tls.key: <base64 CA key>
---
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: company-ca
spec:
  ca:
    secretName: company-ca
```

Then create the instance with the issuer
([`examples/instance-tls.yaml`](examples/instance-tls.yaml)):

```yaml
spec:
  parameters:
    tls:
      mode: requireTLS
      issuer:
        name: company-ca
        kind: ClusterIssuer
```

Clients verify the instance with the company CA, which `ca.crt` in the connection secret
also carries, for example with libpq's `sslmode=verify-full sslrootcert=ca.crt`.

#### Migrating from `replicationCertificateSecretName`

`replicationCertificateSecretName` was renamed to `internalCertificateSecretName`, the
name every provider uses. The old field is no longer accepted, and an Instance that still
sets it is held with a validation error (its cluster keeps running untouched). Right after
upgrading the provider, rename it in each Instance that sets it. The value stays the same,
so nothing restarts:

```sh
kubectl get instances -A -o json | jq -r '.items[]
  | select(.spec.parameters.tls.replicationCertificateSecretName)
  | "\(.metadata.namespace) \(.metadata.name) \(.spec.parameters.tls.replicationCertificateSecretName)"' |
while read -r ns name secret; do
  kubectl -n "$ns" patch instance "$name" --type=json -p "[
    {\"op\":\"remove\",\"path\":\"/spec/parameters/tls/replicationCertificateSecretName\"},
    {\"op\":\"add\",\"path\":\"/spec/parameters/tls/internalCertificateSecretName\",\"value\":\"$secret\"}]"
done
```

### Client access rules (pg_hba)

`pgHBA` declares which clients may connect to which databases as which users,
as [`pg_hba.conf`](https://www.postgresql.org/docs/current/auth-pg-hba-conf.html)
records, one per line (the UI has it under **Advanced Configuration**). Who may
do what inside a database is granted with roles, for example by the
user-management plugin.

```yaml
spec:
  components:
    engine:
      parameters:
        pgHBA: |
          # orders: only the orders service, only from the application network
          hostssl orders orders_app 10.42.0.0/16 scram-sha-256
          host    orders all        all          reject
```

- Records are checked in order, first match wins. The operator's own records
  come first (local superuser, certificate-authenticated replication,
  pgBouncer's and monitoring's users), so `pgHBA` can't lock the operator out.
  The default record, `hostssl all all all scram-sha-256`, comes last: anything
  no record matches is still let in over TLS with a password. To allow only
  what is listed, end with a `reject` record, such as `host all all all reject`.
- With `tls.mode: requireTLS`, `hostnossl all all all reject` goes before the
  records, so a `host` record can't admit unencrypted clients.
- Allowed: `host`, `hostssl` and `hostnossl` records; an address that is `all`,
  `samehost`, `samenet`, a CIDR range, an IP address and netmask, or a host
  name; the methods `scram-sha-256`, `md5`, `cert` (`hostssl` only), `ldap`,
  `radius` and `reject`, with `NAME=VALUE` options. The provider refuses the
  Instance otherwise: `trust` and `password` (cleartext), `local` records,
  `include` directives and `@file` references are not allowed. The operator
  mirrors `ldap` records to pgBouncer.
- The records go to the operator's `spec.authentication.rules`; Patroni
  applies changes with a configuration reload, without a restart.
- Connections through pgBouncer reach PostgreSQL from the pgBouncer pods, so
  address ranges must include them.
- Components that connect over the network, such as the user-management
  plugin (as the superuser and as database owners), are subject to the
  records too: don't reject them.

### Logs

PostgreSQL writes its server logs to files on the data volume
(`/pgdata/pgNN/log/`). The operator's
[log collector](https://docs.percona.com/percona-operator-for-postgresql/3.1.0/persistent-logging.html)
adds two sidecars to each instance pod: `logs` (Fluent Bit) streams those logs and the
pgBackRest logs to its stdout as JSON lines, where `kubectl logs` and the cluster's log
shipper pick them up, and `logrotate` caps the files on the data volume (rotated at 100 MB,
7 kept).

```bash
kubectl logs <instance-pod> -c logs
```

```yaml
spec:
  components:
    engine:
      parameters:
        logCollector:
          enabled: false   # unset: on for new instances, existing ones unchanged
```

- **Unset** turns it on for new instances and leaves existing instances as they are, so
  instances created before the log collector was available stay without it and upgrading
  the provider doesn't restart them. Set `enabled: true` to add it to an existing instance.
- Turning it on or off **restarts the instance pods** to add or remove the sidecars.
- The sidecars request 50m CPU and 64Mi memory each, limited to 350m and 200Mi. The image
  is the `fluentbit` entry of the [version catalog](definition/versions.yaml).
- The UI shows the switch under **Advanced Configuration**, on for new instances. Editing
  an existing instance shows it as set in the spec, off when unset: if an instance was
  created through the API without `enabled`, set it to keep the collector on.
- Logs are kept by the cluster's log pipeline, not the database: the files on the data
  volume only hold the latest rotations.

## Development

Requires Go (see [go.mod](go.mod)), Docker, Helm, kubectl, and a Kubernetes cluster you can
reach. [dev/README.md](dev/README.md) covers the environment end to end: the recommended
local k3d setup, running against a cluster you already have, and every `dev/.env` setting.

```bash
make dev-up             # local cluster + Tilt dev environment (see dev/README.md)
make generate           # RBAC, provider spec, Helm chart sync, docs/reference.md
make run                # run the provider locally against the cluster
make test-unit
make test-integration   # chainsaw suites
make test-e2e-cluster   # chainsaw suites that need a running PG operator (test/e2e-cluster)
make dev-down
```

`make help` lists every target. `make verify` fails when generated files are stale — run
`make generate` and commit the result — or when the chart is not stamped with the
OpenEverest the provider is built against or with its `appVersion`
(`go tool provider-sdk verify`).

The provider contract (`Validate` / `Sync` / `Status` / `Cleanup`), RBAC markers, watches,
code generation, and the backup/restore interfaces are documented once for all providers in
[PROVIDER_DEVELOPMENT.md](https://github.com/openeverest/provider-sdk/blob/main/PROVIDER_DEVELOPMENT.md).

### Layout

| Path | Purpose |
|---|---|
| `cmd/provider/` | Entry point |
| `internal/provider/` | `ProviderInterface` implementation, RBAC markers |
| `internal/common/` | Component name constants |
| `definition/` | Provider identity, component types, versions, topologies |
| `charts/provider-percona-postgresql/` | Helm chart (`generated/` is produced by `make generate`) |
| `docs/reference.md` | Parameter reference (generated by `make generate`) — do not edit |
| `hack/reference-docs/` | Generator of the parameter reference |
| `config/rbac/role.yaml` | Generated `ClusterRole` — do not edit |
| `examples/` | Example `Instance` resources |
| `dev/` | Tilt dev environment, `.env` configuration, k3d cluster config |
| `.github/workflows/` | CI: lint, build, unit, integration and e2e-cluster tests, release |

### Testing

- **Unit tests** — `make test-unit`.
- **Integration tests** — `make test-integration` runs the chainsaw suites.
- **E2E cluster tests** — `make test-e2e-cluster` runs chainsaw suites that need a running PG operator (`test/e2e-cluster`).
- **CI** — [.github/workflows/ci.yaml](.github/workflows/ci.yaml) runs lint, build, unit
  tests, generated-file verification, Helm lint, integration suites, and the e2e-cluster
  backup datasource suite on every pull request.

### Releasing

The provider release is the chart's `appVersion`, which `make generate` stamps into the
Provider's `spec.release.version` and into every BackupClass, both the chart's and those
the binary embeds. It is committed before the tag, not stamped at release time:

1. `make bump VERSION=X.Y.Z` sets `version` and `appVersion` in `Chart.yaml` and runs
   `make generate`. Add the `X.Y.x` row to the [compatibility table](#compatibility) if
   it is a new minor series, commit, and merge it through a pull request. A pre-release
   (`X.Y.Z-rc1`) needs its own bump commit too.
2. Tag that commit `vX.Y.Z` and push the tag. `build.yaml` first runs
   `go tool provider-sdk verify --release --version X.Y.Z` and fails, before building any
   image, unless the commit is stamped with `X.Y.Z` for a released OpenEverest; then it
   builds the image, and `release.yaml` runs the same check, publishes the chart and
   creates the GitHub release.

## Troubleshooting

```bash
kubectl logs -n everest-system deploy/provider-percona-postgresql -f
```

| Symptom | Where to look |
|---|---|
| `Instance` stuck in `Creating` | `kubectl describe instance <name>` conditions, then the provider logs |
| `Instance` not `Ready`, reason `ValidationFailed` | `kubectl describe instance <name>` Events and the `Ready` condition's message, then the provider logs |
| `Instance` `Stalled` | The `Ready` condition's reason and message: see [Status](#status) for the reasons this provider reports |
| No `Provider` resource in the cluster | Is the chart installed? Check the provider deployment logs |
| `Instance` ignored entirely | `spec.providerRef.name` must be `percona-postgresql` |
| `PerconaPGCluster` created but no pods | Inspect the `PerconaPGCluster` status — the failure is upstream in the operator |
| Point-in-time `Restore` `Failed` with "Restore ... started at ..., after the target" | An earlier in-place `Restore` of the `Instance` started after the target time and created a newer timeline. A recovery to the target would follow that timeline and miss the data at the target, so the provider refuses it. The check only sees `Restore` objects that still exist: if the earlier `Restore` was deleted, the recovery is not refused and can return the wrong data ([#104](https://github.com/openeverest/provider-percona-postgresql/issues/104)) |

## Contributing

Issues and pull requests are welcome. See
[PROVIDER_DEVELOPMENT.md](https://github.com/openeverest/provider-sdk/blob/main/PROVIDER_DEVELOPMENT.md)
and the [OpenEverest Code of Conduct](https://github.com/openeverest/openeverest/blob/main/CODE_OF_CONDUCT.md).

## Security

Report vulnerabilities per the
[OpenEverest security policy](https://github.com/openeverest/openeverest/blob/main/SECURITY.md).
Please do not open public issues for security reports.

## License

Apache License 2.0 — see [LICENSE](LICENSE) for details.
