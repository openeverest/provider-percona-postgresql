package provider

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/definition/backupclasses"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	componentTypePostgreSQL = "postgresql"
	componentTypePGBouncer  = "pgbouncer"
	componentTypePGBackRest = "pgbackrest"

	// Finalizers applied to the PerconaPGCluster resource to ensure proper
	// cleanup of dependent resources when the cluster is deleted. delete-pvc
	// (data volumes and database user Secrets) is left out when the engine's
	// storageReclaimPolicy asks to retain them.
	// NOTE: percona.com/delete-backups is intentionally omitted. Backup data
	// deletion is managed per-Backup via CleanupBackup, respecting each
	// Backup's DeletionPolicy (Delete vs Retain).
	finalizerDeleteSSL = "percona.com/delete-ssl"
	finalizerDeletePVC = "percona.com/delete-pvc"
	defaultUsername    = "postgres"
)

// Compile-time check that Provider implements the required interface.
var _ controller.ProviderInterface = (*Provider)(nil)

// Provider implements controller.ProviderInterface for the percona-postgresql Provider.
type Provider struct {
	controller.BaseProvider
	// client is injected separately from BaseProvider (see SetClient)
	// because BackupImporter.ImportBackups is called directly by the
	// reconciler, outside any Context, so it has no other way to read a
	// BackupStorage's credentials.
	client client.Client
	// apiReader reads from the API server, bypassing the cache. SyncBackup
	// uses it to confirm that a started Backup's PerconaPGBackup is really
	// gone before it gives the Backup up (see SetAPIReader).
	apiReader client.Reader
}

// SetClient injects the Kubernetes client into the provider.
// Must be called after reconciler.New() and before r.Start().
// TODO: this is not great, change the way manager is configured
// so injection is not necessary.
func (p *Provider) SetClient(c client.Client) {
	p.client = c
}

// SetAPIReader injects the manager's uncached reader. Without one, the
// Context's (cached) client is used.
func (p *Provider) SetAPIReader(r client.Reader) {
	p.apiReader = r
}

// New creates a new Provider instance.
func New() *Provider {
	p := &Provider{}

	p.BaseProvider = controller.BaseProvider{
		ProviderName: common.ProviderName,
		SchemeFuncs: []func(*runtime.Scheme) error{
			pgv2.AddToScheme,
			batchv1.AddToScheme,
			// StatefulSets and Deployments are read to tell whether the
			// cluster has rolled out, EndpointSlices whether it has a primary.
			appsv1.AddToScheme,
			discoveryv1.AddToScheme,
		},
		WatchConfigs: []controller.WatchConfig{
			controller.WatchOwned(&pgv2.PerconaPGCluster{}),
			controller.WatchOwned(&batchv1.Job{}),
			// Rotate the database password when the Instance-owned monitoring
			// Secret changes.
			controller.WatchOwned(&corev1.Secret{}),
			// Watch operator backups so the PITR window published by
			// BackupStorageStatuses refreshes as the operator stamps
			// latestRestorableTime on them. Operator backups are not owned by
			// the Instance, so map them to the parent via spec.pgCluster.
			controller.WatchExternal(&pgv2.PerconaPGBackup{},
				handler.EnqueueRequestsFromMapFunc(enqueueOperatorBackupInstance()),
			),
			// Watch Restores so the Instance stops reporting a restore as soon
			// as one reaches a terminal state. Restores are not owned by the
			// Instance, so map them via spec.instanceRef; without this the
			// Instance would keep reporting it until an unrelated event
			// arrived.
			controller.WatchExternal(&backupv1.Restore{},
				handler.EnqueueRequestsFromMapFunc(enqueueRestoreInstance()),
			),
			// Watch the cluster's StatefulSets and PGBouncer Deployment: the
			// Instance has converged only once they have rolled out, which the
			// operator's own status can report too early. Watch the
			// EndpointSlices of the Patroni leader Service: Patroni moves them
			// to a new primary without the operator's status changing. None of
			// them is owned by the Instance, so map them by cluster.
			controller.WatchExternal(&appsv1.StatefulSet{},
				handler.EnqueueRequestsFromMapFunc(enqueueClusterInstance()),
			),
			controller.WatchExternal(&appsv1.Deployment{},
				handler.EnqueueRequestsFromMapFunc(enqueueClusterInstance()),
			),
			controller.WatchExternal(&discoveryv1.EndpointSlice{},
				handler.EnqueueRequestsFromMapFunc(enqueueClusterInstance()),
			),
		},
	}
	p.SetShippedBackupClasses(backupclasses.Shipped())

	return p
}

// Sync ensures all required resources exist and are configured correctly.
//
// This is the main reconciliation logic. Create or update your
// operator's custom resource(s) based on the Instance spec.
func (p *Provider) Sync(c *controller.Context) error {
	l := log.FromContext(c.Context())
	l.Info("Syncing instance", "name", c.Name())

	defer l.Info("PostgreSQL cluster synced", "cluster", c.Name())

	meta := c.ObjectMeta(c.Name())
	meta.Finalizers = []string{finalizerDeleteSSL}
	if deleteStorageRequested(c.Instance()) {
		meta.Finalizers = append(meta.Finalizers, finalizerDeletePVC)
	}
	cluster := &pgv2.PerconaPGCluster{
		ObjectMeta: meta,
		Spec:       defaultSpec(),
	}

	// Converge CRVersion onto the running operator only with the owner's
	// approval: the bump rolls the instance, PgBouncer and pgBackRest pods.
	crVersion, err := convergedCRVersion(c)
	if err != nil {
		return err
	}
	cluster.Spec.CRVersion = crVersion

	providerSpec, err := c.ProviderSpec()
	if err != nil {
		return err
	}

	bundleComponents := map[string]string{}
	bundleName := controller.EffectiveVersionBundleName(providerSpec, c.Instance())
	if bundleName != "" {
		bundle, err := controller.ResolveVersionBundle(providerSpec, bundleName)
		if err != nil {
			return err
		}
		bundleComponents = bundle.Components
	}

	existingLogCollectorImage := ""
	live, err := getLiveCluster(c)
	if err != nil {
		return err
	}
	clusterExists := live.ResourceVersion != ""
	if err := syncDeletePVCFinalizer(c, live); err != nil {
		return err
	}

	// Get the engine component spec
	engine := c.Instance().Spec.Components[common.ComponentEngine]
	engineReplicas, ok := componentReplicas(c.Instance(), common.ComponentEngine)
	if !ok {
		return fmt.Errorf("instance spec has no %q component; this should be caught by Validate", common.ComponentEngine)
	}
	if len(cluster.Spec.InstanceSets) == 0 {
		cluster.Spec.InstanceSets = pgv2.PGInstanceSets{{Name: "instance1"}}
	}
	legacySize := legacyStorageSize(live)
	if !hasEngineStorageSize(engine) {
		// Legacy path, see legacyEngineStorage: the runtime reports
		// SpecOutdated as well.
		l.Info("The Instance sets no engine storage size; keeping the volumes at their current size",
			"field", "spec.components."+common.ComponentEngine+".storage.size", "size", legacySize.String())
	}
	applyEngineSizing(&cluster.Spec.InstanceSets[0], engine, engineReplicas,
		existingInstanceSetRequests(live), clusterExists, legacySize)
	if engine.SchedulingPolicy != nil && engine.SchedulingPolicy.Affinity != nil {
		cluster.Spec.InstanceSets[0].Affinity = engine.SchedulingPolicy.Affinity
	}
	cluster.Spec.InstanceSets[0].TopologySpreadConstraints = instanceSpreadConstraints(engine.SchedulingPolicy, c.Name(), cluster.Spec.InstanceSets[0].Name)
	engineVersion := engine.Version
	if engineVersion == "" {
		engineVersion = bundleComponents[common.ComponentEngine]
	}

	if parsedMajor, ok := parseMajorVersion(engineVersion); ok {
		cluster.Spec.PostgresVersion = parsedMajor
	}
	existingImage := live.Spec.Image
	liveUserSecretName := explicitPostgresUserSecretName(live)
	if live.Spec.LogCollector != nil {
		existingLogCollectorImage = live.Spec.LogCollector.Image
	}
	gisEnabled, err := engineGISEnabled(engine)
	if err != nil {
		return err
	}
	cluster.Spec.Image, err = resolveEngineImage(c, live, providerSpec, engine, engineVersion, existingImage)
	if err != nil {
		return err
	}
	if cluster.Spec.Backups.PGBackRest.Image == "" {
		if image := controller.GetDefaultImage(providerSpec, componentTypePGBackRest); image != "" {
			cluster.Spec.Backups.PGBackRest.Image = gatedPGBackRestImage(c, live, image)
		} else {
			return fmt.Errorf("cannot resolve default pgbackrest image from versions catalog")
		}
	}

	proxy := c.Instance().Spec.Components[common.ComponentProxy]
	proxyReplicas, ok := componentReplicas(c.Instance(), common.ComponentProxy)
	if !ok {
		return fmt.Errorf("instance spec has no %q component; this should be caught by Validate", common.ComponentProxy)
	}

	proxyType := proxy.Type
	if proxyType == "" {
		proxyType = controller.GetComponentType(providerSpec, common.ComponentProxy)
	}
	if proxyType != controller.GetComponentType(providerSpec, common.ComponentProxy) {
		return fmt.Errorf("instance spec has unsupported %q component type %q; only %q is supported", common.ComponentProxy, proxyType, controller.GetComponentType(providerSpec, common.ComponentProxy))
	}
	applyProxySizing(cluster.Spec.Proxy.PGBouncer, proxy, proxyReplicas, existingPGBouncerRequests(live), clusterExists)
	applyProxyScheduling(cluster.Spec.Proxy.PGBouncer, proxy.SchedulingPolicy, c.PodLabels(common.ComponentProxy))
	if proxy.Image != "" {
		cluster.Spec.Proxy.PGBouncer.Image = proxy.Image
	} else if cluster.Spec.Proxy.PGBouncer.Image == "" {
		proxyVersion := proxy.Version
		if proxyVersion == "" {
			proxyVersion = bundleComponents[common.ComponentProxy]
		}
		if proxyVersion != "" {
			cluster.Spec.Proxy.PGBouncer.Image = controller.GetImageForVersion(providerSpec, common.ComponentProxy, proxyVersion)
		}
		if cluster.Spec.Proxy.PGBouncer.Image == "" {
			image := controller.GetDefaultImage(providerSpec, componentTypePGBouncer)
			cluster.Spec.Proxy.PGBouncer.Image = image
		}
		if cluster.Spec.Proxy.PGBouncer.Image == "" {
			return fmt.Errorf("cannot resolve default pgbouncer image from versions catalog")
		}
	}
	labelPods(c, cluster)
	applyServiceExpose(cluster, engine, proxy)

	tls, err := tlsParameters(c.Instance())
	if err != nil {
		return err
	}
	configureTLS(cluster, tls)

	if err := applyEngineConfiguration(c, cluster); err != nil {
		return err
	}

	pgHBA, err := engineHBA(engine)
	if err != nil {
		return err
	}
	if err := applyPgHBA(cluster, pgHBA, tls); err != nil {
		return err
	}

	logCollector, err := logCollectorEnabled(engine)
	if err != nil {
		return err
	}
	if err := applyLogCollector(c, live, cluster, logCollector, existingLogCollectorImage, controller.GetDefaultImage(providerSpec, componentTypeFluentBit)); err != nil {
		return err
	}

	if err := applyProxyConfiguration(cluster, proxy); err != nil {
		return err
	}

	imageRolledOut, err := engineImageRolledOut(c, cluster.Spec.Image)
	if err != nil {
		return err
	}
	if err := applyGISInitSQL(c, cluster, gisEnabled, imageRolledOut); err != nil {
		return err
	}

	if err := applyPMM(c, cluster); err != nil {
		return err
	}

	if cluster.Spec.Proxy != nil && cluster.Spec.Proxy.PGBouncer != nil {
		cluster.Spec.Proxy.PGBouncer.ExposeSuperusers = true
	}
	applyUsers(cluster, liveUserSecretName)
	if err := configureMetricsExporters(c, cluster); err != nil {
		return err
	}
	if err := syncMonitoringUser(c, cluster); err != nil {
		return err
	}

	// Free the repo slots of storages that are no longer in use (see
	// pruneUnreferencedStorages).
	if _, err := pruneUnreferencedStorages(c); err != nil {
		return err
	}

	// Skip applying the cluster spec while a restore is actively running.
	// The Percona restore controller and the upstream Crunchy operator need
	// exclusive control over the cluster during the restore process (shutdown,
	// data directory replacement, restart). Applying our desired spec during
	// this window can conflict with their changes and cause the restore to
	// appear successful without actually changing the data. applyBackupSettings
	// also needs to know: see its restoring doc comment.
	restoring, err := isRestoreRunning(c)
	if err != nil {
		return err
	}

	// applyBackupSettings may return a BackupConfigError when the backup
	// configuration is incomplete (e.g. enabled=true but no storages). We
	// capture this error and defer returning it until after the cluster has
	// been applied so that the reconciler can still call Status() and update
	// the Instance status. The reconciler treats BackupConfigError specially
	// by setting the BackupConfigured condition to False rather than failing
	// the pass.
	//
	// It also returns the PerconaPGBackup it held a repo slot migration step
	// back for, if it did: see unfinishedClusterBackup.
	var backupConfigErr error
	migrationPausedBy, err := applyBackupSettings(c, cluster, restoring)
	if err != nil {
		if controller.AsBackupConfigError(err) == nil {
			return err
		}
		backupConfigErr = err
		// Preserve the existing cluster's backup configuration so we
		// don't apply an inconsistent spec (e.g. enabled=true with
		// zero repos) or accidentally wipe a previously working setup.
		existing := &pgv2.PerconaPGCluster{}
		if getErr := c.Get(existing, c.Name()); getErr == nil {
			keepBackupSettings(cluster, existing)
		}
		// If the cluster doesn't exist yet, defaultSpec() already has
		// backups disabled which is safe.
	}

	if restoring {
		l.Info("Restore is in progress, skipping cluster apply", "cluster", c.Name())
		if _, err := c.ReconcileDataSource(); err != nil {
			return err
		}
		return backupConfigErr
	}

	if err := applyDataSourceBootstrap(c, cluster); err != nil {
		return err
	}

	if err := applyCluster(c, cluster); err != nil {
		return err
	}

	if _, err := c.ReconcileDataSource(); err != nil {
		return err
	}

	// Also while the backup configuration has an error: the migrations it
	// left in place still have to complete.
	retryIn, waitingFor, err := ensureRepoMigrationBackups(c, time.Now())
	if err != nil {
		return err
	}
	if backupConfigErr == nil && migrationPausedBy != "" {
		return repoSlotMigrationPausedWait(c, migrationPausedBy, retryIn)
	}
	return syncOutcome(backupConfigErr, retryIn, waitingFor)
}

// syncOutcome is what a Sync that applied the cluster returns: the backup
// configuration error, if any, which the runtime reports as a problem;
// otherwise a wait until a migration backup is retried, because nothing else
// wakes the Instance up when the retry is due; otherwise nil. A Sync that
// held a repo slot migration step back for a backup returns
// repoSlotMigrationPausedWait instead.
func syncOutcome(backupConfigErr error, retryIn time.Duration, waitingFor string) error {
	switch {
	case backupConfigErr != nil:
		return backupConfigErr
	case retryIn > 0:
		return controller.WaitForDuration(waitingFor, retryIn)
	default:
		return nil
	}
}

// Status reports what the provider observes about the cluster.
func (p *Provider) Status(c *controller.Context) (controller.Status, error) {
	return observeStatus(c)
}

// isRestoreRunning reports whether a Restore of the Instance has not ended,
// including the one that seeds a new Instance from its data source.
func isRestoreRunning(c *controller.Context) (bool, error) {
	restores, err := c.RestoresForInstance()
	if err != nil {
		return false, fmt.Errorf("list restores for instance %q: %w", c.Name(), err)
	}

	for i := range restores {
		if restoreRunning(restores[i].Status.State) {
			return true, nil
		}
	}

	return false, nil
}

// explicitPostgresUserSecretName returns the Secret name the PerconaPGCluster's
// spec.users explicitly asks for the postgres user, or "" when it asks for
// none, in which case the operator applies its own default.
func explicitPostgresUserSecretName(cluster *pgv2.PerconaPGCluster) string {
	for _, u := range cluster.Spec.Users {
		if string(u.Name) == defaultUsername {
			return string(u.SecretName)
		}
	}
	return ""
}

// postgresUserSecretName returns the name of the Secret that holds the
// postgres user's credentials: the explicit one spec.users asks for, or the
// operator's default <cluster>-pguser-postgres when it asks for none.
func postgresUserSecretName(cluster *pgv2.PerconaPGCluster) string {
	if name := explicitPostgresUserSecretName(cluster); name != "" {
		return name
	}
	return postgresUserSecret(cluster.Name)
}

// applyEngineSizing sets the replicas, resources and data volume of the
// PostgreSQL instance set from the engine component.
//
// Absent resources and resources: {} both mean no requests or limits; the
// requests for limits the Instance sets come from defaultRequestsToLimits.
// legacySize is the volume size of an Instance that sets none, which only a
// pre-GA Instance can do (see legacyEngineStorage).
func applyEngineSizing(
	set *pgv2.PGInstanceSetSpec, engine oecorev1.ComponentSpec, replicas int32,
	existingRequests corev1.ResourceList, clusterExists bool, legacySize resource.Quantity,
) {
	set.Replicas = &replicas
	if engine.Resources != nil {
		set.Resources = *engine.Resources
	}
	defaultRequestsToLimits(&set.Resources, existingRequests, clusterExists)
	size := legacySize
	if hasEngineStorageSize(engine) {
		size = engine.Storage.Size
	}
	set.DataVolumeClaimSpec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: size}
	if engine.Storage != nil && engine.Storage.StorageClass != nil && *engine.Storage.StorageClass != "" {
		set.DataVolumeClaimSpec.StorageClassName = engine.Storage.StorageClass
	}
}

// hasEngineStorageSize reports whether the engine sets its volume size.
func hasEngineStorageSize(engine oecorev1.ComponentSpec) bool {
	return engine.Storage != nil && !engine.Storage.Size.IsZero()
}

// legacyStorageSize is the volume size for an Instance that sets none: the
// size the existing cluster already asks for, so nothing is resized, or the
// pre-GA fallback for a cluster not created yet (nil, or the empty object
// getLiveCluster returns). Legacy path, see legacyEngineStorage.
func legacyStorageSize(existing *pgv2.PerconaPGCluster) resource.Quantity {
	if existing != nil {
		for _, set := range existing.Spec.InstanceSets {
			if size, ok := set.DataVolumeClaimSpec.Resources.Requests[corev1.ResourceStorage]; ok && !size.IsZero() {
				return size
			}
		}
	}
	return resource.MustParse(legacyEngineStorage)
}

// applyProxySizing sets the PGBouncer replicas and resources from the proxy
// component. As for the engine, absent resources and resources: {} both mean
// no requests or limits.
func applyProxySizing(
	bouncer *pgv2.PGBouncerSpec, proxy oecorev1.ComponentSpec, replicas int32,
	existingRequests corev1.ResourceList, clusterExists bool,
) {
	bouncer.Replicas = &replicas
	if proxy.Resources != nil {
		bouncer.Resources = *proxy.Resources
	}
	defaultRequestsToLimits(&bouncer.Resources, existingRequests, clusterExists)
}

// defaultRequestsToLimits fills in a request for every limit that has none,
// so pods get QoS-guaranteed scheduling by default without the owner having
// to spell out requests identical to the limits they already set.
//
// existingRequests is what the live cluster already runs for this component
// (nil before it exists, or for a resource name it never had a request
// for). clusterExists distinguishes those two nil cases: for a cluster
// being created, a defaulted request is new information, not a change, so
// it applies directly. For a cluster that already exists, defaulting a
// request it never had (e.g. one OpenEverest v1 created, which set limits
// only) would silently edit its pod template and roll every pod for a
// no-op resource change; existingRequests[name] is instead preserved as-is,
// and a limit with no prior request of its own is left unset rather than
// defaulted now.
func defaultRequestsToLimits(res *corev1.ResourceRequirements, existingRequests corev1.ResourceList, clusterExists bool) {
	if res == nil || len(res.Limits) == 0 {
		return
	}
	for name, limit := range res.Limits {
		if _, ok := res.Requests[name]; ok {
			continue
		}
		value, hadRequest := existingRequests[name]
		if !hadRequest {
			if clusterExists {
				continue
			}
			value = limit
		}
		if res.Requests == nil {
			res.Requests = corev1.ResourceList{}
		}
		res.Requests[name] = value
	}
}

// existingInstanceSetRequests returns the live cluster's existing resource
// requests for its first (and only) instance set, nil when the cluster
// doesn't exist yet.
func existingInstanceSetRequests(live *pgv2.PerconaPGCluster) corev1.ResourceList {
	if len(live.Spec.InstanceSets) == 0 {
		return nil
	}
	return live.Spec.InstanceSets[0].Resources.Requests
}

// existingPGBouncerRequests returns the live cluster's existing PgBouncer
// resource requests, nil when the cluster or PgBouncer isn't configured
// yet.
func existingPGBouncerRequests(live *pgv2.PerconaPGCluster) corev1.ResourceList {
	if live.Spec.Proxy == nil || live.Spec.Proxy.PGBouncer == nil {
		return nil
	}
	return live.Spec.Proxy.PGBouncer.Resources.Requests
}

func applyServiceExpose(cluster *pgv2.PerconaPGCluster, engine, proxy oecorev1.ComponentSpec) {
	if expose := buildServiceExpose(engine.Service); expose != nil {
		cluster.Spec.Expose = expose
	}
	if expose := buildServiceExpose(engine.Service); expose != nil {
		cluster.Spec.ExposeReplicas = expose
	}

	if expose := buildServiceExpose(proxy.Service); expose != nil {
		if cluster.Spec.Proxy != nil && cluster.Spec.Proxy.PGBouncer != nil {
			cluster.Spec.Proxy.PGBouncer.ServiceExpose = expose
		}
	}
}

func buildServiceExpose(svc *oecorev1.Service) *pgv2.ServiceExpose {
	if svc == nil {
		return nil
	}

	expose := &pgv2.ServiceExpose{
		Type: string(svc.Type),
	}
	if len(svc.Annotations) > 0 {
		expose.Annotations = svc.Annotations
	}
	if svc.Type == corev1.ServiceTypeLoadBalancer {
		ranges := svc.LoadBalancerSourceRanges.NormalizedSourceRanges()
		if len(ranges) > 0 {
			expose.LoadBalancerSourceRanges = ranges
		}
	}
	return expose
}

func parseMajorVersion(version string) (int, bool) {
	if version == "" {
		return 0, false
	}

	majorPart := strings.SplitN(version, ".", 2)[0]
	major, err := strconv.Atoi(majorPart)
	if err != nil {
		return 0, false
	}

	return major, true
}

// pgBouncerEnabled reports whether PGBouncer is configured to run. It mirrors
// PGProxySpec.PGBouncerEnabled from newer versions of the PG operator.
func pgBouncerEnabled(cluster *pgv2.PerconaPGCluster) bool {
	proxy := cluster.Spec.Proxy
	if proxy == nil || proxy.PGBouncer == nil {
		return false
	}
	return proxy.PGBouncer.Replicas == nil || *proxy.PGBouncer.Replicas != 0
}

// pgBouncerLoadBalancerExposed reports whether the operator publishes a load
// balancer address for PGBouncer in status.host.
func pgBouncerLoadBalancerExposed(cluster *pgv2.PerconaPGCluster) bool {
	proxy := cluster.Spec.Proxy
	if proxy == nil || proxy.PGBouncer == nil || proxy.PGBouncer.ServiceExpose == nil {
		return false
	}
	return proxy.PGBouncer.ServiceExpose.Type == string(corev1.ServiceTypeLoadBalancer)
}

// replaceURIHost swaps the host of a connection URI and keeps its port,
// credentials, path and query.
func replaceURIHost(rawURI, host string) string {
	if rawURI == "" {
		return rawURI
	}
	parsed, err := url.Parse(rawURI)
	if err != nil {
		return rawURI
	}
	if port := parsed.Port(); port != "" {
		parsed.Host = net.JoinHostPort(host, port)
	} else {
		parsed.Host = host
	}
	return parsed.String()
}

// ensureSSLMode sets sslmode in the URI query parameters to mode, unless
// already set explicitly. PGBouncer deployed by the Percona PG operator
// always requires TLS; without this parameter clients attempt a plain-text
// connection first and get rejected with "no such user" / "SSL required".
func ensureSSLMode(rawURI, mode string) string {
	if rawURI == "" {
		return rawURI
	}
	parsed, err := url.Parse(rawURI)
	if err != nil {
		return rawURI
	}
	q := parsed.Query()
	if q.Get("sslmode") != "" {
		return rawURI
	}
	q.Set("sslmode", mode)
	parsed.RawQuery = q.Encode()
	return parsed.String()
}

// Cleanup handles deletion of provider-managed resources.
//
// Called when the Instance has a deletion timestamp set.
// Delete any resources that are not automatically cleaned up
// via owner references.
func (p *Provider) Cleanup(c *controller.Context) error {
	l := log.FromContext(c.Context())
	l.Info("Cleaning up instance", "name", c.Name())

	cluster := &pgv2.PerconaPGCluster{}
	err := c.Get(cluster, c.Name())
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Cluster is gone. Delete any leftover secrets that survived the
			// operator's finalizers due to race conditions between the Percona
			// operator's cleanup and the upstream controller recreating them.
			return p.deleteLeftoverSecrets(c)
		}
		return fmt.Errorf("get PerconaPGCluster %q: %w", c.Name(), err)
	}

	if cluster.GetDeletionTimestamp().IsZero() {
		// The policy may have changed since the last Sync.
		if err := syncDeletePVCFinalizer(c, cluster); err != nil {
			return err
		}
		if err := c.Delete(cluster); err != nil {
			return fmt.Errorf("delete PerconaPGCluster %q: %w", c.Name(), err)
		}
		l.Info("Issued delete for PerconaPGCluster", "cluster", c.Name())
	}

	// Keep the Instance finalizer until the managed PG CR is fully removed.
	return controller.WaitFor("waiting for PerconaPGCluster to be deleted")
}

// deleteLeftoverSecrets removes secrets created by the PG operator that may
// survive cluster deletion due to a race condition between the operator's
// finalizer cleanup and the upstream Crunchy controller reconciling.
//
// TODO: Remove this workaround once Percona PG operator 3.1.0 is adopted,
// which fixes the race upstream: https://perconadev.atlassian.net/browse/K8SPG-1010
//
// When the data volumes are retained, the database user Secrets stay too, so
// an Instance re-created on that data keeps its passwords.
func (p *Provider) deleteLeftoverSecrets(c *controller.Context) error {
	l := log.FromContext(c.Context())

	secretList := &corev1.SecretList{}
	if err := c.List(secretList, client.MatchingLabels{
		"postgres-operator.crunchydata.com/cluster": c.Name(),
	}); err != nil {
		return fmt.Errorf("list leftover secrets for cluster %q: %w", c.Name(), err)
	}

	deleteStorage := deleteStorageRequested(c.Instance())
	for i := range secretList.Items {
		if !deleteStorage && secretList.Items[i].Labels["postgres-operator.crunchydata.com/role"] == "pguser" {
			continue
		}
		l.Info("Deleting leftover secret", "secret", secretList.Items[i].Name)
		if err := c.Delete(&secretList.Items[i]); err != nil {
			return fmt.Errorf("delete leftover secret %q: %w", secretList.Items[i].Name, err)
		}
	}

	return nil
}
