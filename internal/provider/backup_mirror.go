package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	apicommon "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/backupstorageclasses/v2"
	s3class "github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/definition/backupclasses"
	"github.com/openeverest/provider-percona-postgresql/definition/backupclasses/pg"
	"github.com/openeverest/provider-percona-postgresql/internal/openeverestcompat"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Compile-time interface checks.
var _ controller.BackupMirror = (*Provider)(nil)

const (
	// maxPGBackRestRepos is the maximum number of repos pgBackRest supports (repo1..repo4).
	maxPGBackRestRepos = 4

	// annotationPGBackrestBackupJobType is the annotation the PG operator sets
	// on PerconaPGBackup CRs to indicate the backup's origin.
	// Known values: "manual", "replica-create".
	annotationPGBackrestBackupJobType = "pgv2.percona.com/pgbackrest-backup-job-type"

	// pgBackrestJobTypeReplicaCreate is the job-type annotation value for the
	// initial backup that the PG operator takes to bootstrap replicas. These
	// are internal operator backups and should not be mirrored.
	pgBackrestJobTypeReplicaCreate = "replica-create"

	// repoSlotMapAnnotation stores a stable JSON mapping of storage names to
	// repo slot indices (0-based) on the PerconaPGCluster. This prevents repo
	// slots from shifting when storages are added or removed. Core's
	// v1-to-v2 migration writes it on the clusters it adopts, so the key is
	// core's, under migration.openeverest.io/, not private to this provider.
	repoSlotMapAnnotation = "migration.openeverest.io/repo-slot-map"

	// pgBackRestConfigDirectory is where the operator mounts
	// spec.backups.pgbackrest.configuration.
	pgBackRestConfigDirectory = "/etc/pgbackrest/conf.d"

	// backupClassName is the BackupClass the provider ships, defined in
	// definition/backupclasses.
	backupClassName = "pg"
)

// Mirror implements controller.BackupMirror (optional). The runtime invokes
// Mirror() for operator backup events. Return a Backup CR to create it
// idempotently, or nil to skip (on-demand backups, missing Instance, or backups
// when Instance has no backup configuration).
func (p *Provider) Mirror(ctx context.Context, c client.Client, obj client.Object) (*backupv1.Backup, error) {
	pgBackup, ok := obj.(*pgv2.PerconaPGBackup)
	if !ok {
		return nil, fmt.Errorf("unexpected operator backup type %T", obj)
	}

	if !pgBackup.DeletionTimestamp.IsZero() {
		return nil, nil
	}

	// Skip backups that are already owned by an OpenEverest Backup CR (on-demand).
	for _, owner := range pgBackup.OwnerReferences {
		if owner.Controller != nil && *owner.Controller && owner.APIVersion == backupv1.GroupVersion.String() && owner.Kind == "Backup" {
			return nil, nil
		}
	}

	// The provider's own backups that complete a repo slot migration are
	// left out, like the operator's replica-create ones: nobody asked for
	// them. Their fixed name already keeps isScheduledBackup false.
	if isRepoMigrationBackup(pgBackup) {
		return nil, nil
	}

	// Determine if this is a scheduled backup.
	if !isScheduledBackup(pgBackup) {
		return nil, nil
	}

	// The PG operator only tracks the pgBackRest backup type (full/diff/incr)
	// it ran, parsed below from the generated name. The InstanceBackupSchedule
	// that produced it -- whose Name is what Backup.spec.scheduleName must
	// carry -- is resolved further down, once the storage is known, by
	// matching this type against the Instance's configured schedules.
	backupType := backupTypeFromOperatorBackup(pgBackup)

	instance := &oecorev1.Instance{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: pgBackup.Namespace, Name: pgBackup.Spec.PGCluster}, instance); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get instance %q: %w", pgBackup.Spec.PGCluster, err)
	}

	// Skip mirroring when the Instance is being deleted. During cascade
	// deletion the PerconaPGCluster is still running (and pgBackRest
	// schedules may fire new backups) but we must not create new Backup CRs
	// that would delay the Instance cleanup.
	if !instance.GetDeletionTimestamp().IsZero() {
		return nil, nil
	}

	if instance.Spec.Backup == nil || instance.Spec.Backup.ClassRef.Name == "" {
		return nil, nil
	}

	repoName := ""
	if pgBackup.Spec.RepoName != nil {
		repoName = *pgBackup.Spec.RepoName
	}
	if repoName == "" {
		return nil, nil
	}

	// Resolve the pgBackRest repo name (e.g. "repo1") back to the OpenEverest
	// storage name using the slot map persisted on the PerconaPGCluster.
	storageName, err := repoNameToStorageName(ctx, c, pgBackup.Namespace, pgBackup.Spec.PGCluster, repoName, pgBackup.Status.Destination)
	if err != nil {
		return nil, err
	}
	if storageName == "" {
		// Cannot resolve storage name; skip mirroring.
		return nil, nil
	}

	parameters, err := backupParametersForType(backupType)
	if err != nil {
		return nil, fmt.Errorf("encode backup parameters: %w", err)
	}

	return &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pgBackup.Name,
			Namespace: pgBackup.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: pgv2.GroupVersion.String(),
				Kind:       "PerconaPGBackup",
				Name:       pgBackup.Name,
				UID:        pgBackup.UID,
			}},
		},
		Spec: backupv1.BackupSpec{
			Origin: backupv1.BackupOrigin{
				Type:        backupv1.BackupOriginTypeInstance,
				InstanceRef: &apicommon.ObjectRef{Name: pgBackup.Spec.PGCluster},
			},
			ClassRef:     apicommon.ObjectRef{Name: instance.Spec.Backup.ClassRef.Name},
			StorageRef:   apicommon.ObjectRef{Name: storageName},
			ScheduleName: scheduleNameForType(instance.Spec.Backup, storageName, backupType),
			Parameters:   parameters,
		},
	}, nil
}

// backupParametersForType encodes backupType as the "pg" BackupClass's
// Backup.spec.parameters (PgBackupConfig), so mirrored Backups surface the
// pgBackRest type (full/diff/incr) the operator actually ran -- not just the
// implied "full" default -- the same way on-demand Backups do when a user
// sets spec.parameters.type.
func backupParametersForType(backupType pg.PgBackupType) (*runtime.RawExtension, error) {
	if !slices.Contains(pg.PgBackupTypes, backupType) {
		// Opaque fallback type (name couldn't be parsed); leave parameters
		// unset rather than encoding an invalid enum value.
		return nil, nil
	}
	raw, err := json.Marshal(pg.PgBackupConfig{Type: backupType})
	if err != nil {
		return nil, err
	}
	return &runtime.RawExtension{Raw: raw}, nil
}

// scheduleNameForType returns the user-facing Name of the
// InstanceBackupSchedule on storageName whose effective pgBackRest type
// (Parameters.type, default full) is backupType, so mirrored Backups carry
// the schedule's real identity rather than its type. When no schedule
// matches -- e.g. it was renamed or removed after the operator fired this
// backup -- backupType itself is used as a best-effort fallback so the field
// is never empty for a scheduled backup.
func scheduleNameForType(backup *oecorev1.InstanceBackupSpec, storageName string, backupType pg.PgBackupType) string {
	if backup == nil {
		return string(backupType)
	}
	for _, storage := range backup.Storages {
		if storage.StorageRef.Name != storageName {
			continue
		}
		for _, schedule := range storage.Schedules {
			cfg, err := parseBackupParameters(schedule.Parameters)
			if err != nil {
				continue
			}
			if backupTypeOf(cfg) == backupType {
				return schedule.Name
			}
		}
	}
	return string(backupType)
}

// repoNameToStorageName resolves a pgBackRest repo name (e.g. "repo1") back to
// the OpenEverest storage name by reading the slot map annotation from the
// PerconaPGCluster resource. destination is the backup's, "" while unknown. A
// backup of a repo that had the slot before, or that is dropped once its
// storage moved, has no storage: it can't be restored from the one that has
// the slot.
func repoNameToStorageName(ctx context.Context, c client.Client, namespace, clusterName, repoName, destination string) (string, error) {
	pgCluster := &pgv2.PerconaPGCluster{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: clusterName}, pgCluster); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("get PerconaPGCluster %q for repo slot map: %w", clusterName, err)
	}

	slotMap := loadRepoSlotMap(pgCluster)
	if slotMap == nil {
		return "", nil
	}

	// Reverse lookup: find the storage name that maps to this repo name's slot.
	for storageName, slot := range slotMap {
		if pgBackRestRepoName(slot) == repoName {
			if awaitsRepoSlot(pgCluster, storageName) || !isRepoDestination(pgCluster, repoName, destination) {
				return "", nil
			}
			return storageName, nil
		}
	}

	return "", nil
}

// isScheduledBackup determines whether a PerconaPGBackup was created by the
// PG operator for a CronJob-triggered (scheduled) backup.
//
// The PG operator creates PerconaPGBackup CRs for three kinds of backups:
//  1. replica-create — internal bootstrap backup (job-type annotation = "replica-create")
//  2. manual/on-demand — created by SyncBackup with an owner reference to a Backup CR
//  3. scheduled (cron) — auto-created for CronJob-triggered jobs, identified by
//     having generateName set and NOT being a replica-create backup
//
// On-demand backups are already filtered out by the owner-reference check in
// Mirror() before this function is called.
func isScheduledBackup(pgBackup *pgv2.PerconaPGBackup) bool {
	// Skip replica-create backups — these are internal operator backups for
	// bootstrapping replicas, not user-visible scheduled backups.
	if pgBackup.Annotations[annotationPGBackrestBackupJobType] == pgBackrestJobTypeReplicaCreate {
		return false
	}

	// The operator uses GenerateName when auto-creating PerconaPGBackup CRs
	// for CronJob-triggered backups. On-demand backups (created by SyncBackup)
	// use a fixed Name (matching the Backup CR name) and no GenerateName.
	return pgBackup.GenerateName != ""
}

// backupTypeFromOperatorBackup extracts the pgBackRest backup type
// (full/diff/incr) the PG operator ran for this scheduled PerconaPGBackup,
// parsed from its generated name.
func backupTypeFromOperatorBackup(pgBackup *pgv2.PerconaPGBackup) pg.PgBackupType {
	return deriveBackupType(pgBackup.Name, pgBackup.Spec.PGCluster, safeDerefString(pgBackup.Spec.RepoName))
}

// deriveBackupType extracts the pgBackRest backup type from a
// PG-operator-generated backup name. The naming convention is:
//
//	<cluster>-<repo>-<type>-<random>
//
// For example "inst-0hc-repo1-full-p9dz9" → "full".
// If the name doesn't match the expected pattern, the full name is returned
// as an opaque fallback.
func deriveBackupType(backupName, clusterName, repoName string) pg.PgBackupType {
	prefix := clusterName + "-" + repoName + "-"
	if !strings.HasPrefix(backupName, prefix) {
		// Cannot parse; use the backup name itself as an opaque fallback.
		return pg.PgBackupType(backupName)
	}
	remainder := strings.TrimPrefix(backupName, prefix)
	// remainder is "<type>-<random>" or "<type>-<random>-<random>".
	// Extract the type portion before the last dash-separated random suffix.
	parts := strings.SplitN(remainder, "-", 2)
	if len(parts) == 0 || parts[0] == "" {
		return pg.PgBackupType(backupName)
	}
	return pg.PgBackupType(parts[0])
}

// applyBackupSettings renders the Instance's backup configuration onto
// pgCluster. restoring must be the same value Sync computed with
// isRestoreRunning: while true, the orphaned-credential cleanup below is
// skipped, because ensureExternalBackupRepo may have added a repo (and its
// Secret) straight to the live PerconaPGCluster for a running Restore from
// an External Backup without that repo ever becoming part of
// Instance.Spec.Backup.Storages, the only thing this function's cleanup
// knows about. Sync itself skips applying pgCluster while restoring (see
// provider.go), so the live repo survives; without this guard the cleanup
// loop would still delete its Secret out from under the restore. Once the
// restore ends, the next non-restoring Sync removes both the ad hoc repo
// (by applying pgCluster, which never carries it) and its now-orphaned
// Secret (by this cleanup) together.
func applyBackupSettings(c *controller.Context, pgCluster *pgv2.PerconaPGCluster, restoring bool) (string, error) {
	if c.Instance().Spec.Backup == nil || !c.Instance().Spec.Backup.Enabled {
		backupsEnabled := false
		pgCluster.Spec.Backups.Enabled = &backupsEnabled
		pgCluster.Spec.Backups.PGBackRest.Repos = nil
		pgCluster.Spec.Backups.PGBackRest.Configuration = nil
		pgCluster.Spec.Backups.PGBackRest.Global = nil
		// Clean up all potential credential secrets, unless a restore is
		// running: see the restoring doc comment above.
		if !restoring {
			for i := 0; i < maxPGBackRestRepos; i++ {
				secretName := pgBackRestCredentialSecretName(c.Instance().Name, pgBackRestRepoName(i))
				orphan := &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      secretName,
						Namespace: c.Instance().Namespace,
					},
				}
				if err := c.Delete(orphan); err != nil && !apierrors.IsNotFound(err) {
					return "", fmt.Errorf("delete credential secret %q: %w", secretName, err)
				}
			}
		}
		// Clear the slot map annotation since backups are disabled.
		delete(pgCluster.Annotations, repoSlotMapAnnotation)
		return "", nil
	}

	backupClass, err := c.BackupClassForInstance()
	if err != nil {
		return "", &controller.BackupConfigError{Reason: "BackupClassLookupFailed", Message: err.Error()}
	}
	if err := controller.ValidateInstanceBackupAgainstClass(c.Instance(), backupClass); err != nil {
		reason := "InvalidBackupConfiguration"
		if errors.Is(err, controller.ErrBackupClassLimitsExceeded) {
			reason = controller.LimitsExceededReason
		}
		return "", &controller.BackupConfigError{Reason: reason, Message: err.Error()}
	}

	// pgCluster.Spec.Backups.PGBackRest.Image is normally already resolved
	// and gated by Sync before this is called (see provider.go), whether or
	// not backups are enabled. Only resolve it here as a fallback for
	// callers that build pgCluster from scratch: re-resolving it
	// unconditionally would overwrite Sync's gating with the ungated catalog
	// default, letting a provider upgrade that bumps it roll the pgBackRest
	// pods without maintenance approval.
	live := &pgv2.PerconaPGCluster{}
	if err := c.Get(live, c.Instance().Name); err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("get existing PerconaPGCluster for slot map: %w", err)
	}
	if pgCluster.Spec.Backups.PGBackRest.Image == "" {
		providerSpec, err := c.ProviderSpec()
		if err != nil {
			return "", err
		}
		pgBackRestImage := controller.GetDefaultImage(providerSpec, componentTypePGBackRest)
		if pgBackRestImage == "" {
			return "", &controller.BackupConfigError{Reason: "BackupImageUnavailable", Message: "cannot resolve default pgbackrest image from provider versions catalog"}
		}
		pgCluster.Spec.Backups.PGBackRest.Image = gatedPGBackRestImage(c, live, pgBackRestImage)
	}

	// Build a stable slot assignment: read existing mapping from the annotation
	// on the LIVE PGCluster (not the fresh in-memory one we're building), then
	// preserve slots for storages that still exist and assign free slots to new ones.
	if len(c.Instance().Spec.Backup.Storages) == 0 {
		return "", &controller.BackupConfigError{Reason: "NoStoragesConfigured", Message: "spec.backup.enabled=true requires at least one storage"}
	}
	for _, storage := range c.Instance().Spec.Backup.Storages {
		if storage.StorageRef.Name == "" {
			return "", &controller.BackupConfigError{Reason: "StorageReferenceMissing", Message: fmt.Sprintf("backup storage %q must set storageRef.name", storage.StorageRef.Name)}
		}
	}

	// No repo slot migration step while the operator runs a backup: see
	// unfinishedClusterBackup.
	pausedBy, err := unfinishedClusterBackup(c)
	if err != nil {
		return "", err
	}

	// The slots of unfinished migrations stay reserved. Finished ones are
	// dropped first, or a new storage could wait for their slot forever.
	existingSlots := loadRepoSlotMap(live)
	pending, _, err := pendingRepoSlotMigrations(c, live, reconcileRepoSlotMap(existingSlots, c.Instance().Spec.Backup.Storages), pausedBy)
	if err != nil {
		return "", err
	}
	slotMap := reconcileRepoSlotMap(existingSlots, c.Instance().Spec.Backup.Storages, pending...)
	for _, storage := range c.Instance().Spec.Backup.Storages {
		if _, ok := slotMap[storage.StorageRef.Name]; !ok {
			return "", &controller.BackupConfigError{Reason: "SlotAssignmentFailed", Message: fmt.Sprintf("no repo slot assigned for storage %q", storage.StorageRef.Name)}
		}
	}

	storages, err := c.BackupStorages()
	if err != nil {
		return "", fmt.Errorf("resolve backup storages: %w", err)
	}
	retiring, deferred, err := migrateRepoSlotPaths(c, live, slotMap, storages, pausedBy)
	if err != nil {
		return "", err
	}
	if !deferred {
		pausedBy = ""
	}

	// A storage that waits for a slot keeps the repo it has.
	toRender := maps.Clone(slotMap)
	var waiting bool
	for _, r := range retiring {
		if slotMap[r.Storage] == r.Slot {
			delete(toRender, r.Storage)
			waiting = true
		}
	}
	rendered, err := buildPGBackRestRepos(c, live, toRender)
	if err != nil {
		return "", err
	}
	// Keep every retiring slot rendered exactly as the live cluster has it
	// -- untouched -- until its replacement catches up; see
	// migrateRepoSlotPaths.
	var held []string
	for _, r := range retiring {
		repoName := pgBackRestRepoName(r.Slot)
		rendered.hold(live, repoName, pgBackRestCredentialSecretName(c.Name(), repoName))
		held = append(held, repoName)
	}
	switch foreign := foreignConfiguration(live, c.Name()); {
	case len(retiring) == 0 || len(foreign) == 0:
	case waiting && pausedBy == "":
		// Storages move in turns, so an old repo's slot is reused while
		// others still need their credentials. Not while a step is held
		// back for a backup: the split changes the configuration too.
		if err := rendered.splitForeignConfiguration(c, foreign, held); err != nil {
			return "", err
		}
	default:
		rendered.configuration = append(rendered.configuration, foreign...)
	}
	for _, secret := range rendered.secrets {
		if err := c.Apply(secret); err != nil {
			return "", fmt.Errorf("apply pgBackRest credential secret %q: %w", secret.Name, err)
		}
	}

	// The operator requires at least one repo while backups are enabled.
	backupsEnabled := len(rendered.repos) > 0
	pgCluster.Spec.Backups.Enabled = &backupsEnabled

	// Replace repos, configurations and global config entirely so removed
	// repos don't leave stale entries behind.
	pgCluster.Spec.Backups.PGBackRest.Repos = rendered.repos
	pgCluster.Spec.Backups.PGBackRest.Configuration = rendered.configuration
	pgCluster.Spec.Backups.PGBackRest.Global = rendered.global

	// trackLatestRestorableTime is the only source of the PITR window's end
	// (status.latestRestorableTime, see pitrWindow), but operators up to
	// 3.1.1 implement it with an archive_command that reports success when
	// "pgbackrest archive-push" fails, losing WAL from every repository:
	// https://github.com/openeverest/provider-percona-postgresql/issues/156.
	// It is therefore on only with an operator that has the fix: see
	// trackLatestRestorableTime. Without a repo there is nothing to archive
	// to, and tracking would still make the operator set
	// track_commit_timestamp, so it stays off.
	track := backupsEnabled && trackLatestRestorableTime(c, live)
	pgCluster.Spec.Backups.TrackLatestRestorableTime = &track

	// Persist the stable slot map annotation.
	saveRepoSlotMap(pgCluster, slotMap)
	saveRetiringRepoSlots(pgCluster, retiring)

	// Clean up credential secrets the configuration no longer mounts,
	// unless a restore is running: see the restoring doc comment above.
	if !restoring {
		for i := 0; i < maxPGBackRestRepos; i++ {
			secretName := pgBackRestCredentialSecretName(c.Instance().Name, pgBackRestRepoName(i))
			if _, mounted := rendered.secretNames[secretName]; mounted {
				continue
			}
			orphan := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      secretName,
					Namespace: c.Instance().Namespace,
				},
			}
			if err := c.Delete(orphan); err != nil && !apierrors.IsNotFound(err) {
				return "", fmt.Errorf("delete orphaned credential secret %q: %w", secretName, err)
			}
		}
	}

	return pausedBy, nil
}

// keepBackupSettings renders onto pgCluster the backup configuration the live
// cluster has, for when applyBackupSettings can't render the Instance's.
func keepBackupSettings(pgCluster, live *pgv2.PerconaPGCluster) {
	pgCluster.Spec.Backups = live.Spec.Backups
	// The operator's backup/restore triggers must stay operator-owned.
	pgCluster.Spec.Backups.PGBackRest.Manual = nil
	pgCluster.Spec.Backups.PGBackRest.Restore = nil
	// Dropping it from the apply would delete it and reshuffle repo slots.
	if slots := loadRepoSlotMap(live); slots != nil {
		saveRepoSlotMap(pgCluster, slots)
	}
	// Dropping it would end the migration: the next reconcile that renders
	// the backups would remove the old repo, ready or not.
	saveRetiringRepoSlots(pgCluster, loadRetiringRepoSlots(live))
}

// pgBackRestRepoName returns a pgBackRest repo name (repo1..repo4) for the
// given zero-based storage index.
func pgBackRestRepoName(index int) string {
	return fmt.Sprintf("repo%d", index+1)
}

// storageNameToRepoName resolves the pgBackRest repo name (repo1..repo4) for
// an OpenEverest storage name. If a PGCluster is provided, it reads the
// persisted slot map annotation for stable resolution; otherwise it computes
// the mapping from the current storages list.
func storageNameToRepoName(c *controller.Context, storageName string, pgCluster *pgv2.PerconaPGCluster) (string, bool) {
	if c.Instance().Spec.Backup == nil {
		return "", false
	}
	var existing repoSlotMap
	if pgCluster != nil {
		existing = loadRepoSlotMap(pgCluster)
	}
	slotMap := reconcileRepoSlotMap(existing, c.Instance().Spec.Backup.Storages, loadRetiringRepoSlots(pgCluster)...)
	slot, ok := slotMap[storageName]
	if !ok {
		return "", false
	}
	return pgBackRestRepoName(slot), true
}

// repoSlotMap maps storage names to their assigned repo slot indices (0-based).
type repoSlotMap map[string]int

// loadRepoSlotMap reads the stable slot mapping from the PGCluster annotation.
func loadRepoSlotMap(pgCluster *pgv2.PerconaPGCluster) repoSlotMap {
	if pgCluster.Annotations == nil {
		return nil
	}
	raw := pgCluster.Annotations[repoSlotMapAnnotation]
	if raw == "" {
		return nil
	}
	var m repoSlotMap
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return nil
	}
	return m
}

// saveRepoSlotMap persists the stable slot mapping as an annotation on the PGCluster.
func saveRepoSlotMap(pgCluster *pgv2.PerconaPGCluster, m repoSlotMap) {
	if pgCluster.Annotations == nil {
		pgCluster.Annotations = make(map[string]string)
	}
	data, _ := json.Marshal(m)
	pgCluster.Annotations[repoSlotMapAnnotation] = string(data)
}

// reconcileRepoSlotMap takes an existing slot map (possibly nil) and the current
// list of storages, and returns an updated map where:
// - Existing storages keep their previously assigned slots.
// - Removed storages are evicted (their slots become free).
// - New storages are assigned to the lowest available free slot. The slots of
// retiring aren't free: their repos still take WAL, see migrateRepoSlotPaths.
func reconcileRepoSlotMap(existing repoSlotMap, storages []oecorev1.InstanceBackupStorage, retiring ...retiringRepoSlot) repoSlotMap {
	result := make(repoSlotMap, len(storages))

	// Build a set of current storage names.
	currentNames := make(map[string]struct{}, len(storages))
	for _, s := range storages {
		currentNames[s.StorageRef.Name] = struct{}{}
	}

	// Track which slots are occupied.
	occupied := [maxPGBackRestRepos]bool{}
	for _, r := range retiring {
		if r.Slot >= 0 && r.Slot < maxPGBackRestRepos {
			occupied[r.Slot] = true
		}
	}

	// Preserve existing assignments for storages that still exist.
	for name, slot := range existing {
		if _, ok := currentNames[name]; ok && slot >= 0 && slot < maxPGBackRestRepos {
			result[name] = slot
			occupied[slot] = true
		}
	}

	// Assign free slots to new storages (those not yet in the result).
	for _, s := range storages {
		if _, ok := result[s.StorageRef.Name]; ok {
			continue
		}
		// Find the lowest free slot.
		for slot := 0; slot < maxPGBackRestRepos; slot++ {
			if !occupied[slot] {
				result[s.StorageRef.Name] = slot
				occupied[slot] = true
				break
			}
		}
	}

	return result
}

// repoPathMigrationAnnotation persists which repo slots are mid-migration.
// See migrateRepoSlotPaths.
const repoPathMigrationAnnotation = "migration.openeverest.io/repo-path-migrations"

// retiringRepoSlot is one storage's old repo slot, kept rendered verbatim
// (via pgBackRestRepos.hold) while its replacement -- the slot repoSlotMap
// now assigns Storage to -- catches up. While repoSlotMap still assigns Slot
// itself, Storage waits for a slot to move to. See migrateRepoSlotPaths.
type retiringRepoSlot struct {
	Slot    int    `json:"slot"`
	Storage string `json:"storage"`
}

// loadRetiringRepoSlots reads the in-progress repo slot migrations from the
// PGCluster annotation, nil when there are none.
func loadRetiringRepoSlots(pgCluster *pgv2.PerconaPGCluster) []retiringRepoSlot {
	if pgCluster == nil || pgCluster.Annotations == nil {
		return nil
	}
	raw := pgCluster.Annotations[repoPathMigrationAnnotation]
	if raw == "" {
		return nil
	}
	var out []retiringRepoSlot
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

// saveRetiringRepoSlots persists retiring as the PGCluster annotation,
// clearing it once no migration is in progress.
func saveRetiringRepoSlots(pgCluster *pgv2.PerconaPGCluster, retiring []retiringRepoSlot) {
	if len(retiring) == 0 {
		if pgCluster.Annotations != nil {
			delete(pgCluster.Annotations, repoPathMigrationAnnotation)
		}
		return
	}
	if pgCluster.Annotations == nil {
		pgCluster.Annotations = make(map[string]string)
	}
	data, _ := json.Marshal(retiring)
	pgCluster.Annotations[repoPathMigrationAnnotation] = string(data)
}

// repoStatusByName returns the live cluster's status entry for repoName,
// nil when stanza-create has never run for it (a brand-new cluster, or a
// repo just added and not yet reconciled by the operator).
func repoStatusByName(pgCluster *pgv2.PerconaPGCluster, repoName string) *upstreamv1beta1.RepoStatus {
	if pgCluster == nil || pgCluster.Status.PGBackRest == nil {
		return nil
	}
	for i := range pgCluster.Status.PGBackRest.Repos {
		if pgCluster.Status.PGBackRest.Repos[i].Name == repoName {
			return &pgCluster.Status.PGBackRest.Repos[i]
		}
	}
	return nil
}

// awaitsRepoSlot reports whether storageName still has a repo that is dropped
// once the storage gets another slot; see migrateRepoSlotPaths.
func awaitsRepoSlot(pgCluster *pgv2.PerconaPGCluster, storageName string) bool {
	slot, ok := loadRepoSlotMap(pgCluster)[storageName]
	return ok && slices.Contains(loadRetiringRepoSlots(pgCluster), retiringRepoSlot{Slot: slot, Storage: storageName})
}

// isRepoDestination reports whether destination, the operator's
// status.destination of a backup, is the repo pgCluster has as repoName now.
// It isn't when the slot had another repo at the time. An unknown destination
// or path counts as the same repo.
func isRepoDestination(pgCluster *pgv2.PerconaPGCluster, repoName, destination string) bool {
	if pgCluster == nil {
		return true
	}
	path := strings.TrimSuffix(pgCluster.Spec.Backups.PGBackRest.Global[repoName+"-path"], "/")
	return destination == "" || strings.HasSuffix(destination, path)
}

// repoHasSucceededBackup reports whether live has at least one Succeeded
// PerconaPGBackup in the repo it has as repoName now -- including the
// operator's own replica-create bootstrap backup, which fires automatically
// once a stanza exists and so is as good a "first backup" signal as any for
// migrateRepoSlotPaths.
func repoHasSucceededBackup(c *controller.Context, live *pgv2.PerconaPGCluster, repoName string) (bool, error) {
	list := &pgv2.PerconaPGBackupList{}
	if err := c.List(list); err != nil {
		return false, fmt.Errorf("list PerconaPGBackups: %w", err)
	}
	return len(currentRepoBackups(live, collectRepoBackups(list.Items, c.Name(), repoName))) > 0, nil
}

// currentRepoBackups returns the backups that are in the repo pgCluster has in
// their slot now.
func currentRepoBackups(pgCluster *pgv2.PerconaPGCluster, backups []pgv2.PerconaPGBackup) []pgv2.PerconaPGBackup {
	return slices.DeleteFunc(backups, func(b pgv2.PerconaPGBackup) bool {
		return !isRepoDestination(pgCluster, safeDerefString(b.Spec.RepoName), b.Status.Destination)
	})
}

// pendingRepoSlotMigrations returns the live cluster's repo slot migrations
// that have to go on. The ones whose new slot, as slotMap assigns it, has
// caught up are left out, which frees their old slot. With a
// foreignConfiguration all go on until the last one has caught up: it can
// hold the credentials of every old repo, so none of their slots can be
// reused while it is mounted. Storages that wait for a slot are left out too:
// migrateRepoSlotPaths decides on them anew.
func pendingRepoSlotMigrations(c *controller.Context, live *pgv2.PerconaPGCluster, slotMap repoSlotMap, pausedBy string) ([]retiringRepoSlot, bool, error) {
	var retiring, kept, complete []retiringRepoSlot
	for _, r := range loadRetiringRepoSlots(live) {
		// An entry for a storage no longer configured at all (e.g. removed
		// mid-migration) isn't kept: there is nothing left to wait for.
		newSlot, stillConfigured := slotMap[r.Storage]
		if stillConfigured && newSlot == r.Slot {
			continue
		}
		retiring = append(retiring, r)
		if !stillConfigured {
			continue
		}
		if repoName := pgBackRestRepoName(newSlot); isStanzaCreated(live, repoName) {
			hasBackup, err := repoHasSucceededBackup(c, live, repoName)
			if err != nil {
				return nil, false, err
			}
			if hasBackup {
				complete = append(complete, r)
				continue // migration complete
			}
		}
		kept = append(kept, r)
	}
	if len(kept) > 0 && len(foreignConfiguration(live, c.Name())) > 0 {
		return retiring, false, nil
	}
	if pausedBy != "" && len(complete) > 0 {
		// The old repos of complete migrations stay while a backup runs:
		// see unfinishedClusterBackup.
		return slices.DeleteFunc(retiring, func(r retiringRepoSlot) bool {
			return !slices.Contains(kept, r) && !slices.Contains(complete, r)
		}), true, nil
	}
	return kept, false, nil
}

// migrateRepoSlotPaths protects a live, already-archiving pgBackRest repo
// from having its path rewritten in place: doing so while WAL archiving is
// active can race an in-flight async archive-push, whose local worker
// processes re-read the config file independently of the process that
// started them and so can pick up the new path mid-flight, write a WAL
// segment under it before a stanza exists there, and make every later
// stanza-create on that path fail forever with "archive directory not
// empty". This happens on every v1-to-v2 adoption, because v2's computed
// path can never equal v1's, but it is not specific to adoption: any Instance
// whose storages change so that an existing slot's desired path moves can
// race the same way. See
// https://github.com/openeverest/provider-percona-postgresql/issues/173.
//
// For each storage whose desired path differs from what its currently
// assigned slot already has live, with a stanza already created there, this
// moves the storage (in slotMap, mutated in place) to a free slot instead of
// touching the live one, and returns the old slot as retiring: the caller
// must keep rendering it, verbatim, via pgBackRestRepos.hold, until the
// storage's new slot reports its own stanza created and at least one
// Succeeded backup. At that point the retiring entry is dropped here, and
// the old slot's repo and Secret stop being rendered on the next call -- the
// same way removing any other repo already works.
//
// With more storages to move than free slots they move in turns. One that has
// to wait is returned as retiring too, with slotMap still assigning it that
// slot: it keeps its repo until a slot is free.
//
// A slot is free when no storage has it and its repo is gone: not in the live
// cluster's spec, nor in the status the operator reports. A slot whose repo
// was only ever declared, never archived to yet (no status entry, or
// stanzaCreated still false), is safe to repoint in place: nothing has
// written there for the old path to conflict with.
//
// A storage new to the Instance can also be assigned the slot of a repo that
// is on its way out, or one that another storage has to move to. It gets
// another slot, or, when none is free, it is removed from slotMap and gets one
// on a later call.
//
// While pausedBy, a PerconaPGBackup the operator has not finished, is set it
// takes no step (see unfinishedClusterBackup): a storage that has to move
// waits, keeping its repo, and a complete migration keeps its old repo. It
// then reports whether that held a step back.
//
// Returns a *controller.BackupConfigError when a storage has to move but no
// slot will become free: all maxPGBackRestRepos are in active use, so the
// user must free one (e.g. remove an unused storage) before the path change
// can be applied safely. Not while pausedBy is set: the check is made once
// the backup has finished.
func migrateRepoSlotPaths(c *controller.Context, live *pgv2.PerconaPGCluster, slotMap repoSlotMap, storages []controller.ResolvedBackupStorage, pausedBy string) ([]retiringRepoSlot, bool, error) {
	retiring, deferred, err := pendingRepoSlotMigrations(c, live, slotMap, pausedBy)
	if err != nil {
		return nil, false, err
	}

	var onLive, occupied [maxPGBackRestRepos]bool
	for i := range onLive {
		onLive[i] = hasRepo(live, pgBackRestRepoName(i)) || isStanzaCreated(live, pgBackRestRepoName(i))
	}
	liveSlots := loadRepoSlotMap(live)
	// Without a slot map the cluster is adopted, and its repos belong to the
	// storages that are assigned their slots.
	isNew := make(map[string]bool, len(slotMap))
	for storage, slot := range slotMap {
		_, assigned := liveSlots[storage]
		isNew[storage] = !assigned && (len(liveSlots) > 0 || !onLive[slot])
		if !isNew[storage] {
			occupied[slot] = true
		}
	}
	migrating := make(map[string]bool, len(retiring))
	for _, r := range retiring {
		occupied[r.Slot] = true
		migrating[r.Storage] = true
	}
	freeSlot := func() int {
		for i := range occupied {
			if !occupied[i] && !onLive[i] {
				return i
			}
		}
		return -1
	}

	global := live.Spec.Backups.PGBackRest.Global
	mustMove := func(s controller.ResolvedBackupStorage) bool {
		repoName := pgBackRestRepoName(slotMap[s.Name()])
		livePath, ok := global[repoName+"-path"]
		return s.Apply() && ok && strings.TrimPrefix(livePath, "/") != s.Path && isStanzaCreated(live, repoName)
	}

	var waiting []retiringRepoSlot
	for _, s := range storages {
		slot, ok := slotMap[s.Name()]
		if !ok || isNew[s.Name()] || migrating[s.Name()] || !mustMove(s) {
			continue
		}
		old := retiringRepoSlot{Slot: slot, Storage: s.Name()}
		newSlot := freeSlot()
		if newSlot == -1 || pausedBy != "" {
			deferred = deferred || newSlot != -1
			waiting = append(waiting, old)
			continue
		}
		occupied[newSlot] = true
		slotMap[s.Name()] = newSlot
		retiring = append(retiring, old)
	}
	if len(waiting) > 0 && len(retiring) == 0 && !slices.Contains(occupied[:], false) && pausedBy == "" {
		repoName := pgBackRestRepoName(waiting[0].Slot)
		return nil, false, &controller.BackupConfigError{
			Reason: "RepoSlotMigrationBlocked",
			Message: fmt.Sprintf(
				"backup storage %q now renders to a different path than the live, already-archiving %s (%s): "+
					"moving it needs a free repo slot to stage the switch safely, but all %d are in use; "+
					"free one by removing an unused storage",
				waiting[0].Storage, repoName, global[repoName+"-path"], maxPGBackRestRepos),
		}
	}

	for _, s := range storages {
		slot, ok := slotMap[s.Name()]
		if !ok || migrating[s.Name()] || !isNew[s.Name()] {
			continue
		}
		stale := onLive[slot] && (mustMove(s) || !hasRepo(live, pgBackRestRepoName(slot)))
		if !occupied[slot] && !stale && len(waiting) == 0 {
			occupied[slot] = true
			continue
		}
		newSlot := freeSlot()
		switch {
		case newSlot != -1 && pausedBy != "" && !occupied[slot] && mustMove(s):
			// It would move off a live repo, which waits for the backup.
			occupied[slot] = true
			waiting = append(waiting, retiringRepoSlot{Slot: slot, Storage: s.Name()})
			deferred = true
		case newSlot != -1:
			if !occupied[slot] && mustMove(s) {
				occupied[slot] = true
				retiring = append(retiring, retiringRepoSlot{Slot: slot, Storage: s.Name()})
			}
			occupied[newSlot] = true
			slotMap[s.Name()] = newSlot
		case len(slotMap) == 1 && mustMove(s):
			// No other storage has a repo, and the cluster needs one.
			waiting = append(waiting, retiringRepoSlot{Slot: slot, Storage: s.Name()})
		default:
			delete(slotMap, s.Name())
		}
	}

	return append(retiring, waiting...), deferred, nil
}

// pgBackRestCredentialSecretName returns a deterministic name for the
// pgBackRest credential Secret derived from the instance and storage names.
func pgBackRestCredentialSecretName(instanceName, storageName string) string {
	return instanceName + "-pgbackrest-" + storageName + "-creds"
}

// pgBackRestRepos is the pgBackRest configuration of an Instance's backup
// storages.
type pgBackRestRepos struct {
	repos         []upstreamv1beta1.PGBackRestRepo
	configuration []corev1.VolumeProjection
	global        map[string]string
	// secrets are the credential Secrets to apply.
	secrets []*corev1.Secret
	// secretNames are the credential Secrets configuration mounts.
	secretNames map[string]struct{}
}

// buildPGBackRestRepos renders every spec.backup.storages entry as the
// pgBackRest repo of its slot. An entry that must not be rendered keeps the
// repo, repoN-* options and credentials projection the live cluster has for
// it, and is left out while the live cluster has none. So is an entry without
// a slot.
func buildPGBackRestRepos(c *controller.Context, live *pgv2.PerconaPGCluster, slotMap repoSlotMap) (pgBackRestRepos, error) {
	storages, err := c.BackupStorages()
	if err != nil {
		return pgBackRestRepos{}, fmt.Errorf("resolve backup storages: %w", err)
	}
	liveSlots := loadRepoSlotMap(live)
	out := pgBackRestRepos{global: map[string]string{}, secretNames: map[string]struct{}{}}
	for _, s := range storages {
		slot, ok := slotMap[s.Name()]
		if !ok {
			continue // waits for a slot, see migrateRepoSlotPaths.
		}
		repoName := pgBackRestRepoName(slot)
		secretName := pgBackRestCredentialSecretName(c.Name(), repoName)

		if s.Apply() {
			r, err := buildPGBackRestS3Repo(c, s.Storage, repoName, s.Path, secretName)
			if err == nil {
				if len(s.Entry.Schedules) > 0 {
					sched, err := buildPGBackRestSchedules(s.Entry.Schedules)
					if err != nil {
						return pgBackRestRepos{}, &controller.BackupConfigError{Reason: "InvalidScheduleParameters", Message: err.Error()}
					}
					r.repo.BackupSchedules = sched
					if err := applyRetentionConfig(r.global, repoName, s.Entry.Schedules); err != nil {
						return pgBackRestRepos{}, &controller.BackupConfigError{Reason: "RetentionTypeUnsupported", Message: err.Error()}
					}
				}
				out.repos = append(out.repos, r.repo)
				maps.Copy(out.global, r.global)
				out.configuration = append(out.configuration, r.projection)
				out.secrets = append(out.secrets, r.secret)
				out.secretNames[secretName] = struct{}{}
				continue
			}
			c.RejectBackupStorage(s.Name(), err)
		}

		if liveSlot, onLive := liveSlots[s.Name()]; onLive && liveSlot == slot {
			out.hold(live, repoName, secretName)
		}
	}
	return out, nil
}

// hold copies what the live cluster has for the repo repoName.
func (r *pgBackRestRepos) hold(live *pgv2.PerconaPGCluster, repoName, secretName string) {
	pgBackRest := live.Spec.Backups.PGBackRest
	for _, repo := range pgBackRest.Repos {
		if repo.Name == repoName {
			r.repos = append(r.repos, repo)
		}
	}
	for k, v := range pgBackRest.Global {
		if strings.HasPrefix(k, repoName+"-") {
			r.global[k] = v
		}
	}
	for _, projection := range pgBackRest.Configuration {
		if projection.Secret != nil && projection.Secret.Name == secretName {
			r.configuration = append(r.configuration, projection)
			r.secretNames[secretName] = struct{}{}
		}
	}
}

// pgBackRestRepoOption matches a line of a pgBackRest configuration file that
// sets an option of one repo.
var pgBackRestRepoOption = regexp.MustCompile(`^(repo[1-9][0-9]*)-[a-z0-9-]+\s*=`)

// splitForeignConfiguration replaces the live cluster's foreignConfiguration:
// it renders the credentials it has for each of the held repos as the repo's
// own Secret, so that the slots of the other repos can be reused.
func (r *pgBackRestRepos) splitForeignConfiguration(c *controller.Context, foreign []corev1.VolumeProjection, held []string) error {
	// The contents are credentials, so no error may quote them.
	blocked := func(reason string) error {
		return &controller.BackupConfigError{
			Reason: "RepoSlotMigrationBlocked",
			Message: "backup storages have to move to other repos in turns, which needs separate credentials for each repo, but " +
				reason + "; free a repo slot by removing an unused storage",
		}
	}

	options := map[string][]string{}
	for _, projection := range foreign {
		if projection.Secret == nil {
			return blocked("the cluster's pgBackRest configuration has a source that is not a Secret")
		}
		name := projection.Secret.Name
		secret := &corev1.Secret{}
		if err := c.Get(secret, name); err != nil {
			if apierrors.IsNotFound(err) {
				return blocked(fmt.Sprintf("Secret %q does not exist", name))
			}
			return fmt.Errorf("get pgBackRest configuration secret %q: %w", name, err)
		}
		for file, data := range secret.Data {
			if len(projection.Secret.Items) > 0 && !slices.ContainsFunc(projection.Secret.Items, func(i corev1.KeyToPath) bool { return i.Key == file }) {
				continue
			}
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if line == "" || line == "[global]" || strings.HasPrefix(line, "#") {
					continue
				}
				option := pgBackRestRepoOption.FindStringSubmatch(line)
				if option == nil {
					return blocked(fmt.Sprintf("key %q of Secret %q has more than options of repos", file, name))
				}
				options[option[1]] = append(options[option[1]], line)
			}
		}
	}

	for _, repoName := range held {
		secretName := pgBackRestCredentialSecretName(c.Name(), repoName)
		if _, mounted := r.secretNames[secretName]; mounted {
			continue
		}
		if len(options[repoName]) == 0 {
			return blocked("there are none for " + repoName)
		}
		r.secrets = append(r.secrets, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: c.Namespace()},
			StringData: map[string]string{
				repoName + "-s3-credentials.conf": "[global]\n" + strings.Join(options[repoName], "\n") + "\n",
			},
		})
		r.configuration = append(r.configuration, corev1.VolumeProjection{
			Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}},
		})
		r.secretNames[secretName] = struct{}{}
	}
	return nil
}

// foreignConfiguration returns every projection of the live cluster that
// this provider doesn't render itself. An adopted cluster reads its repos'
// credentials from one: OpenEverest v1 has a single Secret for all repos,
// <cluster>-pgbackrest-secrets. Without it pgBackRest refuses every command,
// for every repo, as long as such a repo is configured. It also refuses them
// when another file sets the same repo's credentials again.
func foreignConfiguration(live *pgv2.PerconaPGCluster, clusterName string) []corev1.VolumeProjection {
	own := make(map[string]struct{}, maxPGBackRestRepos)
	for i := range maxPGBackRestRepos {
		own[pgBackRestCredentialSecretName(clusterName, pgBackRestRepoName(i))] = struct{}{}
	}
	var out []corev1.VolumeProjection
	for _, projection := range live.Spec.Backups.PGBackRest.Configuration {
		if projection.Secret != nil {
			if _, ok := own[projection.Secret.Name]; ok {
				continue
			}
		}
		out = append(out, projection)
	}
	return out
}

// pgBackRestS3Repo is a pgBackRest repo on an s3 BackupStorage, with the
// Secret pgBackRest reads its credentials and CA from.
type pgBackRestS3Repo struct {
	repo       upstreamv1beta1.PGBackRestRepo
	global     map[string]string
	secret     *corev1.Secret
	projection corev1.VolumeProjection
}

// buildPGBackRestS3Repo renders the s3 BackupStorage bs as the pgBackRest
// repo repoName, writing under path in the bucket and reading its
// credentials and CA from the Secret secretName.
func buildPGBackRestS3Repo(c *controller.Context, bs *backupv1.BackupStorage, repoName, path, secretName string) (pgBackRestS3Repo, error) {
	s3, creds, err := openeverestcompat.BackupStorageS3(c, bs)
	if err != nil {
		return pgBackRestS3Repo{}, err
	}
	if s3.EffectiveImplementation() == s3class.ImplementationGCS {
		return pgBackRestS3Repo{}, fmt.Errorf("pgBackRest cannot use GCS through its S3 API: %w", controller.ErrImplementationUnsupported)
	}
	endpoint, err := s3.Endpoint()
	if err != nil {
		return pgBackRestS3Repo{}, err
	}
	if !endpoint.Secure {
		return pgBackRestS3Repo{}, fmt.Errorf("pgBackRest cannot reach S3 over plain HTTP: %w", backupstorageclasses.ErrUnsupportedParameter)
	}
	tls, err := c.BackupStorageTLS(bs, backupclasses.TLSSupport(backupClassName, s3class.ClassName))
	if err != nil {
		return pgBackRestS3Repo{}, err
	}

	host := endpoint.HostPort()
	// pgBackRest connects to port 443 unless the endpoint names another.
	if endpoint.Port == 443 && !strings.Contains(endpoint.Host, ":") {
		host = endpoint.Host
	}
	r := pgBackRestS3Repo{
		repo: upstreamv1beta1.PGBackRestRepo{
			Name: repoName,
			S3: &upstreamv1beta1.RepoS3{
				Bucket:   bs.Spec.Location.ObjectStore.Bucket,
				Endpoint: host,
				Region:   s3.Region,
			},
		},
		global: map[string]string{repoName + "-path": "/" + path},
	}
	if s3.ForcePathStyle {
		r.global[repoName+"-s3-uri-style"] = "path"
	}
	if tls.InsecureSkipVerify {
		r.global[repoName+"-storage-verify-tls"] = "n"
	}

	data := map[string]string{
		repoName + "-s3-credentials.conf": fmt.Sprintf("[global]\n%s-s3-key=%s\n%s-s3-key-secret=%s\n",
			repoName, creds.AccessKeyID, repoName, creds.SecretAccessKey),
	}
	if tls.CA != nil {
		caKey := repoName + "-storage-ca.crt"
		data[caKey] = string(tls.CA)
		r.global[repoName+"-storage-ca-file"] = pgBackRestConfigDirectory + "/" + caKey
	}
	r.secret = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: c.Namespace()},
		StringData: data,
	}
	r.projection = corev1.VolumeProjection{
		Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}},
	}
	return r, nil
}

// buildPGBackRestSchedules translates the enabled schedules into the
// pgBackRest cron slots the operator understands: one per backup type
// (full/diff/incr), selected by each schedule's effective type
// (Parameters.type, default full) -- not by its Name, which is just the
// user-facing identifier mirrored onto Backup.spec.scheduleName. Validate
// rejects more than one enabled schedule resolving to the same type per
// storage.
func buildPGBackRestSchedules(schedules []oecorev1.InstanceBackupSchedule) (*upstreamv1beta1.PGBackRestBackupSchedules, error) {
	s := &upstreamv1beta1.PGBackRestBackupSchedules{}
	for _, schedule := range schedules {
		if !schedule.Enabled {
			continue
		}
		cfg, err := parseBackupParameters(schedule.Parameters)
		if err != nil {
			return nil, fmt.Errorf("schedule %q: %w", schedule.Name, err)
		}
		cron := schedule.Cron
		switch backupTypeOf(cfg) {
		case pg.PgBackupTypeFull:
			s.Full = &cron
		case pg.PgBackupTypeDiff:
			s.Differential = &cron
		case pg.PgBackupTypeIncr:
			s.Incremental = &cron
		}
	}
	return s, nil
}

// applyRetentionConfig sets pgBackRest retention global config keys based on
// the Retention field of each schedule. pgBackRest supports per-repo
// retention via global config keys:
//
//	repo<N>-retention-full      = full backups (count) or days (time) to retain
//	repo<N>-retention-full-type = "count" or "time"
//	repo<N>-retention-diff      = number of differential backups to retain (count only)
//
// When Retention is unset, no retention key is emitted and pgBackRest
// keeps all backups (its default).
func applyRetentionConfig(globalConfig map[string]string, repoName string, schedules []oecorev1.InstanceBackupSchedule) error {
	for _, schedule := range schedules {
		if !schedule.Enabled || schedule.Retention == nil {
			continue
		}
		cfg, err := parseBackupParameters(schedule.Parameters)
		if err != nil {
			return fmt.Errorf("schedule %q: %w", schedule.Name, err)
		}
		value, retentionType, err := pgBackRestRetention(schedule.Retention)
		if err != nil {
			return fmt.Errorf("schedule %q: %w", schedule.Name, err)
		}
		switch backupTypeOf(cfg) {
		case pg.PgBackupTypeFull:
			globalConfig[repoName+"-retention-full"] = value
			globalConfig[repoName+"-retention-full-type"] = retentionType
		case pg.PgBackupTypeDiff:
			if retentionType != "count" {
				return fmt.Errorf("schedule %q: pgBackRest only supports count retention for differential backups", schedule.Name)
			}
			globalConfig[repoName+"-retention-diff"] = value
		case pg.PgBackupTypeIncr:
			// pgBackRest does not have a separate retention key for
			// incremental backups — incremental retention is tied to the
			// full backup retention. Setting full retention here ensures
			// that old incremental chains are cleaned up when the parent
			// full backup expires.
			globalConfig[repoName+"-retention-full"] = value
			globalConfig[repoName+"-retention-full-type"] = retentionType
		}
	}
	return nil
}

var retentionDurationPattern = regexp.MustCompile(`^([1-9][0-9]*)([dwm])$`)

// daysPerRetentionUnit counts a month as 31 days so a time window is never
// shorter than requested; pgBackRest only expresses time retention in days.
var daysPerRetentionUnit = map[string]int{"d": 1, "w": 7, "m": 31}

// pgBackRestRetention returns the repo-retention value and type for r.
func pgBackRestRetention(r *oecorev1.BackupScheduleRetention) (value, retentionType string, err error) {
	switch r.Type {
	case oecorev1.BackupScheduleRetentionTypeCount:
		return strconv.Itoa(int(*r.Count)), "count", nil
	case oecorev1.BackupScheduleRetentionTypeTime:
		m := retentionDurationPattern.FindStringSubmatch(r.Duration)
		if m == nil {
			return "", "", fmt.Errorf("invalid retention duration %q", r.Duration)
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return "", "", fmt.Errorf("invalid retention duration %q: %w", r.Duration, err)
		}
		return strconv.Itoa(n * daysPerRetentionUnit[m[2]]), "time", nil
	default:
		return "", "", fmt.Errorf("unsupported retention type %q", r.Type)
	}
}

// OperatorBackupType implements controller.BackupMirror (optional).
func (p *Provider) OperatorBackupType() client.Object {
	return &pgv2.PerconaPGBackup{}
}

// pruneUnreferencedStorages removes storages from the Instance spec that have
// no schedules configured, are not referenced by any existing Backup CR, and
// are not the storage spec.dataSource depends on. This automatically frees
// repo slots when a storage is no longer in use. Returns true if the Instance
// was modified (and patched).
func pruneUnreferencedStorages(c *controller.Context) (bool, error) {
	if c.Instance().Spec.Backup == nil || len(c.Instance().Spec.Backup.Storages) == 0 {
		return false, nil
	}
	var dataSourceStorage string
	if ds := c.Instance().Spec.DataSource; ds != nil {
		name, err := dataSourceStorageName(c, ds)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, fmt.Errorf("resolve data source storage for pruning: %w", err)
		}
		dataSourceStorage = name
	}

	// List all Backup CRs for this instance.
	backups, err := c.BackupsForInstance()
	if err != nil {
		return false, fmt.Errorf("list backups for storage pruning: %w", err)
	}

	// Build a set of storage names that are still referenced by at least one
	// non-deleted Backup CR (regardless of state — even failed backups hold
	// data on the storage that we shouldn't orphan).
	referencedStorages := make(map[string]struct{})
	for i := range backups {
		if backups[i].DeletionTimestamp.IsZero() {
			referencedStorages[backups[i].Spec.StorageRef.Name] = struct{}{}
		}
	}

	// Filter: keep storages that have schedules, are referenced by backups,
	// or are what spec.dataSource reads from.
	var kept []oecorev1.InstanceBackupStorage
	for _, storage := range c.Instance().Spec.Backup.Storages {
		hasSchedules := len(storage.Schedules) > 0
		_, hasBackups := referencedStorages[storage.StorageRef.Name]
		isDataSourceStorage := dataSourceStorage != "" && storage.StorageRef.Name == dataSourceStorage
		if hasSchedules || hasBackups || isDataSourceStorage {
			kept = append(kept, storage)
		}
	}

	// Nothing to prune.
	if len(kept) == len(c.Instance().Spec.Backup.Storages) {
		return false, nil
	}

	// Patch the Instance to remove unreferenced storages.
	// When ALL storages are pruned, also disable backups to avoid an
	// inconsistent state (enabled=true with zero storages) that would
	// block reconciliation with a BackupConfigError.
	patch := c.Instance().DeepCopy()
	patch.Spec.Backup.Storages = kept
	if len(kept) == 0 {
		patch.Spec.Backup.Enabled = false
	}
	if err := c.Client().Patch(c.Context(), patch, client.MergeFrom(c.Instance())); err != nil {
		return false, fmt.Errorf("patch Instance to prune unreferenced storages: %w", err)
	}

	// Update the in-memory instance so subsequent logic uses the pruned list.
	c.Instance().Spec.Backup.Storages = kept
	if len(kept) == 0 {
		c.Instance().Spec.Backup.Enabled = false
	}

	return true, nil
}

// autoRegisterStorage checks if a BackupStorage resource with the given name
// exists and, if so, adds it to the Instance's storages list. This enables
// Backup CRs to reference storages that haven't been explicitly configured on
// the Instance yet — the provider auto-registers them on first use.
// Returns true if the storage was registered (Instance patched).
func autoRegisterStorage(c *controller.Context, storageName string) (bool, error) {
	// Verify the BackupStorage resource exists.
	if _, err := c.BackupStorage(storageName); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("lookup BackupStorage %q: %w", storageName, err)
	}

	// Ensure the Instance has backup configured.
	if c.Instance().Spec.Backup == nil {
		return false, nil
	}

	// Check we haven't exceeded the max repos limit.
	if len(c.Instance().Spec.Backup.Storages) >= maxPGBackRestRepos {
		return false, fmt.Errorf("cannot register storage %q: instance already has the maximum number of backup repositories (%d)", storageName, maxPGBackRestRepos)
	}

	// Add the storage to the Instance.
	newStorage := oecorev1.InstanceBackupStorage{
		StorageRef: apicommon.ObjectRef{Name: storageName},
	}

	patch := c.Instance().DeepCopy()
	patch.Spec.Backup.Storages = append(patch.Spec.Backup.Storages, newStorage)
	// Ensure backups are enabled so that the next Instance Sync will
	// configure repos on the PG cluster. Without this the storage is
	// registered but applyBackupSettings sees Enabled=false and keeps
	// backups disabled, leaving the backup stuck in Pending forever.
	patch.Spec.Backup.Enabled = true
	if err := c.Client().Patch(c.Context(), patch, client.MergeFrom(c.Instance())); err != nil {
		return false, fmt.Errorf("patch Instance to register storage %q: %w", storageName, err)
	}

	// Update in-memory instance.
	c.Instance().Spec.Backup.Storages = patch.Spec.Backup.Storages
	c.Instance().Spec.Backup.Enabled = true

	return true, nil
}
