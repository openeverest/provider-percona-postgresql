package provider

import (
	"context"
	"fmt"
	"maps"
	"path"
	"strings"
	"time"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	apicommon "github.com/openeverest/openeverest/api/v2/common/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/definition/backupclasses/pg"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	instanceNameLabelKey = "instanceName"

	// finalizerDeleteBackupData is the finalizer the Percona PG operator
	// sets on every PerconaPGBackup. When present during deletion, the
	// operator purges the backup data from storage. We remove it when the
	// OpenEverest Backup's DeletionPolicy is Retain so data is preserved.
	finalizerDeleteBackupData = "internal.percona.com/delete-backup"
)

// Compile-time interface checks.
var _ controller.BackupProvider = (*Provider)(nil)
var _ controller.BackupWatcher = (*Provider)(nil)
var _ controller.RestoreWatcher = (*Provider)(nil)

// SyncBackup creates or updates the operator's backup resource, sets a controller
// reference from the Backup CR to enable owner-based watches, and maps operator
// status to OpenEverest states.
//
// It creates a PerconaPGBackup only for a Backup that has not started. The
// runtime keeps syncing finished Backups; one whose PerconaPGBackup is gone
// is handled by operatorBackupGoneStatus and never taken again.
func (p *Provider) SyncBackup(c *controller.Context, backup *backupv1.Backup) (controller.BackupExecutionStatus, error) {
	l := log.FromContext(c.Context())
	l.Info("Syncing backup", "name", backup.Name)

	if backup.Labels == nil {
		backup.Labels = map[string]string{}
	}
	if backup.Labels[instanceNameLabelKey] != backup.Spec.Origin.InstanceRef.Name {
		origBackupCR := backup.DeepCopy()
		backup.Labels[instanceNameLabelKey] = backup.Spec.Origin.InstanceRef.Name
		if err := c.Client().Patch(c.Context(), backup, client.MergeFrom(origBackupCR)); err != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("patch Backup %q labels: %w", backup.Name, err)
		}
		// Re-fetch the backup to ensure we have the latest resource version
		// before using it as a controller reference owner.
		if err := c.Client().Get(c.Context(), client.ObjectKeyFromObject(backup), backup); err != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("re-fetch Backup %q after label patch: %w", backup.Name, err)
		}
	}

	opRef := &apicommon.TypedObjectRef{
		Group: pgv2.GroupVersion.Group,
		Kind:  "PerconaPGBackup",
		Name:  backup.Name,
	}
	managedByRuntime := backup.Spec.ScheduleName == ""
	ensureBackupControllerReference := func(opBackup *pgv2.PerconaPGBackup) error {
		if err := controllerutil.SetControllerReference(backup, opBackup, c.Client().Scheme()); err != nil {
			return fmt.Errorf("set backup controller reference: %w", err)
		}
		return nil
	}

	opBackup := &pgv2.PerconaPGBackup{}
	opBackupKey := client.ObjectKey{Namespace: backup.Namespace, Name: backup.Name}
	err := c.Client().Get(c.Context(), opBackupKey, opBackup)
	if apierrors.IsNotFound(err) && backupStarted(backup) {
		// A Backup that started is never taken again: a new PerconaPGBackup
		// under its name would be a newer backup behind its old startedAt.
		// The cache may not hold a PerconaPGBackup created moments ago yet,
		// so ask the API server before giving the Backup up.
		err = p.uncachedReader(c).Get(c.Context(), opBackupKey, opBackup)
		if apierrors.IsNotFound(err) {
			return operatorBackupGoneStatus(c, backup, opRef)
		}
	}
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return controller.BackupExecutionStatus{}, fmt.Errorf("get PerconaPGBackup %q: %w", backup.Name, err)
		}

		if !managedByRuntime {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           "Waiting for operator scheduled backup",
				OperatorBackupRef: opRef,
			}, nil
		}

		backupParams, paramsErr := parseBackupParameters(backup.Spec.Parameters)
		if paramsErr != nil {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStateFailed,
				Message:           fmt.Sprintf("spec.parameters: %v", paramsErr),
				OperatorBackupRef: opRef,
			}, nil
		}

		pgCluster := &pgv2.PerconaPGCluster{}
		if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: backup.Namespace, Name: backup.Spec.Origin.InstanceRef.Name}, pgCluster); err != nil {
			// A Backup taken right after its Instance was created can get
			// here first. Wait: Failed is terminal, so the Backup would
			// never run.
			if apierrors.IsNotFound(err) {
				return controller.BackupExecutionStatus{
					State:             backupv1.BackupStatePending,
					Message:           fmt.Sprintf("Waiting for PerconaPGCluster %q", backup.Spec.Origin.InstanceRef.Name),
					OperatorBackupRef: opRef,
				}, nil
			}
			return controller.BackupExecutionStatus{}, fmt.Errorf("get PerconaPGCluster %q: %w", backup.Spec.Origin.InstanceRef.Name, err)
		}

		// Ensure the storage referenced by this backup is registered on the Instance.
		// This must happen before checking if backups are enabled, because when all
		// storages were pruned the provider disables backups — auto-registering the
		// storage will trigger the next Instance Sync to re-enable them.
		repoName, found := storageNameToRepoName(c, backup.Spec.StorageRef.Name, pgCluster)
		if !found {
			if registered, err := autoRegisterStorage(c, backup.Spec.StorageRef.Name); err != nil {
				return controller.BackupExecutionStatus{
					State:             backupv1.BackupStateFailed,
					Message:           fmt.Sprintf("Failed to auto-register storage %q: %v", backup.Spec.StorageRef.Name, err),
					OperatorBackupRef: opRef,
				}, nil
			} else if !registered {
				return controller.BackupExecutionStatus{
					State:             backupv1.BackupStatePending,
					Message:           fmt.Sprintf("Waiting for storage %q to be configured on the instance", backup.Spec.StorageRef.Name),
					OperatorBackupRef: opRef,
				}, nil
			}
			// Storage was registered — requeue to let the next Sync configure the repo.
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           fmt.Sprintf("Storage %q registered on the instance, waiting for repo configuration", backup.Spec.StorageRef.Name),
				OperatorBackupRef: opRef,
			}, nil
		}

		if !pgCluster.Spec.Backups.IsEnabled() || len(pgCluster.Spec.Backups.PGBackRest.Repos) == 0 {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           "Waiting for backup repos to be configured on the cluster",
				OperatorBackupRef: opRef,
			}, nil
		}

		if !hasRepo(pgCluster, repoName) {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           fmt.Sprintf("Waiting for repo %q to be configured on the cluster", repoName),
				OperatorBackupRef: opRef,
			}, nil
		}

		// The repo it has now is dropped once it moved, with the backup.
		if awaitsRepoSlot(pgCluster, backup.Spec.StorageRef.Name) {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           fmt.Sprintf("Waiting for storage %q to move to another repo", backup.Spec.StorageRef.Name),
				OperatorBackupRef: opRef,
			}, nil
		}

		// Wait for the cluster to finish initializing (e.g. stanza-create)
		// before creating the backup. When a new storage is added the operator
		// needs to initialize the pgBackRest stanza which briefly puts the
		// cluster into the "initializing" state. Creating a backup before this
		// completes almost always results in a failure.
		if pgCluster.Status.State == pgv2.AppStateInit {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           "Waiting for the cluster to finish initializing",
				OperatorBackupRef: opRef,
			}, nil
		}

		if !isStanzaCreated(pgCluster, repoName) {
			return controller.BackupExecutionStatus{
				State:             backupv1.BackupStatePending,
				Message:           fmt.Sprintf("Waiting for stanza to be created for repo %q", repoName),
				OperatorBackupRef: opRef,
			}, nil
		}

		backupType := backupTypeOf(backupParams)

		opBackup = &pgv2.PerconaPGBackup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      backup.Name,
				Namespace: backup.Namespace,
			},
			Spec: pgv2.PerconaPGBackupSpec{
				PGCluster: backup.Spec.Origin.InstanceRef.Name,
				RepoName:  &repoName,
				Options:   []string{fmt.Sprintf("--type=%s", backupType)},
			},
		}
		if err := ensureBackupControllerReference(opBackup); err != nil {
			return controller.BackupExecutionStatus{}, err
		}
		if err := c.Client().Create(c.Context(), opBackup); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return controller.BackupExecutionStatus{}, fmt.Errorf("create PerconaPGBackup %q: %w", backup.Name, err)
			}
			if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: backup.Namespace, Name: backup.Name}, opBackup); err != nil {
				return controller.BackupExecutionStatus{}, fmt.Errorf("get PerconaPGBackup %q after AlreadyExists: %w", backup.Name, err)
			}
		}
	}

	if managedByRuntime {
		origBackup := opBackup.DeepCopy()
		if immutableChangeMsg := immutableBackupSpecChangeMessage(c, opBackup, backup); immutableChangeMsg != "" {
			immutableErr := fmt.Errorf("cannot change immutable backup spec")
			l.Error(
				immutableErr,
				"failed to reconcile backup CR",
				"backup", backup.Name,
				"requestedInstanceName", backup.Spec.Origin.InstanceRef.Name,
				"existingInstanceName", opBackup.Spec.PGCluster,
				"requestedRepoName", backup.Spec.StorageRef.Name,
				"existingRepoName", safeDerefString(opBackup.Spec.RepoName),
				"reason", immutableChangeMsg,
			)
		}
		if err := ensureBackupControllerReference(opBackup); err != nil {
			return controller.BackupExecutionStatus{}, err
		}
		if err := c.Client().Patch(c.Context(), opBackup, client.MergeFrom(origBackup)); err != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("patch PerconaPGBackup %q: %w", backup.Name, err)
		}
	}

	exec := controller.BackupExecutionStatus{
		OperatorBackupRef: opRef,
		Message:           string(opBackup.Status.State),
	}

	if !opBackup.CreationTimestamp.IsZero() {
		t := opBackup.CreationTimestamp
		exec.StartedAt = &t
	}

	switch opBackup.Status.State {
	case pgv2.BackupFailed:
		exec.State = backupv1.BackupStateFailed
		if opBackup.Status.Error != "" {
			exec.Message = opBackup.Status.Error
		}
	case pgv2.BackupSucceeded:
		exec.State = backupv1.BackupStateSucceeded
		exec.CompletedAt = opBackup.Status.CompletedAt
		exec.Message = "Backup completed"
	case pgv2.BackupRunning, pgv2.BackupStarting:
		exec.State = backupv1.BackupStateRunning
		exec.Message = "Backup is running"
	default:
		exec.State = backupv1.BackupStatePending
		exec.Message = "Backup is pending"
	}

	return exec, nil
}

// backupStarted reports whether the Backup got past waiting: it finished, or
// it has (had) a PerconaPGBackup, which is where status.startedAt comes from.
// The runtime overwrites the state with Error on any failed sync, so the
// timestamps count as well as the state.
func backupStarted(backup *backupv1.Backup) bool {
	switch backup.Status.State {
	case backupv1.BackupStateSucceeded, backupv1.BackupStateFailed, backupv1.BackupStateRunning:
		return true
	}
	return backup.Status.StartedAt != nil || backup.Status.CompletedAt != nil
}

// operatorBackupGoneStatus handles a started Backup whose PerconaPGBackup no
// longer exists. It never creates a PerconaPGBackup.
//
// The operator deletes a Succeeded PerconaPGBackup once pgBackRest no longer
// lists its backup set, e.g. after repo retention expired it. The Backup CR
// is then deleted with it, like a scheduled Backup, which the operator's
// PerconaPGBackup owns, and like the PSMDB provider does: the Backup holds no
// restore point any more, and the API has no state that says "expired"
// (Failed means the backup itself failed).
//
// A Failed Backup keeps its state and message. A Backup whose PerconaPGBackup
// went away before it finished becomes Failed: it never held a restore point.
func operatorBackupGoneStatus(c *controller.Context, backup *backupv1.Backup, opRef *apicommon.TypedObjectRef) (controller.BackupExecutionStatus, error) {
	l := log.FromContext(c.Context())
	switch {
	case backup.Status.State == backupv1.BackupStateFailed:
		return controller.BackupExecutionStatus{
			State:   backupv1.BackupStateFailed,
			Message: backup.Status.Message,
		}, nil
	case backup.Status.State == backupv1.BackupStateSucceeded || backup.Status.CompletedAt != nil:
		l.Info("Deleting Backup: its PerconaPGBackup is gone, so its backup set expired from the repository or was deleted",
			"backup", backup.Name, "perconaPGBackup", opRef.Name)
		uid := backup.UID
		if err := c.Client().Delete(c.Context(), backup, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("delete Backup %q whose PerconaPGBackup is gone: %w", backup.Name, err)
		}
		// Leave the status alone: the deletion enqueues the Backup again,
		// and CleanupBackup finds nothing left to clean up.
		return controller.BackupExecutionStatus{}, controller.WaitFor(fmt.Sprintf("Backup %q is being deleted: its PerconaPGBackup is gone", backup.Name))
	default:
		return controller.BackupExecutionStatus{
			State:             backupv1.BackupStateFailed,
			Message:           fmt.Sprintf("PerconaPGBackup %q was deleted before the backup completed", opRef.Name),
			OperatorBackupRef: opRef,
		}, nil
	}
}

// uncachedReader returns the reader that bypasses the cache, or the
// Context's client when none was injected (in unit tests).
func (p *Provider) uncachedReader(c *controller.Context) client.Reader {
	if p.apiReader != nil {
		return p.apiReader
	}
	return c.Client()
}

// SyncRestore resolves the source Backup CR, creates or updates the operator's
// restore resource with a controller reference, and maps operator status to
// OpenEverest states.
func (p *Provider) SyncRestore(c *controller.Context, restore *backupv1.Restore) (controller.RestoreExecutionStatus, error) {
	l := log.FromContext(c.Context())
	l.Info("Syncing restore", "name", restore.Name)

	if restore.Labels == nil {
		restore.Labels = map[string]string{}
	}
	if restore.Labels[instanceNameLabelKey] != restore.Spec.InstanceRef.Name {
		origRestoreCR := restore.DeepCopy()
		restore.Labels[instanceNameLabelKey] = restore.Spec.InstanceRef.Name
		if err := c.Client().Patch(c.Context(), restore, client.MergeFrom(origRestoreCR)); err != nil {
			return controller.RestoreExecutionStatus{}, fmt.Errorf("patch Restore %q labels: %w", restore.Name, err)
		}
		// Re-fetch the restore to ensure we have the latest resource version
		// before using it as a controller reference owner.
		if err := c.Client().Get(c.Context(), client.ObjectKeyFromObject(restore), restore); err != nil {
			return controller.RestoreExecutionStatus{}, fmt.Errorf("re-fetch Restore %q after label patch: %w", restore.Name, err)
		}
	}

	if finished, err := finishedRestoreStatus(c, restore); err != nil {
		return controller.RestoreExecutionStatus{}, err
	} else if finished != nil {
		return *finished, nil
	}

	opRef := &apicommon.TypedObjectRef{
		Group: pgv2.GroupVersion.Group,
		Kind:  "PerconaPGRestore",
		Name:  restore.Name,
	}

	if err := validateRestoreParameters(restore.Spec.Parameters); err != nil {
		return controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            fmt.Sprintf("spec.parameters: %v", err),
			OperatorRestoreRef: opRef,
		}, nil
	}

	repoName, restoreOptions, pending, err := resolveRestoreSource(c, restore, opRef)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if pending != nil {
		return *pending, nil
	}

	if isSeedingRestore(c, restore) {
		sourceName, err := dataSourceSourceInstance(c, &restore.Spec.DataSource)
		if err != nil {
			return controller.RestoreExecutionStatus{}, err
		}
		if sourceName != restore.Spec.InstanceRef.Name {
			return seedingRestoreStatus(c, restore, opRef)
		}
	}

	opRestore := &pgv2.PerconaPGRestore{}
	err = c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: restore.Name}, opRestore)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return controller.RestoreExecutionStatus{}, fmt.Errorf("get PerconaPGRestore %q: %w", restore.Name, err)
		}

		opRestore = &pgv2.PerconaPGRestore{
			ObjectMeta: metav1.ObjectMeta{Name: restore.Name, Namespace: restore.Namespace},
			Spec: pgv2.PerconaPGRestoreSpec{
				PGCluster: restore.Spec.InstanceRef.Name,
				RepoName:  repoName,
				Options:   restoreOptions,
			},
		}
		if err := controllerutil.SetControllerReference(restore, opRestore, c.Client().Scheme()); err != nil {
			return controller.RestoreExecutionStatus{}, fmt.Errorf("set restore controller reference: %w", err)
		}
		if err := c.Client().Create(c.Context(), opRestore); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return controller.RestoreExecutionStatus{}, fmt.Errorf("create PerconaPGRestore %q: %w", restore.Name, err)
			}
			if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: restore.Name}, opRestore); err != nil {
				return controller.RestoreExecutionStatus{}, fmt.Errorf("get PerconaPGRestore %q after AlreadyExists: %w", restore.Name, err)
			}
		}
	}

	out := controller.RestoreExecutionStatus{
		OperatorRestoreRef: opRef,
		Message:            string(opRestore.Status.State),
	}

	if !opRestore.CreationTimestamp.IsZero() {
		t := opRestore.CreationTimestamp
		out.StartedAt = &t
	}

	switch opRestore.Status.State {
	case pgv2.RestoreFailed:
		out.State = backupv1.RestoreStateFailed
	case pgv2.RestoreSucceeded:
		out.State = backupv1.RestoreStateSucceeded
		out.CompletedAt = opRestore.Status.CompletedAt
		out.Message = "Restore completed"
	case pgv2.RestoreStarting, pgv2.RestoreRunning:
		out.State = backupv1.RestoreStateRunning
		out.Message = "Restore is running"
	default:
		out.State = backupv1.RestoreStatePending
		out.Message = "Restore is pending"
	}

	return out, nil
}

// resolveRestoreRepoName determines the repo name and the pgBackRest backup
// set label for the restore from the source operator backup.
func resolveRestoreRepoName(
	c *controller.Context,
	restore *backupv1.Restore,
	opBackupName string,
	opRef *apicommon.TypedObjectRef,
) (*string, string, *controller.RestoreExecutionStatus, error) {
	opBackup := &pgv2.PerconaPGBackup{}
	if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: opBackupName}, opBackup); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "", &controller.RestoreExecutionStatus{
				State:              backupv1.RestoreStatePending,
				Message:            "Waiting for operator backup",
				OperatorRestoreRef: opRef,
			}, nil
		}
		return nil, "", nil, fmt.Errorf("get operator backup %q: %w", opBackupName, err)
	}

	if opBackup.Status.State == pgv2.BackupFailed {
		message := "Operator backup failed; cannot restore"
		if opBackup.Status.Error != "" {
			message = opBackup.Status.Error
		}
		return nil, "", &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            message,
			OperatorRestoreRef: opRef,
		}, nil
	}
	if opBackup.Status.State != pgv2.BackupSucceeded {
		return nil, "", &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStatePending,
			Message:            "Waiting for operator backup to complete",
			OperatorRestoreRef: opRef,
		}, nil
	}

	return opBackup.Spec.RepoName, opBackup.Status.BackupName, nil, nil
}

// finishedRestoreStatus returns the recorded outcome of a finished Restore that
// has no PerconaPGRestore, and nil for any other Restore.
//
// Every Restore is synced again when the provider restarts. One that was refused
// before anything ran would otherwise run once its source becomes usable, and
// roll back data written since.
func finishedRestoreStatus(c *controller.Context, restore *backupv1.Restore) (*controller.RestoreExecutionStatus, error) {
	switch restore.Status.State {
	case backupv1.RestoreStateSucceeded, backupv1.RestoreStateFailed:
	default:
		return nil, nil
	}
	// Seeding may run without a PerconaPGRestore; its outcome comes from the
	// cluster.
	if isSeedingRestore(c, restore) {
		return nil, nil
	}
	err := c.Get(&pgv2.PerconaPGRestore{}, restore.Name)
	if err == nil {
		return nil, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get PerconaPGRestore %q: %w", restore.Name, err)
	}
	return &controller.RestoreExecutionStatus{State: restore.Status.State, Message: restore.Status.Message}, nil
}

// resolveRestoreSource translates the Restore's data source into the operator
// inputs: the pgBackRest repo to read from and the restore options.
//
// A non-nil RestoreExecutionStatus means the source is not usable yet (or at
// all) and the caller should surface that status verbatim.
func resolveRestoreSource(
	c *controller.Context,
	restore *backupv1.Restore,
	opRef *apicommon.TypedObjectRef,
) (*string, []string, *controller.RestoreExecutionStatus, error) {
	switch restore.Spec.DataSource.Type {
	case backupv1.DataSourceTypeBackup:
		return resolveBackupSource(c, restore, opRef)
	case backupv1.DataSourceTypePointInTime:
		return resolvePointInTimeSource(c, restore, opRef)
	default:
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            fmt.Sprintf("Unsupported dataSource type %q", restore.Spec.DataSource.Type),
			OperatorRestoreRef: opRef,
		}, nil
	}
}

// resolveBackupSource restores the state captured by a named Backup CR. The
// restore is pinned to the backup's pgBackRest set label and stops right after
// restoring it (--type=immediate) so no WAL is replayed past the backup's
// point-in-time.
func resolveBackupSource(
	c *controller.Context,
	restore *backupv1.Restore,
	opRef *apicommon.TypedObjectRef,
) (*string, []string, *controller.RestoreExecutionStatus, error) {
	ref := restore.Spec.DataSource.Backup
	if ref == nil || ref.BackupRef.Name == "" {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            "Restore dataSource.backup.backupRef is required",
			OperatorRestoreRef: opRef,
		}, nil
	}

	sourceBackup := &backupv1.Backup{}
	if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: ref.BackupRef.Name}, sourceBackup); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, &controller.RestoreExecutionStatus{
				State:              backupv1.RestoreStatePending,
				Message:            "Waiting for source Backup",
				OperatorRestoreRef: opRef,
			}, nil
		}
		return nil, nil, nil, fmt.Errorf("get source Backup %q: %w", ref.BackupRef.Name, err)
	}

	if sourceBackup.Status.State == backupv1.BackupStateFailed {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            "Source Backup failed; cannot restore",
			OperatorRestoreRef: opRef,
		}, nil
	}

	// An External Backup has no operator backup to resolve a repo from; its
	// data already sits in a BackupStorage at a known path.
	if sourceBackup.Spec.Origin.Type == backupv1.BackupOriginTypeExternal {
		if isSeedingRestore(c, restore) {
			// A brand new Instance is seeded directly through
			// spec.dataSource at cluster creation (buildExternalDataSourceBootstrap),
			// not through a PerconaPGRestore; only validate the source here
			// so the seeding Restore CR surfaces an early, meaningful status
			// without adding a repo this path will never use.
			_, _, _, pending, verr := resolveExternalSource(c, sourceBackup)
			if verr != nil {
				return nil, nil, nil, verr
			}
			if pending != nil {
				pending.OperatorRestoreRef = opRef
				return nil, nil, pending, nil
			}
			placeholder := pgBackRestRepoName(0)
			return &placeholder, nil, nil, nil
		}
		return resolveExternalBackupSource(c, sourceBackup, opRef)
	}

	// Resolve the repo name and backup set label from the source backup's operator backup.
	repoName, backupSetName, pending, err := resolveRestoreRepoName(c, restore, sourceBackup.Name, opRef)
	if err != nil {
		return nil, nil, nil, err
	}
	if pending != nil {
		return nil, nil, pending, nil
	}

	var options []string
	// Pin the restore to the specific backup set so pgBackRest does not
	// simply restore the latest backup in the repo.
	if backupSetName != "" {
		options = append(options, fmt.Sprintf("--set=%s", backupSetName))
	}
	// Stop right after restoring the backup set without replaying WAL files.
	// Without this, pgBackRest replays all available WAL and the database
	// ends up at the latest state rather than the backup's point-in-time.
	options = append(options, "--type=immediate")

	// Seeding a new Instance reads the source Instance's repo through the
	// cluster's data source; any other restore can only read repos registered
	// on its own cluster.
	if sourceBackup.Spec.Origin.InstanceRef.Name != restore.Spec.InstanceRef.Name && !isSeedingRestore(c, restore) {
		return nil, nil, &controller.RestoreExecutionStatus{
			State: backupv1.RestoreStateFailed,
			Message: fmt.Sprintf(
				"Restore from Backup %q onto Instance %q is not supported; the Backup belongs to Instance %q",
				sourceBackup.Name, restore.Spec.InstanceRef.Name, sourceBackup.Spec.Origin.InstanceRef.Name,
			),
			OperatorRestoreRef: opRef,
		}, nil
	}

	return repoName, options, nil, nil
}

// resolveExternalSource resolves an External-origin source Backup to the
// BackupStorage it lives in, the bucket-relative repository path (including
// the storage's own prefix), and the pgBackRest backup set label to restore,
// decoded from origin.external.path as "<repoPath>/<label>" (ImportBackups'
// encoding).
func resolveExternalSource(
	c *controller.Context,
	sourceBackup *backupv1.Backup,
) (bs *backupv1.BackupStorage, repoPath, label string, pending *controller.RestoreExecutionStatus, err error) {
	external := sourceBackup.Spec.Origin.External
	if external == nil || external.Path == "" {
		return nil, "", "", &controller.RestoreExecutionStatus{
			State:   backupv1.RestoreStateFailed,
			Message: "External source Backup is missing origin.external.path",
		}, nil
	}

	bs, err = c.BackupStorage(sourceBackup.Spec.StorageRef.Name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "", "", &controller.RestoreExecutionStatus{
				State:   backupv1.RestoreStatePending,
				Message: fmt.Sprintf("Waiting for BackupStorage %q", sourceBackup.Spec.StorageRef.Name),
			}, nil
		}
		return nil, "", "", nil, fmt.Errorf("get BackupStorage %q: %w", sourceBackup.Spec.StorageRef.Name, err)
	}

	trimmed := strings.Trim(external.Path, "/")
	relRepoPath := path.Dir(trimmed)
	if relRepoPath == "." {
		relRepoPath = ""
	}
	label = path.Base(trimmed)

	var storagePrefix string
	if bs.Spec.Location.ObjectStore != nil {
		storagePrefix = bs.Spec.Location.ObjectStore.Prefix
	}

	return bs, path.Join(storagePrefix, relRepoPath), label, nil, nil
}

// resolveExternalBackupSource restores an External Backup into this
// Instance's own cluster: it adds (or reuses) a pgBackRest repository
// pointing at the Backup's storage and path on the live PerconaPGCluster,
// then pins the restore to its backup set the same way a same-cluster
// restore does.
//
// When this Instance's PerconaPGCluster does not exist yet (seeding a brand
// new Instance from spec.dataSource), nothing is added to any cluster: the
// caller discards this function's repo name and instead builds its own ad
// hoc repository to embed directly into spec.dataSource, because at this
// point the restore never produces a PerconaPGRestore of its own.
func resolveExternalBackupSource(
	c *controller.Context,
	sourceBackup *backupv1.Backup,
	opRef *apicommon.TypedObjectRef,
) (*string, []string, *controller.RestoreExecutionStatus, error) {
	bs, repoPath, label, pending, err := resolveExternalSource(c, sourceBackup)
	if err != nil {
		return nil, nil, nil, err
	}
	if pending != nil {
		pending.OperatorRestoreRef = opRef
		return nil, nil, pending, nil
	}

	repoName, pending, err := ensureExternalBackupRepo(c, bs, repoPath)
	if err != nil {
		return nil, nil, nil, err
	}
	if pending != nil {
		pending.OperatorRestoreRef = opRef
		return nil, nil, pending, nil
	}

	options := []string{fmt.Sprintf("--set=%s", label), "--type=immediate"}
	return &repoName, options, nil, nil
}

// ensureExternalBackupRepo returns the pgBackRest repo name that reads the
// BackupStorage bs at repoPath, adding it to the live PerconaPGCluster's
// registered repos when it is not already configured there. An existing repo
// pointing at the same bucket and path is reused, so re-reconciling (or a
// second Restore from the same external backup) does not grow the repo list.
//
// When the PerconaPGCluster does not exist yet, nothing is patched: a fixed
// repo name is returned for the caller to use in an ad hoc repository it
// builds and embeds elsewhere (spec.dataSource), never registered here.
func ensureExternalBackupRepo(
	c *controller.Context,
	bs *backupv1.BackupStorage,
	repoPath string,
) (string, *controller.RestoreExecutionStatus, error) {
	live := &pgv2.PerconaPGCluster{}
	err := c.Get(live, c.Name())
	if apierrors.IsNotFound(err) {
		return pgBackRestRepoName(0), nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("get PerconaPGCluster %q: %w", c.Name(), err)
	}

	bucket := bs.Spec.Location.ObjectStore.Bucket
	wantPath := "/" + repoPath
	for _, repo := range live.Spec.Backups.PGBackRest.Repos {
		if repo.S3 != nil && repo.S3.Bucket == bucket && live.Spec.Backups.PGBackRest.Global[repo.Name+"-path"] == wantPath {
			return repo.Name, nil, nil
		}
	}

	occupied := make(map[string]bool, maxPGBackRestRepos)
	for _, repo := range live.Spec.Backups.PGBackRest.Repos {
		occupied[repo.Name] = true
	}
	var repoName string
	for i := 0; i < maxPGBackRestRepos; i++ {
		if name := pgBackRestRepoName(i); !occupied[name] {
			repoName = name
			break
		}
	}
	if repoName == "" {
		return "", &controller.RestoreExecutionStatus{
			State: backupv1.RestoreStateFailed,
			Message: "No free pgBackRest repo slot (repo1..repo4) is available to restore from the " +
				"external backup; free one by removing a backup storage from the instance",
		}, nil
	}

	r, berr := buildPGBackRestS3Repo(c, bs, repoName, repoPath, pgBackRestCredentialSecretName(c.Name(), repoName))
	if berr != nil {
		return "", &controller.RestoreExecutionStatus{
			State:   backupv1.RestoreStateFailed,
			Message: fmt.Sprintf("backup storage %q cannot be used: %v", bs.Name, berr),
		}, nil
	}
	if err := c.Apply(r.secret); err != nil {
		return "", nil, fmt.Errorf("apply external-restore repo credential secret: %w", err)
	}

	orig := live.DeepCopy()
	live.Spec.Backups.PGBackRest.Repos = append(live.Spec.Backups.PGBackRest.Repos, r.repo)
	if live.Spec.Backups.PGBackRest.Global == nil {
		live.Spec.Backups.PGBackRest.Global = map[string]string{}
	}
	maps.Copy(live.Spec.Backups.PGBackRest.Global, r.global)
	live.Spec.Backups.PGBackRest.Configuration = append(live.Spec.Backups.PGBackRest.Configuration, r.projection)
	if err := c.Client().Patch(c.Context(), live, client.MergeFrom(orig)); err != nil {
		return "", nil, fmt.Errorf("patch PerconaPGCluster to add external-restore repo: %w", err)
	}

	return repoName, nil, nil
}

// resolvePointInTimeSource rolls the WAL stream forward to a recovery target.
//
// The client names the stream (source Instance + storage) and the target,
// never a backup: pgBackRest selects the base backup itself when no --set is
// given, so unlike PSMDB and PXC no base selection happens here. The storage
// maps to the pgBackRest repo the WAL is archived to.
func resolvePointInTimeSource(
	c *controller.Context,
	restore *backupv1.Restore,
	opRef *apicommon.TypedObjectRef,
) (*string, []string, *controller.RestoreExecutionStatus, error) {
	pitr := restore.Spec.DataSource.PointInTime
	if pitr == nil {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            "Restore dataSource.pointInTime is required when type is \"PointInTime\"",
			OperatorRestoreRef: opRef,
		}, nil
	}
	// A schema rule already enforces this; repeated for paths that bypass
	// admission.
	if pitr.RecoveryTarget == backupv1.RecoveryTargetDate && pitr.Date == nil {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            "Restore dataSource.pointInTime.date is required when recoveryTarget is \"Date\"",
			OperatorRestoreRef: opRef,
		}, nil
	}

	// A PerconaPGRestore reads from a repo registered on the target cluster,
	// and repo paths embed the owning cluster's identity -- another Instance's
	// WAL stream is not reachable through them.
	foreign := pitr.Source.InstanceRef != nil && pitr.Source.InstanceRef.Name != restore.Spec.InstanceRef.Name
	if foreign && !isSeedingRestore(c, restore) {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStateFailed,
			Message:            "This provider only supports point-in-time recovery of the target Instance's own stream",
			OperatorRestoreRef: opRef,
		}, nil
	}

	// The stream's repo is registered on the cluster that archives it: the
	// target's own, or the source Instance's when seeding.
	clusterName := restore.Spec.InstanceRef.Name
	if foreign {
		clusterName = pitr.Source.InstanceRef.Name
	}
	pgCluster := &pgv2.PerconaPGCluster{}
	if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: clusterName}, pgCluster); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, &controller.RestoreExecutionStatus{
				State:              backupv1.RestoreStatePending,
				Message:            fmt.Sprintf("Waiting for PerconaPGCluster %q", clusterName),
				OperatorRestoreRef: opRef,
			}, nil
		}
		return nil, nil, nil, fmt.Errorf("get PerconaPGCluster %q: %w", clusterName, err)
	}

	var repoName string
	var found bool
	if foreign {
		var slot int
		slot, found = loadRepoSlotMap(pgCluster)[pitr.Source.StorageRef.Name]
		repoName = pgBackRestRepoName(slot)
	} else {
		repoName, found = storageNameToRepoName(c, pitr.Source.StorageRef.Name, pgCluster)
	}
	if !found || !hasRepo(pgCluster, repoName) {
		return nil, nil, &controller.RestoreExecutionStatus{
			State:              backupv1.RestoreStatePending,
			Message:            fmt.Sprintf("Waiting for storage %q to be configured on the instance", pitr.Source.StorageRef.Name),
			OperatorRestoreRef: opRef,
		}, nil
	}

	// An in-place restore that started after the target created a newer
	// timeline that branches off before the target. Recovery follows the
	// newest timeline by default, so it would miss the commits made before
	// the target and still report success. Refuse instead.
	if pitr.RecoveryTarget == backupv1.RecoveryTargetDate && !isSeedingRestore(c, restore) {
		blocker, err := blockingInPlaceRestore(c, restore, pitr.Date.Time)
		if err != nil {
			return nil, nil, nil, err
		}
		if blocker != nil {
			target := pitr.Date.UTC().Format(time.RFC3339)
			if blocker.Status.StartedAt == nil {
				return nil, nil, &controller.RestoreExecutionStatus{
					State: backupv1.RestoreStatePending,
					Message: fmt.Sprintf("Waiting for Restore %q to start or fail before a point-in-time recovery to %s",
						blocker.Name, target),
					OperatorRestoreRef: opRef,
				}, nil
			}
			return nil, nil, &controller.RestoreExecutionStatus{
				State: backupv1.RestoreStateFailed,
				Message: fmt.Sprintf("Restore %q started at %s, after the target %s. "+
					"A point-in-time recovery would follow its newer timeline and miss the data at the target",
					blocker.Name, blocker.Status.StartedAt.UTC().Format(time.RFC3339), target),
				OperatorRestoreRef: opRef,
			}, nil
		}
	}

	// No --set: pgBackRest selects the base backup for the target itself.
	// For "latest" no options are needed either -- the default recovery type
	// replays the WAL stream to its end.
	var options []string
	if pitr.RecoveryTarget == backupv1.RecoveryTargetDate {
		// PostgreSQL interprets timezone-less timestamps as node-local time,
		// so the offset is always emitted.
		options = append(options,
			"--type=time",
			fmt.Sprintf("--target=%q", pitr.Date.UTC().Format("2006-01-02 15:04:05-07:00")))
	}

	return &repoName, options, nil, nil
}

// blockingInPlaceRestore returns an earlier in-place Restore of the same
// Instance that makes a point-in-time recovery to target unsafe, or nil.
//
// Only Restores created before this one count. SyncRestore runs on every
// reconcile, so a Restore created later must not turn a finished recovery
// into a failed one, and two waiting recoveries must not block each other.
//
// The check can only see Restore objects that still exist. A deleted Restore
// leaves its timeline behind but cannot be detected here.
//
// Rules, in order, for each other Restore X of the Instance:
//   - X is this Restore: skip.
//   - X was not created before this Restore: skip.
//   - X is the seed Restore (isSeedingRestore): skip.
//   - X has no startedAt and has not ended (restoreRunning): return X.
//   - X has no startedAt and has ended: skip, it never touched the data.
//   - X started after target: return X.
func blockingInPlaceRestore(
	c *controller.Context,
	restore *backupv1.Restore,
	target time.Time,
) (*backupv1.Restore, error) {
	restores, err := c.RestoresForInstance()
	if err != nil {
		return nil, fmt.Errorf("list restores for instance %q: %w", c.Name(), err)
	}

	for i := range restores {
		x := &restores[i]

		// Rule 1: X is this Restore -> skip.
		if x.Name == restore.Name {
			continue
		}

		// Rule 2: X was not created before this Restore -> skip.
		if !x.CreationTimestamp.Before(&restore.CreationTimestamp) {
			continue
		}

		// Rule 3: X is the seed Restore -> skip.
		if isSeedingRestore(c, x) {
			continue
		}

		// Rule 4: no startedAt and not ended -> X blocks.
		if x.Status.StartedAt == nil && restoreRunning(x.Status.State) {
			return x, nil
		}

		// Rule 5: no startedAt (so it ended) -> skip.
		if x.Status.StartedAt == nil {
			continue
		}

		// Rule 6: started after target -> X blocks.
		if x.Status.StartedAt.After(target) {
			return x, nil
		}
	}

	return nil, nil
}

// CleanupBackup deletes the operator backup resource.
// When the Backup's DeletionPolicy is Retain, the operator's
// internal.percona.com/delete-backup finalizer is removed first so the
// Percona operator skips data purging and leaves the backup data in storage.
// When the policy is Delete (default), the finalizer is left in place so the
// operator cleans up the data.
// Return true only when fully deleted, false to requeue.
func (p *Provider) CleanupBackup(c *controller.Context, backup *backupv1.Backup) (bool, error) {
	l := log.FromContext(c.Context())
	l.Info("Cleaning up backup", "name", backup.Name, "deletionPolicy", backup.Spec.DeletionPolicy)

	name := backup.Name

	opBackup := &pgv2.PerconaPGBackup{}
	err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: backup.Namespace, Name: name}, opBackup)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("get PerconaPGBackup %q: %w", name, err)
	}

	// When the user wants to retain backup data, strip the operator's
	// delete-backup finalizer so it won't purge data from storage.
	if backup.Spec.DeletionPolicy == backupv1.BackupDeletionPolicyRetain {
		if controllerutil.RemoveFinalizer(opBackup, finalizerDeleteBackupData) {
			if err := c.Client().Update(c.Context(), opBackup); err != nil {
				return false, fmt.Errorf("remove delete-backup finalizer from PerconaPGBackup %q: %w", name, err)
			}
		}
	}

	if opBackup.DeletionTimestamp.IsZero() {
		if err := c.Client().Delete(c.Context(), opBackup); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("delete PerconaPGBackup %q: %w", name, err)
		}
	}

	return false, nil
}

// CleanupRestore deletes the operator restore resource. Return true when fully
// deleted, false to requeue.
func (p *Provider) CleanupRestore(c *controller.Context, restore *backupv1.Restore) (bool, error) {
	l := log.FromContext(c.Context())
	l.Info("Cleaning up restore", "name", restore.Name)

	name := restore.Name

	opRestore := &pgv2.PerconaPGRestore{}
	err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: restore.Namespace, Name: name}, opRestore)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("get PerconaPGRestore %q: %w", name, err)
	}

	if opRestore.DeletionTimestamp.IsZero() {
		if err := c.Client().Delete(c.Context(), opRestore); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("delete PerconaPGRestore %q: %w", name, err)
		}
	}

	return false, nil
}

// BackupWatches implements controller.BackupWatcher. Register watches so operator
// backup status changes trigger reconciliation.
func (p *Provider) BackupWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchExternal(
			&pgv2.PerconaPGBackup{},
			handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(obj)}}
			}),
			controller.ResourceVersionChangedPredicate,
		),
	}
}

// RestoreWatches implements controller.RestoreWatcher. Register watches so operator
// restore status changes trigger reconciliation.
func (p *Provider) RestoreWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchExternal(
			&pgv2.PerconaPGRestore{},
			handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(obj)}}
			}),
			controller.ResourceVersionChangedPredicate,
		),
	}
}

func safeDerefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func hasRepo(pgCluster *pgv2.PerconaPGCluster, repoName string) bool {
	for _, repo := range pgCluster.Spec.Backups.PGBackRest.Repos {
		if repo.Name == repoName {
			return true
		}
	}
	return false
}

// isStanzaCreated checks whether the pgBackRest stanza has been created for
// the given repo by inspecting the cluster's status. The Percona PG operator
// sets RepoStatus.StanzaCreated to true once `pgbackrest stanza-create`
// completes successfully.
func isStanzaCreated(pgCluster *pgv2.PerconaPGCluster, repoName string) bool {
	if pgCluster.Status.PGBackRest == nil {
		return false
	}
	for _, repo := range pgCluster.Status.PGBackRest.Repos {
		if repo.Name == repoName {
			return repo.StanzaCreated
		}
	}
	return false
}

// immutableBackupSpecChangeMessage reports whether backup requests a change
// to a field that must not change after the PerconaPGBackup opBackup was
// created, "" when it doesn't.
//
// backup.Spec.StorageRef.Name is an OpenEverest storage name (e.g.
// "s3-main"), never equal to opBackup.Spec.RepoName, a pgBackRest repo slot
// (e.g. "repo1"), so it's resolved through the same storage-to-repo mapping
// (the repoSlotMapAnnotation on the PerconaPGCluster) used when the backup
// was created before comparing.
func immutableBackupSpecChangeMessage(c *controller.Context, opBackup *pgv2.PerconaPGBackup, backup *backupv1.Backup) string {
	if backup.Spec.Origin.InstanceRef.Name != opBackup.Spec.PGCluster {
		return fmt.Sprintf(
			"cannot change backup spec.origin.instanceRef.name after creation (requested %q, existing %q)",
			backup.Spec.Origin.InstanceRef.Name,
			opBackup.Spec.PGCluster,
		)
	}
	if opBackup.Spec.RepoName == nil {
		return ""
	}

	pgCluster := &pgv2.PerconaPGCluster{}
	if err := c.Client().Get(c.Context(), client.ObjectKey{Namespace: backup.Namespace, Name: backup.Spec.Origin.InstanceRef.Name}, pgCluster); err != nil {
		pgCluster = nil
	}
	requestedRepoName, found := storageNameToRepoName(c, backup.Spec.StorageRef.Name, pgCluster)
	if !found || requestedRepoName == *opBackup.Spec.RepoName {
		return ""
	}
	return fmt.Sprintf(
		"cannot change backup spec.StorageRef.Name after creation (requested %q, resolved to repo %q, existing %q)",
		backup.Spec.StorageRef.Name,
		requestedRepoName,
		*opBackup.Spec.RepoName,
	)
}

const defaultBackupType = pg.PgBackupTypeFull

// enqueueRestoreInstance maps a Restore event to a reconcile request for the
// Instance it targets, so the Instance status tracks the restore's lifecycle.
func enqueueRestoreInstance() func(ctx context.Context, obj client.Object) []reconcile.Request {
	return func(_ context.Context, obj client.Object) []reconcile.Request {
		r, ok := obj.(*backupv1.Restore)
		if !ok || r.Spec.InstanceRef.Name == "" {
			return nil
		}
		return []reconcile.Request{{
			NamespacedName: types.NamespacedName{
				Namespace: r.Namespace,
				Name:      r.Spec.InstanceRef.Name,
			},
		}}
	}
}
