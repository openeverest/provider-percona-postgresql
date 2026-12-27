package provider

import (
	"context"
	"fmt"
	"sort"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Reasons published on InstanceBackupStoragePITRStatus.
const (
	pitrReasonWindowAvailable    = "WindowAvailable"
	pitrReasonNoBackups          = "NoRestorableBackup"
	pitrReasonNotTracked         = "RestorableTimeNotTracked"
	pitrReasonStanzaCreateFailed = "StanzaCreateFailed"
)

// eventReasonUnableToCreateStanzas is the Kubernetes Event reason the
// operator records (on the cluster it controls) each time pgBackRest's
// "stanza-create" command fails for a repo. See
// https://github.com/openeverest/provider-percona-postgresql/issues/173:
// stanza-create can fail forever after a repo's path is rewritten in place
// while WAL archiving is active (e.g. v1-to-v2 adoption), leaving
// status.pgbackrest.repos[repoN].stanzaCreated permanently false with no
// other detail on the CRD surface. Surfacing the event's message here lets
// callers (e.g. a migration tool polling PITR status) fail fast with
// pgBackRest's own error instead of only ever seeing "No Succeeded backup on
// this storage yet".
const eventReasonUnableToCreateStanzas = "UnableToCreateStanzas"

var _ controller.InstanceBackupStatusReporter = (*Provider)(nil)

// BackupStorageStatuses publishes the point-in-time recovery window observed on
// each PITR-enabled storage of the Instance. Each storage maps to its own
// pgBackRest repo, and pgBackRest archives WAL to every repo, so every storage
// carries an independent stream and window.
func (p *Provider) BackupStorageStatuses(c *controller.Context) ([]corev1alpha1.InstanceBackupStorageStatus, error) {
	backupCfg := c.Instance().Spec.Backup
	if backupCfg == nil || !backupCfg.Enabled {
		return nil, nil
	}

	// The live cluster carries the stable storage->repo slot map.
	pgCluster := &pgv2.PerconaPGCluster{}
	if err := c.Get(pgCluster, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			pgCluster = nil
		} else {
			return nil, fmt.Errorf("get PerconaPGCluster %q: %w", c.Name(), err)
		}
	}

	list := &pgv2.PerconaPGBackupList{}
	if err := c.List(list); err != nil {
		return nil, fmt.Errorf("list PerconaPGBackups: %w", err)
	}

	out := make([]corev1alpha1.InstanceBackupStorageStatus, 0, len(backupCfg.Storages))
	for _, s := range backupCfg.Storages {
		entry := corev1alpha1.InstanceBackupStorageStatus{Name: s.StorageRef.Name}
		if s.PITR != nil && s.PITR.Enabled {
			repoName, _ := storageNameToRepoName(c, s.StorageRef.Name, pgCluster)
			entry.PITR = pitrWindow(collectRepoBackups(list.Items, c.Name(), repoName), tracksRestorableTime(pgCluster))

			// No Succeeded backup is also what a stanza-create stuck on
			// "archive directory not empty" looks like from the backup list
			// alone (see issue #173): the operator never takes a first
			// backup while stanzaCreated stays false. Report that specific
			// cause, with pgBackRest's own error, instead of leaving callers
			// to assume the storage is merely new.
			if entry.PITR.Reason == pitrReasonNoBackups && repoStanzaCreateFailed(pgCluster, repoName) {
				msg, err := latestStanzaCreateFailureMessage(c)
				if err != nil {
					return nil, fmt.Errorf("list events for stanza-create failure on %q: %w", s.StorageRef.Name, err)
				}
				if msg != "" {
					entry.PITR.Reason = pitrReasonStanzaCreateFailed
					entry.PITR.Message = msg
				}
			}
		}
		out = append(out, entry)
	}
	return out, nil
}

// repoStanzaCreateFailed reports whether pgCluster's status says
// stanza-create has run for repoName and failed, as opposed to not having
// been attempted yet (no status entry, e.g. a brand-new cluster) or having
// succeeded.
func repoStanzaCreateFailed(pgCluster *pgv2.PerconaPGCluster, repoName string) bool {
	if pgCluster == nil || pgCluster.Status.PGBackRest == nil || repoName == "" {
		return false
	}
	for _, repo := range pgCluster.Status.PGBackRest.Repos {
		if repo.Name == repoName {
			return !repo.StanzaCreated
		}
	}
	return false
}

// latestStanzaCreateFailureMessage returns the message of the most recent
// UnableToCreateStanzas event recorded against the operator's cluster, ""
// when there is none.
func latestStanzaCreateFailureMessage(c *controller.Context) (string, error) {
	events := &corev1.EventList{}
	if err := c.List(events); err != nil {
		return "", err
	}
	return latestEventMessage(events.Items, c.Name(), eventReasonUnableToCreateStanzas), nil
}

// latestEventMessage returns the Message of the event with the given reason
// whose InvolvedObject.Name is involvedName, most recent by LastTimestamp,
// "" when none match. The event's InvolvedObject.Kind is deliberately not
// checked: the operator records UnableToCreateStanzas on the internal
// PostgresCluster CR it manages (same name as the PerconaPGCluster, in its
// namespace), a type this provider otherwise never reads.
func latestEventMessage(events []corev1.Event, involvedName, reason string) string {
	var latest *corev1.Event
	for i := range events {
		e := &events[i]
		if e.InvolvedObject.Name != involvedName || e.Reason != reason {
			continue
		}
		if latest == nil || latest.LastTimestamp.Before(&e.LastTimestamp) {
			latest = e
		}
	}
	if latest == nil {
		return ""
	}
	return latest.Message
}

// enqueueOperatorBackupInstance maps a PerconaPGBackup event to a reconcile
// request for the Instance named by spec.pgCluster, so that status the operator
// stamps on its backups reaches instance.status.backup.storages.
func enqueueOperatorBackupInstance() func(ctx context.Context, obj client.Object) []reconcile.Request {
	return func(_ context.Context, obj client.Object) []reconcile.Request {
		b, ok := obj.(*pgv2.PerconaPGBackup)
		if !ok || b.Spec.PGCluster == "" {
			return nil
		}
		return []reconcile.Request{{
			NamespacedName: types.NamespacedName{
				Namespace: b.Namespace,
				Name:      b.Spec.PGCluster,
			},
		}}
	}
}

// collectRepoBackups returns the Succeeded backups of one cluster on one
// pgBackRest repo, oldest first. An empty repoName matches nothing.
func collectRepoBackups(all []pgv2.PerconaPGBackup, cluster, repoName string) []pgv2.PerconaPGBackup {
	if repoName == "" {
		return nil
	}
	var out []pgv2.PerconaPGBackup
	for i := range all {
		b := all[i]
		if b.Spec.PGCluster != cluster ||
			b.Spec.RepoName == nil || *b.Spec.RepoName != repoName ||
			b.Status.State != pgv2.BackupSucceeded ||
			b.Status.CompletedAt == nil {
			continue
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Status.CompletedAt.Before(out[j].Status.CompletedAt)
	})
	return out
}

// pitrWindow derives the recovery window from the operator's backups.
//
// pgBackRest tracks a WAL archive per repo but the operator exposes no window,
// only its end: status.latestRestorableTime, refreshed on backups of the repo.
// No gap signal is exposed on the CRD surface either, so the window is derived
// as:
//
//	earliest = completedAt of the oldest Succeeded backup on the repo
//	latest   = newest latestRestorableTime published on the repo
//
// The latest is taken as the maximum across backups rather than off the newest
// backup only, so the window stays correct in the interval before a brand-new
// backup has been stamped.
//
// tracking says whether the operator tracks the latest restorable time on the
// cluster (see tracksRestorableTime). It only picks the reason reported while
// no backup carries one: a time published while tracking was on still bounds
// WAL the repo holds.
func pitrWindow(backups []pgv2.PerconaPGBackup, tracking bool) *corev1alpha1.InstanceBackupStoragePITRStatus {
	if len(backups) == 0 {
		return &corev1alpha1.InstanceBackupStoragePITRStatus{
			State:   corev1alpha1.PITRStateUnavailable,
			Reason:  pitrReasonNoBackups,
			Message: "No Succeeded backup on this storage yet",
		}
	}

	// PITRestoreDateTime decodes a JSON null as the zero time rather than
	// nil, so the zero time means unset too.
	var latest *metav1.Time
	for i := range backups {
		if t := backups[i].Status.LatestRestorableTime.Time; t != nil && !t.IsZero() && (latest == nil || t.After(latest.Time)) {
			latest = t
		}
	}

	if latest == nil {
		// applyBackupSettings (backup_mirror.go) keeps trackLatestRestorableTime
		// off unless the operator keeps archive-push's exit status, so nothing
		// ever publishes an end: see trackLatestRestorableTime and
		// https://github.com/openeverest/provider-percona-postgresql/issues/171.
		if !tracking {
			return &corev1alpha1.InstanceBackupStoragePITRStatus{
				State:  corev1alpha1.PITRStateUnavailable,
				Reason: pitrReasonNotTracked,
				Message: "The operator does not track a restorable time on this cluster: that needs Percona Operator for PostgreSQL " +
					minRestorableTimeOperatorVersion + " or later and, on a cluster that already exists, an approved maintenance action (see status.pendingMaintenance)",
			}
		}
		// The operator's WAL watcher stamps the cluster's newest backup, and
		// only with a commit archived after that backup started.
		return &corev1alpha1.InstanceBackupStoragePITRStatus{
			State:   corev1alpha1.PITRStateUnavailable,
			Reason:  pitrReasonNoBackups,
			Message: "The operator has not reported a restorable time on this storage yet: it does once a transaction committed after the newest backup started is archived",
		}
	}

	return &corev1alpha1.InstanceBackupStoragePITRStatus{
		EarliestRestorableTime: backups[0].Status.CompletedAt,
		LatestRestorableTime:   latest,
		State:                  corev1alpha1.PITRStateAvailable,
		Reason:                 pitrReasonWindowAvailable,
	}
}
