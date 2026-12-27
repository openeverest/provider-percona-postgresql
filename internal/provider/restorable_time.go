package provider

import (
	goversion "github.com/hashicorp/go-version"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
)

// minRestorableTimeOperatorVersion is the first Percona PostgreSQL operator
// whose restorable-time tracking keeps archive_command's exit status that of
// "pgbackrest archive-push" (K8SPG-1276, percona-postgresql-operator#1902).
//
// With spec.backups.trackLatestRestorableTime on, the operator appends a
// pg_waldump step to archive_command that records the newest archived commit
// timestamp, which its WAL watcher then publishes as the newest backup's
// status.latestRestorableTime: the only end of the PITR window this provider
// can read (see pitrWindow). Up to 3.1.1 that step ran as
// "archive-push && timestamp=...; if ...; fi", which exits 0 even when the
// push failed, so PostgreSQL recycled WAL that no repository held
// (https://github.com/openeverest/provider-percona-postgresql/issues/156).
// 3.1.2 groups the step behind the push ("archive-push && { ...; true; }"),
// so a failed push fails archive_command again.
const minRestorableTimeOperatorVersion = "3.1.2"

// trackRestorableTimeTokenPrefix starts the maintenance approval token for
// turning restorable-time tracking on in a cluster that already exists. The
// operator version completes it, so an approval given once is not reused if
// tracking goes off and comes back with a later operator.
const trackRestorableTimeTokenPrefix = "track-restorable-time-"

// trackLatestRestorableTime decides spec.backups.trackLatestRestorableTime
// for a cluster with backups enabled. live is the cluster as it is now (empty
// when it does not exist yet).
//
// Tracking is on only while the running operator is one whose archive_command
// keeps archive-push's exit status, and off otherwise: losing WAL silently is
// worse than not knowing the end of the window. A failure to find the
// operator therefore turns it off too.
func trackLatestRestorableTime(c *controller.Context, live *pgv2.PerconaPGCluster) bool {
	op, err := discoverOperator(c)
	if err != nil {
		log.FromContext(c.Context()).Error(err, "Operator version discovery failed; keeping trackLatestRestorableTime off")
		return false
	}
	return decideRestorableTimeTracking(c, live, op)
}

// decideRestorableTimeTracking is trackLatestRestorableTime once the operator
// has been found.
//
//   - An operator older than minRestorableTimeOperatorVersion: off.
//   - A cluster that tracks already: on. Its archive_command already carries
//     the tail, and turning it off would restart PostgreSQL. This holds
//     during a rollout from a fixed operator to a newer one, and when the
//     provider is upgraded together with the operator from a release that
//     left tracking at the operator's default (on): the old operator pod's
//     unsafe archive_command is gone once the new one reconciles, which
//     turning tracking off would not make any sooner.
//   - Otherwise only once the operator rollout is complete: an old operator
//     pod still reconciling would install its unsafe archive_command.
//   - A cluster that does not exist yet: on, nothing is running.
//   - An existing cluster: through maintenance approval. With tracking on,
//     the operator also makes track_commit_timestamp mandatory, a setting
//     PostgreSQL only reads at start, and it restarts the primary in place
//     to apply it, so writes stop whatever the replica count.
func decideRestorableTimeTracking(c *controller.Context, live *pgv2.PerconaPGCluster, op runningOperator) bool {
	if !operatorTracksRestorableTimeSafely(op.version) {
		return false
	}
	if tracksRestorableTime(live) {
		return true
	}
	if !op.rolledOut {
		return false
	}
	if live == nil || live.Name == "" {
		return true
	}
	return c.RequestMaintenance(trackRestorableTimeTokenPrefix+op.version,
		"Track the latest restorable time so the point-in-time recovery window is reported (restarts PostgreSQL to turn on track_commit_timestamp)",
		controller.MaintenanceDowntime)
}

// operatorTracksRestorableTimeSafely reports whether an operator of this
// version keeps archive_command's exit status with tracking on. A version
// that does not parse is treated as unsafe.
func operatorTracksRestorableTimeSafely(version string) bool {
	v, err := goversion.NewVersion(version)
	if err != nil {
		return false
	}
	return !v.LessThan(goversion.Must(goversion.NewVersion(minRestorableTimeOperatorVersion)))
}

// tracksRestorableTime reports whether the operator tracks the latest
// restorable time on cluster: backups are enabled and
// trackLatestRestorableTime is on or unset (the operator defaults it to on
// when backups are enabled).
func tracksRestorableTime(cluster *pgv2.PerconaPGCluster) bool {
	if cluster == nil || cluster.Name == "" || !cluster.Spec.Backups.IsEnabled() {
		return false
	}
	track := cluster.Spec.Backups.TrackLatestRestorableTime
	return track == nil || *track
}
