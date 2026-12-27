package provider

import (
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
)

// MaintenanceRollingRestart promises that connections merely blip and
// reconnect while nodes restart one at a time, with high availability
// preserved throughout (see api/core/v1alpha1.MaintenanceRollingRestart).
// That only holds when a second replica of whatever is restarting is up to
// take over while the first one restarts. With a single running replica,
// that one instance restarting IS the outage: writes fail for as long as
// the pod takes to come back, which is exactly MaintenanceDowntime's
// "service unavailable for a window; writes pause until the action
// completes" -- so that is what gets reported instead, letting the owner
// weigh a real outage window rather than being told to expect a brief
// blip.
//
// The three functions below classify by what the action actually restarts,
// read off the live cluster (not the desired spec a Sync in progress hasn't
// applied yet, since that's what will actually be rolled if the action
// proceeds this pass):
//   - engineRestartSeverity: actions that roll only the engine (instance
//     set) pods -- the GIS flavor switch, and the log collector / pgBackRest
//     / postgres_exporter sidecar images.
//   - pgBouncerRestartSeverity: actions that roll only PgBouncer pods --
//     the pgbouncer_exporter sidecar image.
//   - crVersionSeverity: the crVersion bump, which the operator copies onto
//     the instance, PgBouncer and pgBackRest pod template labels alike, so
//     it rolls the engine and (when enabled) PgBouncer together; either one
//     running a single replica turns it into an outage.

// engineRestartSeverity classifies an action that rolls only the engine's
// instance-set pods.
func engineRestartSeverity(live *pgv2.PerconaPGCluster) controller.MaintenanceSeverity {
	if engineReplicas(live) <= 1 {
		return controller.MaintenanceDowntime
	}
	return controller.MaintenanceRollingRestart
}

// pgBouncerRestartSeverity classifies an action that rolls only PgBouncer's
// pods. Callers must only call this while PgBouncer is actually enabled and
// being restarted; an unused action requested while it is disabled would
// otherwise be misclassified by a stale/unset replica count.
func pgBouncerRestartSeverity(live *pgv2.PerconaPGCluster) controller.MaintenanceSeverity {
	if pgBouncerReplicas(live) <= 1 {
		return controller.MaintenanceDowntime
	}
	return controller.MaintenanceRollingRestart
}

// crVersionSeverity classifies the crVersion bump, which rolls the engine
// and (when enabled) PgBouncer together: either one running a single
// replica turns the bump into an outage for whatever it fronts.
func crVersionSeverity(live *pgv2.PerconaPGCluster) controller.MaintenanceSeverity {
	if engineReplicas(live) <= 1 {
		return controller.MaintenanceDowntime
	}
	if pgBouncerEnabled(live) && pgBouncerReplicas(live) <= 1 {
		return controller.MaintenanceDowntime
	}
	return controller.MaintenanceRollingRestart
}

// engineReplicas returns the live cluster's engine (instance set) replica
// count. Unset (no instance sets yet, or a nil Replicas pointer) counts as
// 1: Sync always sets this pointer once the cluster exists, so unset means
// we cannot confirm HA holds, and the no-failover-target case must be
// assumed rather than the best one.
func engineReplicas(live *pgv2.PerconaPGCluster) int32 {
	if len(live.Spec.InstanceSets) == 0 || live.Spec.InstanceSets[0].Replicas == nil {
		return 1
	}
	return *live.Spec.InstanceSets[0].Replicas
}

// pgBouncerReplicas returns the live cluster's PgBouncer replica count,
// unset counting as 1 for the same reason as engineReplicas. Callers must
// check pgBouncerEnabled first: a nil Replicas pointer on an enabled
// PgBouncer section means "operator default" (also 1 in practice), not 0.
func pgBouncerReplicas(live *pgv2.PerconaPGCluster) int32 {
	if live.Spec.Proxy == nil || live.Spec.Proxy.PGBouncer == nil || live.Spec.Proxy.PGBouncer.Replicas == nil {
		return 1
	}
	return *live.Spec.Proxy.PGBouncer.Replicas
}

// restartEffect words what a pod restart at severity means for the owner. The
// owner reads it when deciding whether to approve, so it must not promise a
// rolling restart when there is no failover target.
func restartEffect(severity controller.MaintenanceSeverity) string {
	if severity == controller.MaintenanceDowntime {
		return "causes downtime while the pods restart"
	}
	return "causes a rolling restart"
}
