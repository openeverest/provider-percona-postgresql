package provider

import (
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
)

func clusterWithReplicas(engine, pgbouncer *int32) *pgv2.PerconaPGCluster {
	cluster := &pgv2.PerconaPGCluster{}
	if engine != nil {
		cluster.Spec.InstanceSets = pgv2.PGInstanceSets{{Replicas: engine}}
	}
	if pgbouncer != nil {
		cluster.Spec.Proxy = &pgv2.PGProxySpec{PGBouncer: &pgv2.PGBouncerSpec{Replicas: pgbouncer}}
	}
	return cluster
}

func int32p(v int32) *int32 { return &v }

func TestEngineRestartSeverity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		engine  *int32
		wantSev corev1alpha1.MaintenanceSeverity
	}{
		{name: "unset is treated as a single replica", engine: nil, wantSev: corev1alpha1.MaintenanceDowntime},
		{name: "single replica has no failover target", engine: int32p(1), wantSev: corev1alpha1.MaintenanceDowntime},
		{name: "zero replicas has no failover target", engine: int32p(0), wantSev: corev1alpha1.MaintenanceDowntime},
		{name: "two replicas can fail over", engine: int32p(2), wantSev: corev1alpha1.MaintenanceRollingRestart},
		{name: "three replicas can fail over", engine: int32p(3), wantSev: corev1alpha1.MaintenanceRollingRestart},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := engineRestartSeverity(clusterWithReplicas(tt.engine, nil))
			assert.Equal(t, tt.wantSev, got)
		})
	}
}

func TestPgBouncerRestartSeverity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		pgbouncer *int32
		wantSev   corev1alpha1.MaintenanceSeverity
	}{
		{name: "unset is treated as a single replica", pgbouncer: nil, wantSev: corev1alpha1.MaintenanceDowntime},
		{name: "single replica has no failover target", pgbouncer: int32p(1), wantSev: corev1alpha1.MaintenanceDowntime},
		{name: "two replicas can fail over", pgbouncer: int32p(2), wantSev: corev1alpha1.MaintenanceRollingRestart},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := pgBouncerRestartSeverity(clusterWithReplicas(nil, tt.pgbouncer))
			assert.Equal(t, tt.wantSev, got)
		})
	}
}

func TestCrVersionSeverity(t *testing.T) {
	t.Parallel()

	t.Run("HA engine, HA PgBouncer: rolling restart", func(t *testing.T) {
		t.Parallel()
		got := crVersionSeverity(clusterWithReplicas(int32p(3), int32p(2)))
		assert.Equal(t, corev1alpha1.MaintenanceRollingRestart, got)
	})

	t.Run("single engine replica: downtime, regardless of PgBouncer", func(t *testing.T) {
		t.Parallel()
		got := crVersionSeverity(clusterWithReplicas(int32p(1), int32p(2)))
		assert.Equal(t, corev1alpha1.MaintenanceDowntime, got)
	})

	t.Run("single PgBouncer replica fronting an HA engine: downtime", func(t *testing.T) {
		t.Parallel()
		got := crVersionSeverity(clusterWithReplicas(int32p(3), int32p(1)))
		assert.Equal(t, corev1alpha1.MaintenanceDowntime, got)
	})

	t.Run("PgBouncer disabled (zero replicas) does not force downtime on its own", func(t *testing.T) {
		t.Parallel()
		// Replicas: 0 means PGBouncer is explicitly turned off (see
		// pgBouncerEnabled), so there is nothing to fail over and nothing to
		// restart; the engine's own replica count still governs.
		got := crVersionSeverity(clusterWithReplicas(int32p(3), int32p(0)))
		assert.Equal(t, corev1alpha1.MaintenanceRollingRestart, got)
	})
}
