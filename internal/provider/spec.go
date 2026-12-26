package provider

import (
	corev1 "k8s.io/api/core/v1"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
)

// The shape an Instance gets for what it leaves unset: how many PostgreSQL
// instances and PgBouncer pods it runs. The defaults: blocks in
// definition/topologies and the uiSchema defaultValues carry the same values,
// and spec 015 freezes them.
//
// Capacity is never defaulted (spec 015, D-7): an Instance with no resources
// runs without requests or limits, and the engine storage size is required.
// The default ClusterInstancePreset in the chart carries v1's "small" sizing,
// which the wizard pre-fills.
const (
	defaultEngineReplicas int32 = 2
	defaultProxyReplicas  int32 = 2
)

// legacyEngineStorage is the size releases before v2.0.0 gave an Instance
// that set no engine storage size.
//
// Legacy path: only an Instance stored before Validate required the size
// reaches Sync without one, since the runtime keeps syncing a generation it
// already applied that a newer rule rejects, and reports a SpecOutdated
// notice (openeverest/openeverest#4099). It keeps the size its volumes were
// created with, so an upgrade resizes nothing, and stays Ready; Sync logs the
// size to write. Remove it once minUpgradableFrom passes the last pre-GA
// release.
const legacyEngineStorage = "1Gi"

// defaultSpec provides a minimal valid starting point for PerconaPGCluster.
//
// It sets no resources and no volume size: Sync takes them from the
// Instance.
//
// CRVersion is left unset here: a new cluster leaves it unset so the
// operator pins its own running version on the first reconcile (see
// convergedCRVersion), and an existing cluster's CRVersion is always decided
// by convergedCRVersion before Sync applies the cluster, never by this
// default.
func defaultSpec() pgv2.PerconaPGClusterSpec {
	backupsEnabled := false

	return pgv2.PerconaPGClusterSpec{
		PostgresVersion: 16,
		InstanceSets: pgv2.PGInstanceSets{
			{
				Name: "instance1",
				DataVolumeClaimSpec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				},
			},
		},
		PMM: nil,
		Proxy: &pgv2.PGProxySpec{
			PGBouncer: &pgv2.PGBouncerSpec{},
		},
		Backups: pgv2.Backups{
			Enabled: &backupsEnabled,
		},
	}
}
