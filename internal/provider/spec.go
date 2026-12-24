package provider

import (
	corev1 "k8s.io/api/core/v1"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"k8s.io/apimachinery/pkg/api/resource"
)

// The values an Instance gets for what it leaves unset. They are the values
// a v1 user got from the wizard's pre-selected "small" size, and the uiSchema
// defaultValues and the defaults: blocks in definition/topologies carry the
// same ones. Spec 015 freezes them from GA until the release that declares
// them as defaults in the Provider: changing one resizes running databases.
const (
	defaultEngineReplicas int32 = 2
	defaultEngineCPU            = "1"
	defaultEngineMemory         = "2Gi"
	defaultEngineStorage        = "25Gi"
	defaultProxyReplicas  int32 = 2
	defaultProxyCPU             = "200m"
	defaultProxyMemory          = "128Mi"
)

// defaultSpec provides a minimal valid starting point for PerconaPGCluster.
//
// The engine and PgBouncer resources here are limits only: Sync sets each
// request to its limit. An Instance that sets resources replaces them as a
// whole, so resources: {} means no limits.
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
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse(defaultEngineStorage),
						},
					},
				},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(defaultEngineCPU),
						corev1.ResourceMemory: resource.MustParse(defaultEngineMemory),
					},
				},
			},
		},
		PMM: nil,
		Proxy: &pgv2.PGProxySpec{
			PGBouncer: &pgv2.PGBouncerSpec{
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(defaultProxyCPU),
						corev1.ResourceMemory: resource.MustParse(defaultProxyMemory),
					},
				},
			},
		},
		Backups: pgv2.Backups{
			Enabled: &backupsEnabled,
		},
	}
}
