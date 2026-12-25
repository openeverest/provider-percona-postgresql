package provider

import (
	"context"
	"testing"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
)

func crVersionContext(t *testing.T, maintenance *corev1alpha1.MaintenanceSpec, objs ...client.Object) *controller.Context {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1alpha1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))
	require.NoError(t, appsv1.AddToScheme(scheme))

	orig := currentNamespace
	currentNamespace = func() (string, error) { return "everest-system", nil }
	t.Cleanup(func() { currentNamespace = orig })

	in := &corev1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "db"},
		Spec:       corev1alpha1.InstanceSpec{Maintenance: maintenance},
	}
	provider := &corev1alpha1.Provider{
		ObjectMeta: metav1.ObjectMeta{Name: "percona-postgresql"},
		Spec:       corev1alpha1.ProviderSpec{Release: &corev1alpha1.Release{Version: "0.7.3"}},
	}
	operator := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "release-operator", Namespace: "everest-system"},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Image: "percona/percona-postgresql-operator:3.1.1"}},
		}}},
	}
	objs = append(objs, in, provider, operator)
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return controller.NewContext(context.Background(), fakeClient, in, "percona-postgresql")
}

// existingCluster returns a PerconaPGCluster with crVersion and a 3-replica
// engine plus a 2-replica PgBouncer, so a convergence bump against it
// exercises the RollingRestart branch (see crVersionSeverity); the
// single-replica/Downtime branch is covered by dedicated sub-tests below.
func existingCluster(crVersion string) *pgv2.PerconaPGCluster {
	replicas := int32(3)
	bouncerReplicas := int32(2)
	return &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "db"},
		Spec: pgv2.PerconaPGClusterSpec{
			CRVersion:    crVersion,
			InstanceSets: pgv2.PGInstanceSets{{Replicas: &replicas}},
			Proxy:        &pgv2.PGProxySpec{PGBouncer: &pgv2.PGBouncerSpec{Replicas: &bouncerReplicas}},
		},
	}
}

// existingClusterSingleReplica is like existingCluster but with a single
// engine replica and no PgBouncer, so it has no failover target.
func existingClusterSingleReplica(crVersion string) *pgv2.PerconaPGCluster {
	replicas := int32(1)
	return &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "db"},
		Spec: pgv2.PerconaPGClusterSpec{
			CRVersion:    crVersion,
			InstanceSets: pgv2.PGInstanceSets{{Replicas: &replicas}},
		},
	}
}

// existingClusterSinglePgBouncer is like existingCluster but with a single
// PgBouncer replica fronting an otherwise-HA engine.
func existingClusterSinglePgBouncer(crVersion string) *pgv2.PerconaPGCluster {
	replicas := int32(3)
	bouncerReplicas := int32(1)
	return &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "db"},
		Spec: pgv2.PerconaPGClusterSpec{
			CRVersion:    crVersion,
			InstanceSets: pgv2.PGInstanceSets{{Replicas: &replicas}},
			Proxy:        &pgv2.PGProxySpec{PGBouncer: &pgv2.PGBouncerSpec{Replicas: &bouncerReplicas}},
		},
	}
}

func TestConvergedCRVersion(t *testing.T) {
	t.Run("new cluster leaves crVersion for the operator to pin", func(t *testing.T) {
		c := crVersionContext(t, nil)

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Empty(t, got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("converged cluster stays put without maintenance", func(t *testing.T) {
		c := crVersionContext(t, nil, existingCluster("3.1.1"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.1", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("semantically equal version is not a lag", func(t *testing.T) {
		c := crVersionContext(t, nil, existingCluster("3.1.1"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.1", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("lagging cluster is held at its current version by default", func(t *testing.T) {
		c := crVersionContext(t, nil, existingCluster("3.1.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.0", got, "the bump must not happen without approval")
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, "upgrade-to-0.7.3", pending[0].ApprovalToken, "token names the provider release, not operator internals")
		assert.Equal(t, corev1alpha1.MaintenanceRollingRestart, pending[0].Severity)
		assert.Equal(t, "Apply the new operator compatibility version (causes a rolling restart)", pending[0].Description)
	})

	t.Run("a single engine replica has no failover target: classified as downtime", func(t *testing.T) {
		c := crVersionContext(t, nil, existingClusterSingleReplica("3.1.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.0", got, "the bump must not happen without approval")
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, corev1alpha1.MaintenanceDowntime, pending[0].Severity,
			"restarting the only engine pod is the outage, not a blip with a standby to fail over to")
		assert.Equal(t, "Apply the new operator compatibility version (causes downtime while the pods restart)", pending[0].Description)
	})

	t.Run("a single PgBouncer replica fronting an HA engine is still classified as downtime", func(t *testing.T) {
		c := crVersionContext(t, nil, existingClusterSinglePgBouncer("3.1.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.0", got, "the bump must not happen without approval")
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, corev1alpha1.MaintenanceDowntime, pending[0].Severity,
			"crVersion rolls PgBouncer too; its single replica restarting drops every connection routed through it")
		assert.Equal(t, "Apply the new operator compatibility version (causes downtime while the pods restart)", pending[0].Description)
	})

	t.Run("tolerant instance converges hands-off", func(t *testing.T) {
		c := crVersionContext(t,
			&corev1alpha1.MaintenanceSpec{AutoApproveUpTo: corev1alpha1.MaintenanceRollingRestart},
			existingCluster("3.1.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.1", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("token approval converges a held cluster", func(t *testing.T) {
		c := crVersionContext(t,
			&corev1alpha1.MaintenanceSpec{Approved: "upgrade-to-0.7.3"},
			existingCluster("3.1.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.1.1", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("mid-creation empty crVersion is left for the operator", func(t *testing.T) {
		c := crVersionContext(t, nil, existingCluster(""))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Empty(t, got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("cluster ahead of the operator is left alone", func(t *testing.T) {
		// A provider chart rollback leaves the CR ahead of the running
		// operator; converging would be a downgrade, which is never offered.
		c := crVersionContext(t, nil, existingCluster("3.2.0"))

		got, err := convergedCRVersion(c)

		require.NoError(t, err)
		assert.Equal(t, "3.2.0", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("discovery failure holds the current version without failing", func(t *testing.T) {
		c := crVersionContext(t, nil, existingCluster("3.1.0"))
		orig := currentNamespace
		currentNamespace = func() (string, error) { return "", assert.AnError }
		t.Cleanup(func() { currentNamespace = orig })

		got, err := convergedCRVersion(c)

		require.NoError(t, err, "a discovery failure must not stop unrelated spec management")
		assert.Equal(t, "3.1.0", got)
		assert.Empty(t, c.GetPendingMaintenance())
	})
}
