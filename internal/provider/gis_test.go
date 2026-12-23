package provider

import (
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestEngineGISEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		params string
		want   bool
	}{
		{name: "no parameters"},
		{name: "no gis", params: `{"configuration":"max_connections: 100"}`},
		{name: "enabled unset", params: `{"gis":{}}`},
		{name: "on", params: `{"gis":{"enabled":true}}`, want: true},
		{name: "off", params: `{"gis":{"enabled":false}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			engine := corev1alpha1.ComponentSpec{}
			if tt.params != "" {
				engine.Parameters = &runtime.RawExtension{Raw: []byte(tt.params)}
			}
			got, err := engineGISEnabled(engine)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// gisTestSpec returns a ProviderSpec with a small postgresqlGis catalog,
// keyed by postgresql version (per Percona's compatibility matrix), covering
// a case where the paired postgis build's tag differs from the postgresql
// version it's keyed by (17.10-1 -> postgis 17.10-2).
func gisTestSpec() *corev1alpha1.ProviderSpec {
	return &corev1alpha1.ProviderSpec{
		ComponentTypes: map[string]corev1alpha1.ComponentType{
			componentTypePostgreSQLGis: {
				DefaultVersion: "18.7.1-2",
				Versions: []corev1alpha1.ComponentVersion{
					{Version: "17.10-1", Image: "percona/percona-distribution-postgresql-with-postgis:17.10-2"},
					{Version: "17.12.1-2", Image: "percona/percona-distribution-postgresql-with-postgis:17.12.1-2"},
					{Version: "18.7.1-2", Image: "percona/percona-distribution-postgresql-with-postgis:18.7.1-2"},
				},
			},
		},
	}
}

func TestGISImageForVersion(t *testing.T) {
	t.Parallel()

	spec := gisTestSpec()

	t.Run("exact match", func(t *testing.T) {
		t.Parallel()
		img, err := gisImageForVersion(spec, "18.7.1-2")
		require.NoError(t, err)
		assert.Equal(t, "percona/percona-distribution-postgresql-with-postgis:18.7.1-2", img)
	})

	t.Run("matrix-paired build differs from a newer same-major build", func(t *testing.T) {
		t.Parallel()
		// 17.10-1 is paired with postgis 17.10-2, not the newer 17.12.1-2
		// postgis build: there is no "same major, newest build" fallback,
		// since postgis is compiled against a specific PG server ABI.
		img, err := gisImageForVersion(spec, "17.10-1")
		require.NoError(t, err)
		assert.Equal(t, "percona/percona-distribution-postgresql-with-postgis:17.10-2", img)
	})

	t.Run("unpaired version fails", func(t *testing.T) {
		t.Parallel()
		_, err := gisImageForVersion(spec, "99.1-1")
		require.ErrorContains(t, err, `no postgis image paired with postgresql version "99.1-1"`)
	})

	t.Run("no version to match against fails", func(t *testing.T) {
		t.Parallel()
		_, err := gisImageForVersion(spec, "")
		require.ErrorContains(t, err, "no engine version to match against")
	})

	t.Run("missing component type fails", func(t *testing.T) {
		t.Parallel()
		_, err := gisImageForVersion(&corev1alpha1.ProviderSpec{}, "18.7.1-2")
		require.ErrorContains(t, err, "postgresqlGis")
	})
}

func TestValidateEngineGIS(t *testing.T) {
	t.Parallel()

	spec := gisTestSpec()

	t.Run("disabled is always valid", func(t *testing.T) {
		t.Parallel()
		err := validateEngineGIS(spec, corev1alpha1.ComponentSpec{}, "99.1-1")
		require.NoError(t, err)
	})

	t.Run("enabled with a paired version is valid", func(t *testing.T) {
		t.Parallel()
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		err := validateEngineGIS(spec, engine, "18.7.1-2")
		require.NoError(t, err)
	})

	t.Run("enabled with an unpaired version fails", func(t *testing.T) {
		t.Parallel()
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		err := validateEngineGIS(spec, engine, "99.1-1")
		require.ErrorContains(t, err, "no postgis image")
	})
}

func gisTestContext(t *testing.T, maintenance *corev1alpha1.MaintenanceSpec) *controller.Context {
	t.Helper()
	in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
	in.Spec.Maintenance = maintenance
	return controller.NewContext(t.Context(), nil, in, "provider-percona-postgresql")
}

// gisLiveCluster returns a PerconaPGCluster with replicas engine replicas,
// as resolveEngineImage reads it to classify the restart's severity (see
// engineRestartSeverity).
func gisLiveCluster(replicas int32) *pgv2.PerconaPGCluster {
	return &pgv2.PerconaPGCluster{
		Spec: pgv2.PerconaPGClusterSpec{
			InstanceSets: pgv2.PGInstanceSets{{Replicas: &replicas}},
		},
	}
}

func TestResolveEngineImage(t *testing.T) {
	t.Parallel()

	spec := gisTestSpec()
	spec.ComponentTypes["postgresql"] = corev1alpha1.ComponentType{
		DefaultVersion: "18.7.1-2",
		Versions: []corev1alpha1.ComponentVersion{
			{Version: "18.7.1-2", Image: "percona/percona-distribution-postgresql:18.7.1-2"},
			{Version: "14.25-2", Image: "percona/percona-distribution-postgresql:14.25-2"},
		},
	}
	spec.Components = map[string]corev1alpha1.Component{
		common.ComponentEngine: {Type: componentTypePostgreSQL},
	}

	const (
		plainImage = "percona/percona-distribution-postgresql:18.7.1-2"
		gisImage   = "percona/percona-distribution-postgresql-with-postgis:18.7.1-2"
	)
	// Most sub-tests gate a change against a 2-replica cluster, so the
	// severity assertions below exercise the RollingRestart branch; a
	// dedicated sub-test covers the single-replica Downtime branch.
	live := gisLiveCluster(2)

	t.Run("explicit image wins", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Image: "custom/image:tag"}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", "")
		require.NoError(t, err)
		assert.Equal(t, "custom/image:tag", img)
	})

	t.Run("new instance applies gis immediately", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", "")
		require.NoError(t, err)
		assert.Equal(t, gisImage, img)
		assert.False(t, c.MaintenanceRequested(), "no existing image to restart, nothing to gate")
	})

	t.Run("same image needs no approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, plainImage, img)
		assert.False(t, c.MaintenanceRequested())
	})

	t.Run("plain version upgrade is not gated", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", "percona/percona-distribution-postgresql:14.25-2")
		require.NoError(t, err)
		assert.Equal(t, plainImage, img)
		assert.False(t, c.MaintenanceRequested())
	})

	t.Run("switching to gis on an existing instance is held without approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, plainImage, img, "kept the existing image until approved")
		assert.True(t, c.MaintenanceRequested())
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceRollingRestart, pending[0].Severity)
	})

	t.Run("switching to gis on a single-replica instance is classified as downtime", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, gisLiveCluster(1), spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, plainImage, img, "kept the existing image until approved")
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceDowntime, pending[0].Severity,
			"a single replica restarting is the outage, not a blip with a failover target")
	})

	t.Run("switching to gis on an existing instance applies once approved", func(t *testing.T) {
		t.Parallel()
		token := "gis-image-" + gisImage
		c := gisTestContext(t, &corev1alpha1.MaintenanceSpec{Approved: token})
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, gisImage, img)
	})

	t.Run("switching off gis is also gated", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, live, spec, engine, "18.7.1-2", gisImage)
		require.NoError(t, err)
		assert.Equal(t, gisImage, img, "kept the existing gis image until approved")
		assert.True(t, c.MaintenanceRequested())
	})
}

func TestApplyGISInitSQL(t *testing.T) {
	t.Parallel()

	t.Run("disabled leaves the cluster untouched", func(t *testing.T) {
		t.Parallel()
		cluster := &pgv2.PerconaPGCluster{}
		in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
		c := controller.NewContext(t.Context(), nil, in, "provider-percona-postgresql")
		require.NoError(t, applyGISInitSQL(c, cluster, false, true))
		assert.Nil(t, cluster.Spec.DatabaseInitSQL)
	})

	t.Run("enabled but not rolled out yet leaves the cluster untouched", func(t *testing.T) {
		t.Parallel()
		cluster := &pgv2.PerconaPGCluster{}
		in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
		c := controller.NewContext(t.Context(), nil, in, "provider-percona-postgresql")
		require.NoError(t, applyGISInitSQL(c, cluster, true, false))
		assert.Nil(t, cluster.Spec.DatabaseInitSQL, "must not race the still-rolling-out pods")
	})

	t.Run("enabled and rolled out creates the ConfigMap and points the cluster at it", func(t *testing.T) {
		t.Parallel()
		scheme := runtime.NewScheme()
		require.NoError(t, corev1.AddToScheme(scheme))
		require.NoError(t, corev1alpha1.AddToScheme(scheme))
		require.NoError(t, pgv2.AddToScheme(scheme))

		in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
		k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(in).Build()
		c := controller.NewContext(t.Context(), k8s, in, "provider-percona-postgresql")

		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyGISInitSQL(c, cluster, true, true))

		require.NotNil(t, cluster.Spec.DatabaseInitSQL)
		assert.Equal(t, "pg-gis-gis-init", cluster.Spec.DatabaseInitSQL.Name)
		assert.Equal(t, gisInitSQLKey, cluster.Spec.DatabaseInitSQL.Key)

		cm := &corev1.ConfigMap{}
		require.NoError(t, c.Get(cm, "pg-gis-gis-init"))
		assert.Contains(t, cm.Data[gisInitSQLKey], "CREATE EXTENSION IF NOT EXISTS postgis")
	})
}

func TestEngineImageRolledOut(t *testing.T) {
	t.Parallel()

	const image = "percona/percona-distribution-postgresql-with-postgis:18.7.1-2"

	newContext := func(t *testing.T, pods ...*corev1.Pod) *controller.Context {
		t.Helper()
		scheme := runtime.NewScheme()
		require.NoError(t, corev1.AddToScheme(scheme))
		require.NoError(t, corev1alpha1.AddToScheme(scheme))

		in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
		builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(in)
		for _, p := range pods {
			builder = builder.WithObjects(p)
		}
		return controller.NewContext(t.Context(), builder.Build(), in, "provider-percona-postgresql")
	}

	podWithImage := func(name, image string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels:    map[string]string{labelCluster: "pg-gis", labelData: dataPostgres},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: containerDatabase, Image: image}},
			},
		}
	}

	t.Run("no image to match against", func(t *testing.T) {
		t.Parallel()
		c := newContext(t)
		got, err := engineImageRolledOut(c, "")
		require.NoError(t, err)
		assert.False(t, got)
	})

	t.Run("no pods yet counts as rolled out", func(t *testing.T) {
		t.Parallel()
		c := newContext(t)
		got, err := engineImageRolledOut(c, image)
		require.NoError(t, err)
		assert.True(t, got)
	})

	t.Run("all pods already on the image", func(t *testing.T) {
		t.Parallel()
		c := newContext(t, podWithImage("pg-gis-instance1-0", image))
		got, err := engineImageRolledOut(c, image)
		require.NoError(t, err)
		assert.True(t, got)
	})

	t.Run("a pod still runs a previous image", func(t *testing.T) {
		t.Parallel()
		c := newContext(t,
			podWithImage("pg-gis-instance1-0", image),
			podWithImage("pg-gis-instance1-1", "percona/percona-distribution-postgresql:18.7.1-2"),
		)
		got, err := engineImageRolledOut(c, image)
		require.NoError(t, err)
		assert.False(t, got, "still rolling out, must not race the init SQL job")
	})
}
