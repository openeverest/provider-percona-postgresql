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

// gisTestSpec returns a ProviderSpec with a small postgresqlGis catalog
// covering the mismatched-build-suffix case (14.24-1 only in postgresql,
// 14.24-3 the latest postgis build for the same major).
func gisTestSpec() *corev1alpha1.ProviderSpec {
	return &corev1alpha1.ProviderSpec{
		ComponentTypes: map[string]corev1alpha1.ComponentType{
			componentTypePostgreSQLGis: {
				DefaultVersion: "18.7.1-2",
				Versions: []corev1alpha1.ComponentVersion{
					{Version: "14.24-1", Image: "percona/percona-distribution-postgresql-with-postgis:14.24-1"},
					{Version: "14.24-3", Image: "percona/percona-distribution-postgresql-with-postgis:14.24-3"},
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

	t.Run("falls back to the newest build for the same major", func(t *testing.T) {
		t.Parallel()
		// 14.25-2 only exists in the postgresql catalog; postgis's closest
		// build for PostgreSQL 14 is 14.24-3.
		img, err := gisImageForVersion(spec, "14.25-2")
		require.NoError(t, err)
		assert.Equal(t, "percona/percona-distribution-postgresql-with-postgis:14.24-3", img)
	})

	t.Run("no usable version falls back to the catalog default", func(t *testing.T) {
		t.Parallel()
		img, err := gisImageForVersion(spec, "")
		require.NoError(t, err)
		assert.Equal(t, "percona/percona-distribution-postgresql-with-postgis:18.7.1-2", img)
	})

	t.Run("unknown major fails", func(t *testing.T) {
		t.Parallel()
		_, err := gisImageForVersion(spec, "99.1-1")
		require.ErrorContains(t, err, "no postgis image for PostgreSQL major version 99")
	})

	t.Run("missing component type fails", func(t *testing.T) {
		t.Parallel()
		_, err := gisImageForVersion(&corev1alpha1.ProviderSpec{}, "18.7.1-2")
		require.ErrorContains(t, err, "postgresqlGis")
	})
}

func TestVersionLess(t *testing.T) {
	t.Parallel()

	tests := []struct {
		a, b string
		want bool
	}{
		{"17.9-1", "17.12.1-2", true},
		{"17.12.1-2", "17.9-1", false},
		{"14.24-1", "14.24-3", true},
		{"14.24-3", "14.24-1", false},
		{"18.7.1-2", "18.7.1-2", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, versionLess(tt.a, tt.b), "versionLess(%q, %q)", tt.a, tt.b)
	}
}

func TestValidateEngineGIS(t *testing.T) {
	t.Parallel()

	spec := gisTestSpec()

	t.Run("disabled is always valid", func(t *testing.T) {
		t.Parallel()
		err := validateEngineGIS(spec, corev1alpha1.ComponentSpec{}, "99.1-1")
		require.NoError(t, err)
	})

	t.Run("enabled with a resolvable version is valid", func(t *testing.T) {
		t.Parallel()
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		err := validateEngineGIS(spec, engine, "18.7.1-2")
		require.NoError(t, err)
	})

	t.Run("enabled with an unresolvable major fails", func(t *testing.T) {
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

	t.Run("explicit image wins", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Image: "custom/image:tag"}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", "")
		require.NoError(t, err)
		assert.Equal(t, "custom/image:tag", img)
	})

	t.Run("new instance applies gis immediately", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", "")
		require.NoError(t, err)
		assert.Equal(t, gisImage, img)
		assert.False(t, c.MaintenanceRequested(), "no existing image to restart, nothing to gate")
	})

	t.Run("same image needs no approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, plainImage, img)
		assert.False(t, c.MaintenanceRequested())
	})

	t.Run("plain version upgrade is not gated", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", "percona/percona-distribution-postgresql:14.25-2")
		require.NoError(t, err)
		assert.Equal(t, plainImage, img)
		assert.False(t, c.MaintenanceRequested())
	})

	t.Run("switching to gis on an existing instance is held without approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, plainImage, img, "kept the existing image until approved")
		assert.True(t, c.MaintenanceRequested())
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceRollingRestart, pending[0].Severity)
	})

	t.Run("switching to gis on an existing instance applies once approved", func(t *testing.T) {
		t.Parallel()
		token := "gis-image-" + gisImage
		c := gisTestContext(t, &corev1alpha1.MaintenanceSpec{Approved: token})
		engine := corev1alpha1.ComponentSpec{Parameters: &runtime.RawExtension{Raw: []byte(`{"gis":{"enabled":true}}`)}}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", plainImage)
		require.NoError(t, err)
		assert.Equal(t, gisImage, img)
	})

	t.Run("switching off gis is also gated", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		engine := corev1alpha1.ComponentSpec{}
		img, err := resolveEngineImage(c, spec, engine, "18.7.1-2", gisImage)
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
		require.NoError(t, applyGISInitSQL(c, cluster, false))
		assert.Nil(t, cluster.Spec.DatabaseInitSQL)
	})

	t.Run("enabled creates the ConfigMap and points the cluster at it", func(t *testing.T) {
		t.Parallel()
		scheme := runtime.NewScheme()
		require.NoError(t, corev1.AddToScheme(scheme))
		require.NoError(t, corev1alpha1.AddToScheme(scheme))
		require.NoError(t, pgv2.AddToScheme(scheme))

		in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-gis", Namespace: "default"}}
		k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(in).Build()
		c := controller.NewContext(t.Context(), k8s, in, "provider-percona-postgresql")

		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyGISInitSQL(c, cluster, true))

		require.NotNil(t, cluster.Spec.DatabaseInitSQL)
		assert.Equal(t, "pg-gis-gis-init", cluster.Spec.DatabaseInitSQL.Name)
		assert.Equal(t, gisInitSQLKey, cluster.Spec.DatabaseInitSQL.Key)

		cm := &corev1.ConfigMap{}
		require.NoError(t, c.Get(cm, "pg-gis-gis-init"))
		assert.Contains(t, cm.Data[gisInitSQLKey], "CREATE EXTENSION IF NOT EXISTS postgis")
	})
}
