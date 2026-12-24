package provider

import (
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// sidecarTestContext returns a Context for a minimal Instance named
// "pg-sidecar", with maintenance set as given. It backs the gatedSidecarImage
// tests in this file, which don't need a fake client: applyLogCollector
// never reads the cluster back from it.
func sidecarTestContext(t *testing.T, maintenance *corev1alpha1.MaintenanceSpec) *controller.Context {
	t.Helper()
	in := &corev1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg-sidecar", Namespace: "default"}}
	in.Spec.Maintenance = maintenance
	return controller.NewContext(t.Context(), nil, in, "provider-percona-postgresql")
}

func TestLogCollectorEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		params string
		want   *bool
	}{
		{name: "no parameters"},
		{name: "no logCollector", params: `{"configuration":"max_connections: 100"}`},
		{name: "enabled unset", params: `{"logCollector":{}}`},
		{name: "on", params: `{"logCollector":{"enabled":true}}`, want: new(true)},
		{name: "off", params: `{"logCollector":{"enabled":false}}`, want: new(false)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			engine := corev1alpha1.ComponentSpec{}
			if tt.params != "" {
				engine.Parameters = &runtime.RawExtension{Raw: []byte(tt.params)}
			}
			got, err := logCollectorEnabled(engine)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestApplyLogCollector(t *testing.T) {
	t.Parallel()

	const image = "percona/fluentbit:5.1.1-1"
	tests := []struct {
		name        string
		enabled     *bool
		image       string
		wantSpec    bool
		wantEnabled *bool
		wantErr     string
	}{
		{name: "unset leaves the default to the operator", image: image, wantSpec: true},
		{name: "on", enabled: new(true), image: image, wantSpec: true, wantEnabled: new(true)},
		{name: "off", enabled: new(false), image: image, wantSpec: true, wantEnabled: new(false)},
		{name: "no image and unset leaves it out", wantSpec: false},
		{name: "no image and off leaves it out", enabled: new(false), wantSpec: false},
		{name: "no image and on fails", enabled: new(true), wantErr: "cannot resolve the fluentbit image"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := sidecarTestContext(t, nil)
			cluster := &pgv2.PerconaPGCluster{}
			err := applyLogCollector(c, gisLiveCluster(2), cluster, tt.enabled, "", tt.image)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			if !tt.wantSpec {
				assert.Nil(t, cluster.Spec.LogCollector)
				return
			}
			require.NotNil(t, cluster.Spec.LogCollector)
			assert.Equal(t, tt.wantEnabled, cluster.Spec.LogCollector.Enabled)
			assert.Equal(t, image, cluster.Spec.LogCollector.Image)
			assert.Equal(t, "50m", cluster.Spec.LogCollector.Resources.Requests.Cpu().String())
			assert.Equal(t, "200Mi", cluster.Spec.LogCollector.Resources.Limits.Memory().String())
		})
	}
}

// TestApplyLogCollectorGatesCatalogBumps covers the case a plain
// enabled/image table can't: a provider upgrade bumping the catalog's
// fluentbit default on an Instance that already runs the log collector must
// not roll its pods without approval (see gatedSidecarImage).
func TestApplyLogCollectorGatesCatalogBumps(t *testing.T) {
	t.Parallel()

	const (
		oldImage = "percona/fluentbit:5.1.1-1"
		newImage = "percona/fluentbit:5.1.4-2"
	)

	t.Run("a catalog bump on an existing cluster is held without approval", func(t *testing.T) {
		t.Parallel()
		c := sidecarTestContext(t, nil)
		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyLogCollector(c, gisLiveCluster(2), cluster, new(true), oldImage, newImage))
		require.NotNil(t, cluster.Spec.LogCollector)
		assert.Equal(t, oldImage, cluster.Spec.LogCollector.Image, "kept the existing image until approved")
		assert.True(t, c.MaintenanceRequested())
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceRollingRestart, pending[0].Severity)
	})

	t.Run("a catalog bump on a single-replica cluster is classified as downtime", func(t *testing.T) {
		t.Parallel()
		c := sidecarTestContext(t, nil)
		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyLogCollector(c, gisLiveCluster(1), cluster, new(true), oldImage, newImage))
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceDowntime, pending[0].Severity,
			"a single replica restarting is the outage, not a blip with a failover target")
	})

	t.Run("applies once approved", func(t *testing.T) {
		t.Parallel()
		token := "log collector-image-" + newImage
		c := sidecarTestContext(t, &corev1alpha1.MaintenanceSpec{Approved: token})
		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyLogCollector(c, gisLiveCluster(2), cluster, new(true), oldImage, newImage))
		require.NotNil(t, cluster.Spec.LogCollector)
		assert.Equal(t, newImage, cluster.Spec.LogCollector.Image)
	})

	t.Run("a new cluster applies the catalog image immediately", func(t *testing.T) {
		t.Parallel()
		c := sidecarTestContext(t, nil)
		cluster := &pgv2.PerconaPGCluster{}
		require.NoError(t, applyLogCollector(c, gisLiveCluster(2), cluster, new(true), "", newImage))
		require.NotNil(t, cluster.Spec.LogCollector)
		assert.Equal(t, newImage, cluster.Spec.LogCollector.Image)
		assert.False(t, c.MaintenanceRequested(), "no existing image to restart, nothing to gate")
	})
}
