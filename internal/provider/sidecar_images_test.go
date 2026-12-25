package provider

import (
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGatedPGBackRestImage covers a provider upgrade that bumps the catalog's
// pgBackRest default: it needs approval only when pods actually run it.
func TestGatedPGBackRestImage(t *testing.T) {
	t.Parallel()

	const (
		oldImage = "percona/percona-pgbackrest:2.59.0-1"
		newImage = "percona/percona-pgbackrest:2.60.1-2"
	)
	tests := []struct {
		name           string
		backupsEnabled *bool
		replicas       int32
		existingImage  string
		approved       string
		wantImage      string
		wantSeverity   corev1alpha1.MaintenanceSeverity // "" when nothing is pending
	}{
		{name: "backups disabled, single replica: applies without approval", backupsEnabled: new(false), replicas: 1, existingImage: oldImage, wantImage: newImage},
		{name: "backups disabled, HA: applies without approval", backupsEnabled: new(false), replicas: 3, existingImage: oldImage, wantImage: newImage},
		{name: "backups enabled, single replica: held as downtime", backupsEnabled: new(true), replicas: 1, existingImage: oldImage, wantImage: oldImage, wantSeverity: corev1alpha1.MaintenanceDowntime},
		{name: "backups enabled, HA: held as a rolling restart", backupsEnabled: new(true), replicas: 3, existingImage: oldImage, wantImage: oldImage, wantSeverity: corev1alpha1.MaintenanceRollingRestart},
		{name: "enabled unset counts as enabled", replicas: 1, existingImage: oldImage, wantImage: oldImage, wantSeverity: corev1alpha1.MaintenanceDowntime},
		{name: "backups enabled: applies once approved", backupsEnabled: new(true), replicas: 1, existingImage: oldImage, approved: "pgBackRest-image-" + newImage, wantImage: newImage},
		{name: "new cluster applies immediately", replicas: 1, wantImage: newImage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := sidecarTestContext(t, &corev1alpha1.MaintenanceSpec{Approved: tt.approved})
			live := gisLiveCluster(tt.replicas)
			live.Spec.Backups.Enabled = tt.backupsEnabled
			live.Spec.Backups.PGBackRest.Image = tt.existingImage

			assert.Equal(t, tt.wantImage, gatedPGBackRestImage(c, live, newImage))

			pending := c.GetPendingMaintenance()
			if tt.wantSeverity == "" {
				assert.Empty(t, pending)
				return
			}
			require.Len(t, pending, 1)
			assert.Equal(t, tt.wantSeverity, pending[0].Severity)
		})
	}
}
