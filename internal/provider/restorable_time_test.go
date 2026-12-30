package provider

import (
	"testing"
	"time"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
)

func TestOperatorTracksRestorableTimeSafely(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		version string
		want    bool
	}{
		{"3.1.1", false},
		{"3.1.2", true},
		{"3.1.3", true},
		{"3.2.0", true},
		{"4.0.0", true},
		{"2.9.0", false},
		{"3.1.2-rc1", false},
		{"main", false},
		{"", false},
	} {
		t.Run(tt.version, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, operatorTracksRestorableTimeSafely(tt.version))
		})
	}
}

func TestTracksRestorableTime(t *testing.T) {
	t.Parallel()

	on, off := true, false
	cluster := func(enabled, track *bool) *pgv2.PerconaPGCluster {
		return &pgv2.PerconaPGCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "pg"},
			Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{
				Enabled:                   enabled,
				TrackLatestRestorableTime: track,
			}},
		}
	}

	assert.False(t, tracksRestorableTime(nil), "no cluster")
	assert.False(t, tracksRestorableTime(&pgv2.PerconaPGCluster{}), "a cluster that does not exist yet")
	assert.True(t, tracksRestorableTime(cluster(&on, nil)), "unset defaults to on while backups are enabled")
	assert.True(t, tracksRestorableTime(cluster(&on, &on)))
	assert.False(t, tracksRestorableTime(cluster(&on, &off)))
	assert.False(t, tracksRestorableTime(cluster(&off, nil)), "the operator only defaults it with backups enabled")
	assert.False(t, tracksRestorableTime(cluster(&off, &on)))
}

// restorableTimeContext returns a Context for an Instance with maintenance;
// decideRestorableTimeTracking reads nothing through the client.
func restorableTimeContext(t *testing.T, maintenance *oecorev1.MaintenanceSpec) *controller.Context {
	t.Helper()
	in := &oecorev1.Instance{ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: "db"}}
	in.Spec.Maintenance = maintenance
	return controller.NewContext(t.Context(), nil, in, "percona-postgresql")
}

// trackingCluster returns an existing PerconaPGCluster with backups enabled
// and trackLatestRestorableTime set to track.
func trackingCluster(track bool) *pgv2.PerconaPGCluster {
	enabled := true
	return &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: "db"},
		Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{
			Enabled:                   &enabled,
			TrackLatestRestorableTime: &track,
		}},
	}
}

func TestDecideRestorableTimeTracking(t *testing.T) {
	t.Parallel()

	fixed := runningOperator{version: "3.1.2", rolledOut: true}
	fixedRollingOut := runningOperator{version: "3.1.2", rolledOut: false}
	unfixed := runningOperator{version: "3.1.1", rolledOut: true}

	t.Run("an operator without the fix keeps tracking off, even where it is on", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.False(t, decideRestorableTimeTracking(c, &pgv2.PerconaPGCluster{}, unfixed))
		assert.False(t, decideRestorableTimeTracking(c, trackingCluster(true), unfixed))
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("a new cluster tracks with a fixed operator", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.True(t, decideRestorableTimeTracking(c, &pgv2.PerconaPGCluster{}, fixed))
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("a new cluster waits for the operator rollout to complete", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.False(t, decideRestorableTimeTracking(c, &pgv2.PerconaPGCluster{}, fixedRollingOut))
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("a cluster that tracks already keeps tracking, even mid-rollout", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.True(t, decideRestorableTimeTracking(c, trackingCluster(true), fixed))
		assert.True(t, decideRestorableTimeTracking(c, trackingCluster(true), fixedRollingOut))
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("an existing cluster asks for maintenance before turning tracking on", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.False(t, decideRestorableTimeTracking(c, trackingCluster(false), fixed))
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, "track-restorable-time-3.1.2", pending[0].ApprovalToken)
		assert.Equal(t, controller.MaintenanceDowntime, pending[0].Severity)
	})

	t.Run("an existing cluster turns tracking on once approved", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, &oecorev1.MaintenanceSpec{Approved: "track-restorable-time-3.1.2"})

		assert.True(t, decideRestorableTimeTracking(c, trackingCluster(false), fixed))
		assert.Empty(t, c.GetPendingMaintenance())
	})

	t.Run("an existing cluster does not ask while the operator rolls out", func(t *testing.T) {
		t.Parallel()
		c := restorableTimeContext(t, nil)

		assert.False(t, decideRestorableTimeTracking(c, trackingCluster(false), fixedRollingOut))
		assert.Empty(t, c.GetPendingMaintenance())
	})
}

func TestDeploymentRolledOut(t *testing.T) {
	t.Parallel()

	three := int32(3)
	for _, tt := range []struct {
		name   string
		d      appsv1.Deployment
		wanted bool
	}{
		{
			name:   "complete",
			d:      rolledOutDeployment(),
			wanted: true,
		},
		{
			name: "spec change not observed yet",
			d: func() appsv1.Deployment {
				d := rolledOutDeployment()
				d.Generation = 3
				return d
			}(),
		},
		{
			name: "old pod still running",
			d: func() appsv1.Deployment {
				d := rolledOutDeployment()
				d.Status.Replicas = 2
				return d
			}(),
		},
		{
			name: "new pod not available yet",
			d: func() appsv1.Deployment {
				d := rolledOutDeployment()
				d.Status.AvailableReplicas = 0
				return d
			}(),
		},
		{
			name: "fewer updated replicas than desired",
			d: func() appsv1.Deployment {
				d := rolledOutDeployment()
				d.Spec.Replicas = &three
				return d
			}(),
		},
		{
			name: "no status at all",
			d:    *operatorDeployment("op", "percona/percona-postgresql-operator:3.1.2"),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.wanted, deploymentRolledOut(&tt.d))
		})
	}
}

// rolledOutDeployment returns a one-replica operator Deployment at 3.1.2
// whose rollout is complete.
func rolledOutDeployment() appsv1.Deployment {
	d := operatorDeployment("op", "percona/percona-postgresql-operator:3.1.2")
	d.Generation = 2
	d.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 2,
		Replicas:           1,
		UpdatedReplicas:    1,
		AvailableReplicas:  1,
	}
	return *d
}

// TestApplyBackupSettings_RestorableTimeTracking covers the decision wired
// into applyBackupSettings, against a discovered operator. Not parallel: it
// overrides currentNamespace.
func TestApplyBackupSettings_RestorableTimeTracking(t *testing.T) {
	orig := currentNamespace
	currentNamespace = func() (string, error) { return "everest-system", nil }
	t.Cleanup(func() { currentNamespace = orig })

	operator := func(image string) client.Object {
		d := rolledOutDeployment()
		d.Namespace = "everest-system"
		d.Spec.Template.Spec.Containers[0].Image = image
		return &d
	}
	newContext := func(t *testing.T, objs ...client.Object) *controller.Context {
		t.Helper()
		return newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), objs...)...)
	}

	t.Run("a new cluster tracks with a fixed operator", func(t *testing.T) {
		c := newContext(t, operator("percona/percona-postgresql-operator:3.1.2"))
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.TrackLatestRestorableTime)
		assert.True(t, *cluster.Spec.Backups.TrackLatestRestorableTime)
	})

	t.Run("tracking stays off with an operator that swallows archive-push failures", func(t *testing.T) {
		c := newContext(t, operator("percona/percona-postgresql-operator:3.1.1"))
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.TrackLatestRestorableTime)
		assert.False(t, *cluster.Spec.Backups.TrackLatestRestorableTime)
	})

	t.Run("tracking stays off when no operator is found", func(t *testing.T) {
		c := newContext(t)
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.TrackLatestRestorableTime)
		assert.False(t, *cluster.Spec.Backups.TrackLatestRestorableTime)
	})
}

// The issue's bar (#171): an Instance with a Succeeded backup whose WAL is
// archived, on a cluster that tracks the restorable time, reports an
// Available window on that storage.
func TestBackupStorageStatuses_ReportsWindowWhenTracked(t *testing.T) {
	t.Parallel()

	completed := metav1.NewTime(time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC))
	restorable := metav1.NewTime(completed.Add(30 * time.Minute))
	repo := "repo1"
	backup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-full", Namespace: repoTestNamespace},
		Spec:       pgv2.PerconaPGBackupSpec{PGCluster: "pg", RepoName: &repo},
		Status: pgv2.PerconaPGBackupStatus{
			State:                pgv2.BackupSucceeded,
			CompletedAt:          &completed,
			LatestRestorableTime: pgv2.PITRestoreDateTime{Time: &restorable},
		},
	}

	statuses := func(t *testing.T, track bool, backups ...client.Object) []oecorev1.InstanceBackupStorageStatus {
		t.Helper()
		in := backupInstance("aws")
		in.Spec.Backup.Storages[0].PITR = &oecorev1.InstanceBackupStoragePITR{Enabled: true}
		live := trackingCluster(track)
		live.Name, live.Namespace = "pg", repoTestNamespace
		live.Annotations = map[string]string{repoSlotMapAnnotation: `{"aws":0}`}
		c := newRepoTestContext(t, in, append([]client.Object{live}, backups...)...)

		got, err := (&Provider{}).BackupStorageStatuses(c)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.NotNil(t, got[0].PITR)
		return got
	}

	t.Run("available with a stamped backup", func(t *testing.T) {
		t.Parallel()
		got := statuses(t, true, backup.DeepCopy())

		assert.Equal(t, "aws", got[0].Name)
		assert.Equal(t, oecorev1.PITRStateAvailable, got[0].PITR.State)
		assert.Equal(t, pitrReasonWindowAvailable, got[0].PITR.Reason)
		assert.True(t, completed.Equal(got[0].PITR.EarliestRestorableTime), "earliest is the backup's completion")
		assert.True(t, restorable.Equal(got[0].PITR.LatestRestorableTime), "latest is the operator's restorable time")
	})

	t.Run("says tracking is off rather than late", func(t *testing.T) {
		t.Parallel()
		unstamped := backup.DeepCopy()
		unstamped.Status.LatestRestorableTime = pgv2.PITRestoreDateTime{}
		got := statuses(t, false, unstamped)

		assert.Equal(t, oecorev1.PITRStateUnavailable, got[0].PITR.State)
		assert.Equal(t, pitrReasonNotTracked, got[0].PITR.Reason)
	})
}
