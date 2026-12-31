package provider

import (
	"context"
	"testing"
	"time"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	apicommon "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	syncTestNamespace = "everest"
	syncTestInstance  = "pg1"
	syncTestStorage   = "minio"
	// syncTestFinalizer stands in for the finalizer the runtime puts on
	// every Backup, so a deleted Backup stays readable.
	syncTestFinalizer = "backup.openeverest.io/backup-cleanup"
)

// syncTestObjects returns an Instance and a ready PerconaPGCluster on which
// SyncBackup creates a PerconaPGBackup for a Backup that hasn't started.
func syncTestObjects() (*oecorev1.Instance, *pgv2.PerconaPGCluster) {
	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: syncTestInstance, Namespace: syncTestNamespace},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{{StorageRef: apicommon.ObjectRef{Name: syncTestStorage}}},
			},
		},
	}
	cluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:        syncTestInstance,
			Namespace:   syncTestNamespace,
			Annotations: map[string]string{repoSlotMapAnnotation: `{"minio":0}`},
		},
		Spec: pgv2.PerconaPGClusterSpec{
			Backups: pgv2.Backups{
				PGBackRest: pgv2.PGBackRestArchive{
					Repos: []upstreamv1beta1.PGBackRestRepo{{Name: "repo1"}},
				},
			},
		},
		Status: pgv2.PerconaPGClusterStatus{
			State: pgv2.AppStateReady,
			PGBackRest: &upstreamv1beta1.PGBackRestStatus{
				Repos: []upstreamv1beta1.RepoStatus{{Name: "repo1", StanzaCreated: true}},
			},
		},
	}
	return instance, cluster
}

func syncTestBackup(scheduleName string, status backupv1.BackupStatus) *backupv1.Backup {
	return &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "pg1-ondemand",
			Namespace:  syncTestNamespace,
			UID:        "backup-uid",
			Labels:     map[string]string{instanceNameLabelKey: syncTestInstance},
			Finalizers: []string{syncTestFinalizer},
		},
		Spec: backupv1.BackupSpec{
			Origin: backupv1.BackupOrigin{
				Type:        backupv1.BackupOriginTypeInstance,
				InstanceRef: &apicommon.ObjectRef{Name: syncTestInstance},
			},
			ClassRef:     apicommon.ObjectRef{Name: "pg"},
			StorageRef:   apicommon.ObjectRef{Name: syncTestStorage},
			ScheduleName: scheduleName,
		},
		Status: status,
	}
}

func syncTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))
	return scheme
}

// A finished Backup whose PerconaPGBackup is gone, e.g. because repo-wide
// retention expired its backup set, must never be taken again
// (provider-percona-postgresql#200).
func TestSyncBackup_StartedBackupWithoutPerconaPGBackup(t *testing.T) {
	t.Parallel()

	started := metav1.NewTime(time.Date(2026, 12, 31, 0, 43, 4, 0, time.UTC))
	completed := metav1.NewTime(time.Date(2026, 12, 31, 0, 43, 30, 0, time.UTC))
	opRef := &apicommon.TypedObjectRef{Group: pgv2.GroupVersion.Group, Kind: "PerconaPGBackup", Name: "pg1-ondemand"}

	tests := []struct {
		name         string
		scheduleName string
		status       backupv1.BackupStatus
		// wantDeleted: the Backup CR is deleted and SyncBackup asks to wait.
		wantDeleted bool
		wantState   backupv1.BackupState
		wantMessage string
	}{
		{
			name:        "succeeded backup is deleted, not taken again",
			status:      backupv1.BackupStatus{State: backupv1.BackupStateSucceeded, StartedAt: &started, CompletedAt: &completed, OperatorBackupRef: opRef, Message: "Backup completed"},
			wantDeleted: true,
		},
		{
			name:        "succeeded backup the runtime marked Error is deleted, not taken again",
			status:      backupv1.BackupStatus{State: backupv1.BackupStateError, StartedAt: &started, CompletedAt: &completed, OperatorBackupRef: opRef, Message: "conflict"},
			wantDeleted: true,
		},
		{
			name:         "succeeded scheduled backup is deleted, not sent back to Pending",
			scheduleName: "daily",
			status:       backupv1.BackupStatus{State: backupv1.BackupStateSucceeded, StartedAt: &started, CompletedAt: &completed, OperatorBackupRef: opRef},
			wantDeleted:  true,
		},
		{
			name:        "failed backup stays failed",
			status:      backupv1.BackupStatus{State: backupv1.BackupStateFailed, StartedAt: &started, OperatorBackupRef: opRef, Message: "pgbackrest: unable to connect"},
			wantState:   backupv1.BackupStateFailed,
			wantMessage: "pgbackrest: unable to connect",
		},
		{
			name:        "backup that failed before it ran stays failed",
			status:      backupv1.BackupStatus{State: backupv1.BackupStateFailed, OperatorBackupRef: opRef, Message: "spec.parameters: invalid"},
			wantState:   backupv1.BackupStateFailed,
			wantMessage: "spec.parameters: invalid",
		},
		{
			name:        "running backup fails",
			status:      backupv1.BackupStatus{State: backupv1.BackupStateRunning, StartedAt: &started, OperatorBackupRef: opRef},
			wantState:   backupv1.BackupStateFailed,
			wantMessage: `PerconaPGBackup "pg1-ondemand" was deleted before the backup completed`,
		},
		{
			name:        "started pending backup fails",
			status:      backupv1.BackupStatus{State: backupv1.BackupStatePending, StartedAt: &started, OperatorBackupRef: opRef},
			wantState:   backupv1.BackupStateFailed,
			wantMessage: `PerconaPGBackup "pg1-ondemand" was deleted before the backup completed`,
		},
		{
			name:         "started scheduled backup fails",
			scheduleName: "daily",
			status:       backupv1.BackupStatus{State: backupv1.BackupStateRunning, StartedAt: &started, OperatorBackupRef: opRef},
			wantState:    backupv1.BackupStateFailed,
			wantMessage:  `PerconaPGBackup "pg1-ondemand" was deleted before the backup completed`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			instance, cluster := syncTestObjects()
			backup := syncTestBackup(tt.scheduleName, tt.status)
			k8s := fake.NewClientBuilder().WithScheme(syncTestScheme(t)).WithObjects(instance, cluster, backup.DeepCopy()).Build()
			c := controller.NewContext(context.Background(), k8s, instance, "percona-postgresql")

			status, err := (&Provider{}).SyncBackup(c, backup)

			opBackups := &pgv2.PerconaPGBackupList{}
			require.NoError(t, k8s.List(context.Background(), opBackups))
			assert.Empty(t, opBackups.Items, "no PerconaPGBackup may be created for a Backup that started")

			stored := &backupv1.Backup{}
			require.NoError(t, k8s.Get(context.Background(), client.ObjectKeyFromObject(backup), stored))
			if tt.wantDeleted {
				require.Error(t, err)
				assert.True(t, controller.IsWaitError(err), "got %v", err)
				assert.False(t, stored.DeletionTimestamp.IsZero(), "the Backup must be deleted")
				return
			}
			require.NoError(t, err)
			assert.True(t, stored.DeletionTimestamp.IsZero(), "the Backup must be kept")
			assert.Equal(t, tt.wantState, status.State)
			assert.Equal(t, tt.wantMessage, status.Message)
			assert.Nil(t, status.CompletedAt)
		})
	}
}

// The other half of the guard: a Backup that hasn't started still gets its
// PerconaPGBackup, including one the runtime marked Error before that.
func TestSyncBackup_NotStartedBackupCreatesPerconaPGBackup(t *testing.T) {
	t.Parallel()

	for name, status := range map[string]backupv1.BackupStatus{
		"new":     {},
		"pending": {State: backupv1.BackupStatePending, Message: "Waiting for the cluster to finish initializing"},
		"error":   {State: backupv1.BackupStateError, Message: "create PerconaPGBackup: timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			instance, cluster := syncTestObjects()
			backup := syncTestBackup("", status)
			k8s := fake.NewClientBuilder().WithScheme(syncTestScheme(t)).WithObjects(instance, cluster, backup.DeepCopy()).Build()
			c := controller.NewContext(context.Background(), k8s, instance, "percona-postgresql")

			got, err := (&Provider{}).SyncBackup(c, backup)

			require.NoError(t, err)
			assert.Equal(t, backupv1.BackupStatePending, got.State)
			opBackup := &pgv2.PerconaPGBackup{}
			require.NoError(t, k8s.Get(context.Background(), client.ObjectKey{Namespace: syncTestNamespace, Name: backup.Name}, opBackup))
			assert.Equal(t, syncTestInstance, opBackup.Spec.PGCluster)
		})
	}
}

// A PerconaPGBackup the cache doesn't hold yet is not taken for gone: the
// Backup that created it moments ago keeps it.
func TestSyncBackup_StaleCacheKeepsBackup(t *testing.T) {
	t.Parallel()

	started := metav1.NewTime(time.Date(2026, 12, 31, 0, 43, 4, 0, time.UTC))
	instance, cluster := syncTestObjects()
	backup := syncTestBackup("", backupv1.BackupStatus{State: backupv1.BackupStatePending, StartedAt: &started})
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{Name: backup.Name, Namespace: syncTestNamespace},
		Spec:       pgv2.PerconaPGBackupSpec{PGCluster: syncTestInstance, RepoName: new("repo1")},
		Status:     pgv2.PerconaPGBackupStatus{State: pgv2.BackupRunning},
	}
	apiServer := fake.NewClientBuilder().WithScheme(syncTestScheme(t)).WithObjects(instance, cluster, backup.DeepCopy(), opBackup).Build()
	staleCache := interceptor.NewClient(apiServer, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*pgv2.PerconaPGBackup); ok {
				return apierrors.NewNotFound(pgv2.GroupVersion.WithResource("perconapgbackups").GroupResource(), key.Name)
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	c := controller.NewContext(context.Background(), staleCache, instance, "percona-postgresql")
	p := &Provider{}
	p.SetAPIReader(apiServer)

	got, err := p.SyncBackup(c, backup)

	require.NoError(t, err)
	assert.Equal(t, backupv1.BackupStateRunning, got.State)
	stored := &backupv1.Backup{}
	require.NoError(t, apiServer.Get(context.Background(), client.ObjectKeyFromObject(backup), stored))
	assert.True(t, stored.DeletionTimestamp.IsZero())
}

// A Backup created before its PerconaPGCluster waits instead of failing,
// since Failed is terminal.
func TestSyncBackup_WaitsForPerconaPGCluster(t *testing.T) {
	t.Parallel()

	instance, _ := syncTestObjects()
	backup := syncTestBackup("", backupv1.BackupStatus{})
	k8s := fake.NewClientBuilder().WithScheme(syncTestScheme(t)).WithObjects(instance, backup.DeepCopy()).Build()
	c := controller.NewContext(context.Background(), k8s, instance, "percona-postgresql")

	got, err := (&Provider{}).SyncBackup(c, backup)

	require.NoError(t, err)
	assert.Equal(t, backupv1.BackupStatePending, got.State)
	assert.Equal(t, `Waiting for PerconaPGCluster "pg1"`, got.Message)
}
