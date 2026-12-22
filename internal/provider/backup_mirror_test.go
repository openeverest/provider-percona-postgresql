package provider

import (
	"context"
	"strings"
	"testing"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	apicommon "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestMirrorScheduledBackup(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-0hc", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{{
					StorageRef: apicommon.ObjectRef{Name: "my-storage"},
					Schedules: []oecorev1.InstanceBackupSchedule{
						{Name: "nightly-full", Enabled: true, Cron: "0 2 * * *"}, // no Parameters -> type defaults to full
					},
				}},
			},
		},
	}

	pgCluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inst-0hc",
			Namespace: "default",
			Annotations: map[string]string{
				repoSlotMapAnnotation: `{"my-storage":0}`,
			},
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance, pgCluster).Build()

	repoName := "repo1"
	// This is how the PG operator actually creates scheduled backups:
	// - generateName is set (e.g. "inst-0hc-repo1-full-")
	// - pgv2.percona.com/pgbackrest-backup-job-type: manual
	// - no Backup CR owner reference
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:         "inst-0hc-repo1-full-p9dz9",
			GenerateName: "inst-0hc-repo1-full-",
			Namespace:    "default",
			UID:          "11111111-1111-1111-1111-111111111111",
			Annotations: map[string]string{
				annotationPGBackrestBackupJobType: "manual",
			},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "inst-0hc",
			RepoName:  &repoName,
		},
	}

	mirror, err := (&Provider{}).Mirror(context.Background(), k8sClient, opBackup)
	require.NoError(t, err)
	require.NotNil(t, mirror, "should create a Backup CR for scheduled backup")
	require.Equal(t, "nightly-full", mirror.Spec.ScheduleName,
		"schedule name should be the configured schedule's user-facing Name, resolved by matching its effective type")
	require.Equal(t, "my-storage", mirror.Spec.StorageRef.Name, "storage name should be resolved from slot map")
	require.Equal(t, backupv1.BackupOriginTypeInstance, mirror.Spec.Origin.Type)
	require.Equal(t, "inst-0hc", mirror.Spec.Origin.InstanceRef.Name)
	require.Equal(t, "pg", mirror.Spec.ClassRef.Name)
	require.Len(t, mirror.OwnerReferences, 1)
	owner := mirror.OwnerReferences[0]
	require.Equal(t, pgv2.GroupVersion.String(), owner.APIVersion)
	require.Equal(t, "PerconaPGBackup", owner.Kind)
	require.Equal(t, opBackup.Name, owner.Name)
	require.Equal(t, opBackup.UID, owner.UID)
	require.NotNil(t, mirror.Spec.Parameters, "mirrored backup should carry the pgBackRest type")
	require.JSONEq(t, `{"type":"full"}`, string(mirror.Spec.Parameters.Raw))
}

func TestScheduleNameForTypeSkipsDisabledSchedule(t *testing.T) {
	t.Parallel()

	backup := backupInstance("aws").Spec.Backup
	backup.Storages[0].Schedules = []oecorev1.InstanceBackupSchedule{
		{Name: "old-full", Enabled: false, Cron: "0 1 * * *"},
		{Name: "nightly", Enabled: true, Cron: "0 2 * * *"},
	}

	assert.Equal(t, "nightly", scheduleNameForType(backup, "aws", "full"))
}

func TestMirrorSkipsOnDemandBackup(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-pg", Namespace: "my-special-place"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				ClassRef: apicommon.ObjectRef{Name: "pg"},
			},
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

	isController := true
	repoName := "repo1"
	// On-demand backup: fixed Name, controller owner ref from Backup CR, no generateName.
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "manual-backup",
			Namespace: "my-special-place",
			Annotations: map[string]string{
				annotationPGBackrestBackupJobType: "manual",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: backupv1.GroupVersion.String(),
				Kind:       "Backup",
				Name:       "manual-backup",
				UID:        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
				Controller: &isController,
			}},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "inst-pg",
			RepoName:  &repoName,
		},
	}

	mirror, err := (&Provider{}).Mirror(context.Background(), k8sClient, opBackup)
	require.NoError(t, err)
	require.Nil(t, mirror, "should skip on-demand backups owned by a Backup CR")
}

func TestMirrorSkipsReplicaCreateBackup(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-pg", Namespace: "my-special-place"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup:      &oecorev1.InstanceBackupSpec{ClassRef: apicommon.ObjectRef{Name: "pg"}},
		},
	}

	pgCluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inst-pg",
			Namespace: "my-special-place",
			Annotations: map[string]string{
				repoSlotMapAnnotation: `{"my-storage":0}`,
			},
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance, pgCluster).Build()

	repoName := "repo1"
	// Replica-create backup: has generateName but job-type is "replica-create".
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:         "inst-pg-backup-b4wc-4m29s",
			GenerateName: "inst-pg-backup-b4wc-",
			Namespace:    "my-special-place",
			Annotations: map[string]string{
				annotationPGBackrestBackupJobType: "replica-create",
			},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "inst-pg",
			RepoName:  &repoName,
		},
	}

	mirror, err := (&Provider{}).Mirror(context.Background(), k8sClient, opBackup)
	require.NoError(t, err)
	require.Nil(t, mirror, "should skip replica-create backups")
}

func TestMirrorSkipsWhenNoSlotMap(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-pg", Namespace: "my-special-place"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup:      &oecorev1.InstanceBackupSpec{ClassRef: apicommon.ObjectRef{Name: "pg"}},
		},
	}

	// PerconaPGCluster exists but has no slot map annotation.
	pgCluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inst-pg",
			Namespace: "my-special-place",
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance, pgCluster).Build()

	repoName := "repo1"
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:         "inst-pg-repo1-full-xxxxx",
			GenerateName: "inst-pg-repo1-full-",
			Namespace:    "my-special-place",
			Annotations: map[string]string{
				annotationPGBackrestBackupJobType: "manual",
			},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "inst-pg",
			RepoName:  &repoName,
		},
	}

	mirror, err := (&Provider{}).Mirror(context.Background(), k8sClient, opBackup)
	require.NoError(t, err)
	require.Nil(t, mirror, "should skip mirroring when slot map cannot resolve repo to storage name")
}

// TestMirrorScheduledBackupIncremental verifies that Mirror correctly derives
// the schedule name for different backup types (incr, diff).
func TestMirrorScheduledBackupIncremental(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-0hc", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{{
					StorageRef: apicommon.ObjectRef{Name: "bucket-2"},
					Schedules: []oecorev1.InstanceBackupSchedule{
						{Name: "hourly-incr", Enabled: true, Cron: "0 * * * *", Parameters: raw(`{"type":"incr"}`)},
					},
				}},
			},
		},
	}

	pgCluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inst-0hc",
			Namespace: "default",
			Annotations: map[string]string{
				repoSlotMapAnnotation: `{"bucket-1":0,"bucket-2":1}`,
			},
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance, pgCluster).Build()

	repoName := "repo2"
	opBackup := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:         "inst-0hc-repo2-incr-abc12",
			GenerateName: "inst-0hc-repo2-incr-",
			Namespace:    "default",
			UID:          "22222222-2222-2222-2222-222222222222",
			Annotations: map[string]string{
				annotationPGBackrestBackupJobType: "manual",
			},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "inst-0hc",
			RepoName:  &repoName,
		},
	}

	mirror, err := (&Provider{}).Mirror(context.Background(), k8sClient, opBackup)
	require.NoError(t, err)
	require.NotNil(t, mirror, "should create a Backup CR for scheduled incremental backup")
	require.Equal(t, "hourly-incr", mirror.Spec.ScheduleName, "schedule name should be the matching schedule's Name")
	require.Equal(t, "bucket-2", mirror.Spec.StorageRef.Name, "storage name should be resolved from slot map for repo2")
	require.NotNil(t, mirror.Spec.Parameters, "mirrored backup should carry the pgBackRest type")
	require.JSONEq(t, `{"type":"incr"}`, string(mirror.Spec.Parameters.Raw))
}

func TestDeriveBackupType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		backupName  string
		clusterName string
		repoName    string
		want        string
	}{
		{
			name:        "full backup",
			backupName:  "inst-0hc-repo1-full-p9dz9",
			clusterName: "inst-0hc",
			repoName:    "repo1",
			want:        "full",
		},
		{
			name:        "incremental backup",
			backupName:  "inst-0hc-repo1-incr-abc12",
			clusterName: "inst-0hc",
			repoName:    "repo1",
			want:        "incr",
		},
		{
			name:        "differential backup",
			backupName:  "inst-0hc-repo2-diff-xyz99",
			clusterName: "inst-0hc",
			repoName:    "repo2",
			want:        "diff",
		},
		{
			name:        "no matching prefix",
			backupName:  "other-backup-name",
			clusterName: "inst-0hc",
			repoName:    "repo1",
			want:        "other-backup-name",
		},
		{
			name:        "generated name with extra suffix",
			backupName:  "inst-0hc-repo1-full-abcde-12345",
			clusterName: "inst-0hc",
			repoName:    "repo1",
			want:        "full",
		},
		{
			name:        "cronjob job name with timestamp suffix",
			backupName:  "inst-0hc-repo1-full-28472348-p9dz9",
			clusterName: "inst-0hc",
			repoName:    "repo1",
			want:        "full",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := deriveBackupType(tt.backupName, tt.clusterName, tt.repoName)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

func TestApplyRetentionConfig(t *testing.T) {
	t.Parallel()

	count := func(n int32) *oecorev1.BackupScheduleRetention {
		return &oecorev1.BackupScheduleRetention{Type: oecorev1.BackupScheduleRetentionTypeCount, Count: &n}
	}
	window := func(d string) *oecorev1.BackupScheduleRetention {
		return &oecorev1.BackupScheduleRetention{Type: oecorev1.BackupScheduleRetentionTypeTime, Duration: d}
	}

	tests := []struct {
		name      string
		repoName  string
		schedules []oecorev1.InstanceBackupSchedule
		wantKeys  map[string]string
		wantErr   string
	}{
		{
			name:     "full backup with retention",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "nightly", Enabled: true, Cron: "0 2 * * *", Retention: count(3)},
			},
			wantKeys: map[string]string{
				"repo1-retention-full":      "3",
				"repo1-retention-full-type": "count",
			},
		},
		{
			name:     "differential backup with retention",
			repoName: "repo2",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "weekly-diff", Enabled: true, Cron: "0 3 * * *", Retention: count(5), Parameters: raw(`{"type":"diff"}`)},
			},
			wantKeys: map[string]string{
				"repo2-retention-diff": "5",
			},
		},
		{
			name:     "unset retention means no config",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "full", Enabled: true, Cron: "0 2 * * *"},
			},
			wantKeys: map[string]string{},
		},
		{
			name:     "disabled schedule skipped",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "full", Enabled: false, Cron: "0 2 * * *", Retention: count(3)},
			},
			wantKeys: map[string]string{},
		},
		{
			name:     "no parameters set defaults to full retention",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "nightly", Enabled: true, Cron: "0 2 * * *", Retention: count(1)},
			},
			wantKeys: map[string]string{
				"repo1-retention-full":      "1",
				"repo1-retention-full-type": "count",
			},
		},
		{
			name:     "time retention in days",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "full", Enabled: true, Cron: "0 2 * * *", Retention: window("30d")},
			},
			wantKeys: map[string]string{
				"repo1-retention-full":      "30",
				"repo1-retention-full-type": "time",
			},
		},
		{
			name:     "time retention in weeks converts to days",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "hourly-incr", Enabled: true, Cron: "0 * * * *", Retention: window("4w"), Parameters: raw(`{"type":"incr"}`)},
			},
			wantKeys: map[string]string{
				"repo1-retention-full":      "28",
				"repo1-retention-full-type": "time",
			},
		},
		{
			name:     "time retention in months never undershoots a calendar month",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "nightly", Enabled: true, Cron: "0 2 * * *", Retention: window("2m")},
			},
			wantKeys: map[string]string{
				"repo1-retention-full":      "62",
				"repo1-retention-full-type": "time",
			},
		},
		{
			name:     "time retention on a differential schedule is rejected",
			repoName: "repo1",
			schedules: []oecorev1.InstanceBackupSchedule{
				{Name: "nightly-diff", Enabled: true, Cron: "0 3 * * *", Retention: window("7d"), Parameters: raw(`{"type":"diff"}`)},
			},
			wantErr: `schedule "nightly-diff": pgBackRest only supports count retention for differential backups`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			globalConfig := make(map[string]string)
			err := applyRetentionConfig(globalConfig, tt.repoName, tt.schedules)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantKeys, globalConfig)
		})
	}
}

// TestBuildPGBackRestSchedules demonstrates how multiple enabled schedules on
// one storage combine into a single pgBackRest PGBackRestBackupSchedules:
// each schedule's effective type (Parameters.type, default full) fills its
// own slot independently of its Name, so one storage can run full,
// differential and incremental backups on three unrelated crons at once. A
// disabled schedule never fills a slot, even if it would otherwise match one.
func TestBuildPGBackRestSchedules(t *testing.T) {
	t.Parallel()

	got, err := buildPGBackRestSchedules([]oecorev1.InstanceBackupSchedule{
		{Name: "nightly", Enabled: true, Cron: "0 1 * * *"}, // no Parameters -> type defaults to full
		{Name: "weekday-diff", Enabled: true, Cron: "0 1 * * 1", Parameters: raw(`{"type":"diff"}`)},
		{Name: "weekday-incr", Enabled: true, Cron: "0 1 * * 2", Parameters: raw(`{"type":"incr"}`)},
		{Name: "disabled-diff", Enabled: false, Cron: "0 2 * * 3", Parameters: raw(`{"type":"diff"}`)},
	})

	require.NoError(t, err)
	full, diff, incr := "0 1 * * *", "0 1 * * 1", "0 1 * * 2"
	assert.Equal(t, &upstreamv1beta1.PGBackRestBackupSchedules{
		Full:         &full,
		Differential: &diff,
		Incremental:  &incr,
	}, got, "a disabled schedule must not fill its type's slot")
}

// TestBuildPGBackRestSchedules_InvalidParametersError verifies that an
// unparsable schedule Parameters payload surfaces as an error instead of
// silently defaulting, matching the admission-time check in validate.go.
func TestBuildPGBackRestSchedules_InvalidParametersError(t *testing.T) {
	t.Parallel()

	_, err := buildPGBackRestSchedules([]oecorev1.InstanceBackupSchedule{
		{Name: "backup-g9y", Enabled: true, Cron: "0 1 * * *", Parameters: raw(`{"type":"weekly"}`)},
	})

	require.ErrorContains(t, err, `schedule "backup-g9y"`)
	require.ErrorContains(t, err, `unsupported backup type "weekly"`)
}

func TestReconcileRepoSlotMap_NewStorages(t *testing.T) {
	t.Parallel()

	storages := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-b"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
	}

	result := reconcileRepoSlotMap(nil, storages)

	assert.Equal(t, 0, result["storage-a"])
	assert.Equal(t, 1, result["storage-b"])
	assert.Equal(t, 2, result["storage-c"])
}

func TestReconcileRepoSlotMap_RemoveMiddleStorageKeepsSlots(t *testing.T) {
	t.Parallel()

	// Simulate: originally had [a=0, b=1, c=2], now remove b.
	existing := repoSlotMap{"storage-a": 0, "storage-b": 1, "storage-c": 2}
	storages := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
	}

	result := reconcileRepoSlotMap(existing, storages)

	// a and c must keep their original slots; b's slot (1) is now free.
	assert.Equal(t, 0, result["storage-a"])
	assert.Equal(t, 2, result["storage-c"])
	_, hasBSlot := result["storage-b"]
	assert.False(t, hasBSlot)
}

func TestReconcileRepoSlotMap_AddStorageUsesFreedSlot(t *testing.T) {
	t.Parallel()

	// After removing b (slot 1), add d — it should get slot 1 (lowest free).
	existing := repoSlotMap{"storage-a": 0, "storage-c": 2}
	storages := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-d"}},
	}

	result := reconcileRepoSlotMap(existing, storages)

	assert.Equal(t, 0, result["storage-a"])
	assert.Equal(t, 2, result["storage-c"])
	assert.Equal(t, 1, result["storage-d"]) // takes freed slot
}

func TestReconcileRepoSlotMap_MaxSlotsRespected(t *testing.T) {
	t.Parallel()

	storages := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "s1"}},
		{StorageRef: apicommon.ObjectRef{Name: "s2"}},
		{StorageRef: apicommon.ObjectRef{Name: "s3"}},
		{StorageRef: apicommon.ObjectRef{Name: "s4"}},
		{StorageRef: apicommon.ObjectRef{Name: "s5"}}, // exceeds max — should not get a slot
	}

	result := reconcileRepoSlotMap(nil, storages)

	assert.Equal(t, 0, result["s1"])
	assert.Equal(t, 1, result["s2"])
	assert.Equal(t, 2, result["s3"])
	assert.Equal(t, 3, result["s4"])
	_, has5 := result["s5"]
	assert.False(t, has5)
}

func TestLoadSaveRepoSlotMap(t *testing.T) {
	t.Parallel()

	pgCluster := &pgv2.PerconaPGCluster{}
	m := repoSlotMap{"alpha": 0, "beta": 2}

	saveRepoSlotMap(pgCluster, m)
	loaded := loadRepoSlotMap(pgCluster)

	assert.Equal(t, m, loaded)
}

// TestReconcileRepoSlotMap_FullLifecycle simulates the real-world scenario of:
// 1. Creating an instance with 3 storages → they get repo1, repo2, repo3.
// 2. Removing the middle storage (storage-b) → storage-a stays repo1, storage-c stays repo3.
// 3. Adding a replacement storage (storage-d) → it gets repo2 (the freed slot).
//
// This proves that existing storages never shift slots, which prevents pgBackRest
// from losing track of existing backups at their original repo paths.
func TestReconcileRepoSlotMap_FullLifecycle(t *testing.T) {
	t.Parallel()

	pgCluster := &pgv2.PerconaPGCluster{}

	// Step 1: Initial creation with 3 storages.
	storagesV1 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-b"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
	}
	slotMap := reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV1)
	saveRepoSlotMap(pgCluster, slotMap)

	assert.Equal(t, 0, slotMap["storage-a"], "storage-a should be repo1 (slot 0)")
	assert.Equal(t, 1, slotMap["storage-b"], "storage-b should be repo2 (slot 1)")
	assert.Equal(t, 2, slotMap["storage-c"], "storage-c should be repo3 (slot 2)")

	// Verify repo names.
	assert.Equal(t, "repo1", pgBackRestRepoName(slotMap["storage-a"]))
	assert.Equal(t, "repo2", pgBackRestRepoName(slotMap["storage-b"]))
	assert.Equal(t, "repo3", pgBackRestRepoName(slotMap["storage-c"]))

	// Step 2: Remove storage-b. Remaining: [storage-a, storage-c].
	storagesV2 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
	}
	slotMap = reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV2)
	saveRepoSlotMap(pgCluster, slotMap)

	// storage-a and storage-c MUST keep their original slots.
	assert.Equal(t, 0, slotMap["storage-a"], "storage-a must remain at repo1 after removal")
	assert.Equal(t, 2, slotMap["storage-c"], "storage-c must remain at repo3 after removal — NOT shift to repo2")
	// storage-b is gone.
	_, hasB := slotMap["storage-b"]
	assert.False(t, hasB, "storage-b should be evicted from the slot map")

	// Step 3: Add storage-d as a replacement. It should get the freed slot 1 (repo2).
	storagesV3 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "storage-a"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-c"}},
		{StorageRef: apicommon.ObjectRef{Name: "storage-d"}},
	}
	slotMap = reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV3)
	saveRepoSlotMap(pgCluster, slotMap)

	assert.Equal(t, 0, slotMap["storage-a"], "storage-a still repo1")
	assert.Equal(t, 2, slotMap["storage-c"], "storage-c still repo3")
	assert.Equal(t, 1, slotMap["storage-d"], "storage-d should take the freed repo2 slot")

	assert.Equal(t, "repo1", pgBackRestRepoName(slotMap["storage-a"]))
	assert.Equal(t, "repo2", pgBackRestRepoName(slotMap["storage-d"]))
	assert.Equal(t, "repo3", pgBackRestRepoName(slotMap["storage-c"]))
}

// TestReconcileRepoSlotMap_CannotExceedFourStorages demonstrates that pgBackRest
// only supports repo1..repo4, so a 5th storage will not get a slot assigned.
// The only way to add a new storage when all 4 slots are occupied is to first
// remove an existing one to free up a slot.
func TestReconcileRepoSlotMap_CannotExceedFourStorages(t *testing.T) {
	t.Parallel()

	pgCluster := &pgv2.PerconaPGCluster{}

	// Step 1: Fill all 4 slots.
	storagesV1 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "us-east"}},
		{StorageRef: apicommon.ObjectRef{Name: "us-west"}},
		{StorageRef: apicommon.ObjectRef{Name: "eu-central"}},
		{StorageRef: apicommon.ObjectRef{Name: "ap-south"}},
	}
	slotMap := reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV1)
	saveRepoSlotMap(pgCluster, slotMap)

	assert.Len(t, slotMap, 4, "all 4 slots should be occupied")
	assert.Equal(t, "repo1", pgBackRestRepoName(slotMap["us-east"]))
	assert.Equal(t, "repo2", pgBackRestRepoName(slotMap["us-west"]))
	assert.Equal(t, "repo3", pgBackRestRepoName(slotMap["eu-central"]))
	assert.Equal(t, "repo4", pgBackRestRepoName(slotMap["ap-south"]))

	// Step 2: Try to add a 5th storage without removing any — it won't get a slot.
	storagesV2 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "us-east"}},
		{StorageRef: apicommon.ObjectRef{Name: "us-west"}},
		{StorageRef: apicommon.ObjectRef{Name: "eu-central"}},
		{StorageRef: apicommon.ObjectRef{Name: "ap-south"}},
		{StorageRef: apicommon.ObjectRef{Name: "af-north"}}, // 5th storage — no free slot available
	}
	slotMap = reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV2)
	saveRepoSlotMap(pgCluster, slotMap)

	// The first 4 keep their slots.
	assert.Equal(t, 0, slotMap["us-east"])
	assert.Equal(t, 1, slotMap["us-west"])
	assert.Equal(t, 2, slotMap["eu-central"])
	assert.Equal(t, 3, slotMap["ap-south"])
	// The 5th storage has no slot — it's simply not in the map.
	_, has5th := slotMap["af-north"]
	assert.False(t, has5th, "5th storage must not get a slot — pgBackRest only supports repo1..repo4")

	// Step 3: Remove one storage to free a slot, then the 5th can be added.
	storagesV3 := []oecorev1.InstanceBackupStorage{
		{StorageRef: apicommon.ObjectRef{Name: "us-east"}},
		// us-west removed — frees repo2
		{StorageRef: apicommon.ObjectRef{Name: "eu-central"}},
		{StorageRef: apicommon.ObjectRef{Name: "ap-south"}},
		{StorageRef: apicommon.ObjectRef{Name: "af-north"}}, // now there's a free slot
	}
	slotMap = reconcileRepoSlotMap(loadRepoSlotMap(pgCluster), storagesV3)
	saveRepoSlotMap(pgCluster, slotMap)

	assert.Len(t, slotMap, 4, "all 4 slots occupied again")
	assert.Equal(t, 0, slotMap["us-east"], "us-east stays repo1")
	assert.Equal(t, 2, slotMap["eu-central"], "eu-central stays repo3")
	assert.Equal(t, 3, slotMap["ap-south"], "ap-south stays repo4")
	assert.Equal(t, 1, slotMap["af-north"], "af-north gets the freed repo2 slot")
}

// TestPruneUnreferencedStorages_RemovesOrphanedStorage demonstrates that a
// storage with no schedules and no Backup CRs referencing it gets automatically
// removed from the Instance spec, freeing the repo slot for reuse.
func TestPruneUnreferencedStorages_RemovesOrphanedStorage(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{
						StorageRef: apicommon.ObjectRef{Name: "active-storage"},
						Schedules: []oecorev1.InstanceBackupSchedule{
							{Name: "nightly", Enabled: true, Cron: "0 2 * * *"},
						},
					},
					{
						StorageRef: apicommon.ObjectRef{Name: "referenced-storage"},
						// No schedules, but has a Backup CR referencing it.
					},
					{
						StorageRef: apicommon.ObjectRef{Name: "orphaned-storage"},
						// No schedules, no backups — should be pruned.
					},
				},
			},
		},
	}

	// A backup referencing "referenced-storage".
	backup := &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-1", Namespace: "default"},
		Spec: backupv1.BackupSpec{
			Origin: backupv1.BackupOrigin{
				Type:        backupv1.BackupOriginTypeInstance,
				InstanceRef: &apicommon.ObjectRef{Name: "my-pg"},
			},
			ClassRef:   apicommon.ObjectRef{Name: "pg"},
			StorageRef: apicommon.ObjectRef{Name: "referenced-storage"},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance, backup).
		WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
			return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
		}).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	pruned, err := pruneUnreferencedStorages(c)
	require.NoError(t, err)
	assert.True(t, pruned, "should have pruned orphaned storage")

	// Verify the instance now only has the active and referenced storages.
	assert.Len(t, c.Instance().Spec.Backup.Storages, 2)
	storageNames := make([]string, len(c.Instance().Spec.Backup.Storages))
	for i, s := range c.Instance().Spec.Backup.Storages {
		storageNames[i] = s.StorageRef.Name
	}
	assert.Contains(t, storageNames, "active-storage")
	assert.Contains(t, storageNames, "referenced-storage")
	assert.NotContains(t, storageNames, "orphaned-storage")
}

// TestPruneUnreferencedStorages_NoPruneWhenAllReferenced verifies no changes
// happen when all storages are actively referenced.
func TestPruneUnreferencedStorages_NoPruneWhenAllReferenced(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{
						StorageRef: apicommon.ObjectRef{Name: "storage-with-schedule"},
						Schedules: []oecorev1.InstanceBackupSchedule{
							{Name: "daily", Enabled: true, Cron: "0 0 * * *"},
						},
					},
					{
						StorageRef: apicommon.ObjectRef{Name: "storage-with-backup"},
					},
				},
			},
		},
	}

	backup := &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-1", Namespace: "default"},
		Spec: backupv1.BackupSpec{
			Origin: backupv1.BackupOrigin{
				Type:        backupv1.BackupOriginTypeInstance,
				InstanceRef: &apicommon.ObjectRef{Name: "my-pg"},
			},
			ClassRef:   apicommon.ObjectRef{Name: "pg"},
			StorageRef: apicommon.ObjectRef{Name: "storage-with-backup"},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance, backup).
		WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
			return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
		}).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	pruned, err := pruneUnreferencedStorages(c)
	require.NoError(t, err)
	assert.False(t, pruned, "nothing should be pruned when all storages are referenced")
	assert.Len(t, c.Instance().Spec.Backup.Storages, 2)
}

func TestPruneUnreferencedStorages_PITR(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	for _, tt := range []struct {
		name         string
		enabled      bool
		deleteBackup bool
	}{
		{name: "first sync", enabled: true},
		{name: "last backup deleted", enabled: true, deleteBackup: true},
		{name: "PITR disabled", enabled: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			in := backupInstance("aws")
			in.Spec.Backup.Storages[0].PITR = &oecorev1.InstanceBackupStoragePITR{Enabled: tt.enabled}
			original := in.Spec.Backup.DeepCopy()
			k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(in).
				WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
					return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
				}).Build()
			c := controller.NewContext(t.Context(), k8s, in, common.ProviderName)

			if tt.deleteBackup {
				backup := &backupv1.Backup{
					ObjectMeta: metav1.ObjectMeta{Name: "backup-1", Namespace: in.Namespace},
					Spec: backupv1.BackupSpec{
						Origin: backupv1.BackupOrigin{
							Type:        backupv1.BackupOriginTypeInstance,
							InstanceRef: &apicommon.ObjectRef{Name: in.Name},
						},
						ClassRef:   in.Spec.Backup.ClassRef,
						StorageRef: in.Spec.Backup.Storages[0].StorageRef,
					},
				}
				require.NoError(t, k8s.Create(t.Context(), backup))
				pruned, err := pruneUnreferencedStorages(c)
				require.NoError(t, err)
				require.False(t, pruned)
				require.NoError(t, k8s.Delete(t.Context(), backup))
			}

			pruned, err := pruneUnreferencedStorages(c)
			require.NoError(t, err)
			if tt.enabled {
				assert.False(t, pruned)
				assert.Equal(t, original, in.Spec.Backup)
			} else {
				assert.True(t, pruned)
				assert.Empty(t, in.Spec.Backup.Storages)
				assert.False(t, in.Spec.Backup.Enabled)
			}
		})
	}
}

// TestPruneUnreferencedStorages_KeepsPointInTimeDataSourceStorage is a
// regression test: a brand-new Instance seeded via spec.dataSource.pointInTime
// registers the source storage with no schedule and no Backup CR of its own
// yet, since none has been created for this Instance. Pruning it would both
// abort the in-progress seeding restore and make the Instance's own spec
// invalid, since spec.dataSource requires at least one matching storage.
func TestPruneUnreferencedStorages_KeepsPointInTimeDataSourceStorage(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-clone", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			DataSource: &backupv1.DataSource{
				Type: backupv1.DataSourceTypePointInTime,
				PointInTime: &backupv1.DataSourcePointInTime{
					Source: backupv1.StreamSource{
						InstanceRef: &apicommon.ObjectRef{Name: "pg-src"},
						StorageRef:  apicommon.ObjectRef{Name: "shared-storage"},
					},
					RecoveryTarget: backupv1.RecoveryTargetLatest,
				},
			},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{
						// No schedules, no Backup CR yet — only protected by
						// being the storage spec.dataSource reads from.
						StorageRef: apicommon.ObjectRef{Name: "shared-storage"},
					},
				},
			},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance).
		WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
			return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
		}).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	pruned, err := pruneUnreferencedStorages(c)
	require.NoError(t, err)
	assert.False(t, pruned, "the data source storage must not be pruned")
	require.Len(t, c.Instance().Spec.Backup.Storages, 1)
	assert.Equal(t, "shared-storage", c.Instance().Spec.Backup.Storages[0].StorageRef.Name)
	assert.True(t, c.Instance().Spec.Backup.Enabled, "backup must stay enabled while spec.dataSource is set")
}

// TestPruneUnreferencedStorages_KeepsBackupDataSourceStorage is the same
// regression as above for spec.dataSource.type=Backup: the storage used by
// the source Backup must be kept even before any Backup CR of this Instance
// exists.
func TestPruneUnreferencedStorages_KeepsBackupDataSourceStorage(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-clone", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			DataSource: &backupv1.DataSource{
				Type:   backupv1.DataSourceTypeBackup,
				Backup: &backupv1.DataSourceBackup{BackupRef: apicommon.ObjectRef{Name: "src-backup"}},
			},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{StorageRef: apicommon.ObjectRef{Name: "shared-storage"}},
				},
			},
		},
	}

	// The source Backup, belonging to a different Instance, pinned to the
	// same storage the clone registers.
	srcBackup := &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "src-backup", Namespace: "default"},
		Spec: backupv1.BackupSpec{
			Origin: backupv1.BackupOrigin{
				Type:        backupv1.BackupOriginTypeInstance,
				InstanceRef: &apicommon.ObjectRef{Name: "pg-src"},
			},
			ClassRef:   apicommon.ObjectRef{Name: "pg"},
			StorageRef: apicommon.ObjectRef{Name: "shared-storage"},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance, srcBackup).
		WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
			return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
		}).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	pruned, err := pruneUnreferencedStorages(c)
	require.NoError(t, err)
	assert.False(t, pruned, "the data source storage must not be pruned")
	require.Len(t, c.Instance().Spec.Backup.Storages, 1)
	assert.Equal(t, "shared-storage", c.Instance().Spec.Backup.Storages[0].StorageRef.Name)
}

// TestPruneUnreferencedStorages_WaitsWhenBackupDataSourceNotFoundYet verifies
// that pruning is skipped entirely (rather than erroring or pruning
// aggressively) when the source Backup referenced by spec.dataSource cannot
// be resolved yet.
func TestPruneUnreferencedStorages_WaitsWhenBackupDataSourceNotFoundYet(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-clone", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			DataSource: &backupv1.DataSource{
				Type:   backupv1.DataSourceTypeBackup,
				Backup: &backupv1.DataSourceBackup{BackupRef: apicommon.ObjectRef{Name: "missing-backup"}},
			},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{StorageRef: apicommon.ObjectRef{Name: "shared-storage"}},
				},
			},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance).
		WithIndex(&backupv1.Backup{}, controller.IndexBackupInstanceName, func(obj client.Object) []string {
			return []string{obj.(*backupv1.Backup).Spec.Origin.InstanceRef.Name}
		}).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	pruned, err := pruneUnreferencedStorages(c)
	require.NoError(t, err)
	assert.False(t, pruned)
	assert.Len(t, c.Instance().Spec.Backup.Storages, 1, "storage must be left untouched while the source cannot be resolved")
}

// TestAutoRegisterStorage_RegistersNewStorage demonstrates that when a Backup CR
// references a storage not yet on the Instance, the provider automatically adds
// it if a BackupStorage resource with that name exists.
func TestAutoRegisterStorage_RegistersNewStorage(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{
						StorageRef: apicommon.ObjectRef{Name: "existing-storage"},
					},
				},
			},
		},
	}

	// A BackupStorage resource exists for the new storage name.
	backupStorage := &backupv1.BackupStorage{
		ObjectMeta: metav1.ObjectMeta{Name: "new-storage", Namespace: "default"},
		Spec: backupv1.BackupStorageSpec{
			BackupStorageClassRef: apicommon.ObjectRef{Name: "s3"},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance, backupStorage).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	// Auto-register should succeed.
	registered, err := autoRegisterStorage(c, "new-storage")
	require.NoError(t, err)
	assert.True(t, registered)

	// Instance should now have 2 storages.
	assert.Len(t, c.Instance().Spec.Backup.Storages, 2)
	assert.Equal(t, "existing-storage", c.Instance().Spec.Backup.Storages[0].StorageRef.Name)
	assert.Equal(t, "new-storage", c.Instance().Spec.Backup.Storages[1].StorageRef.Name)
	assert.Equal(t, "new-storage", c.Instance().Spec.Backup.Storages[1].StorageRef.Name)
}

// TestAutoRegisterStorage_SkipsWhenBackupStorageNotFound verifies that
// auto-registration does nothing when no BackupStorage resource exists.
func TestAutoRegisterStorage_SkipsWhenBackupStorageNotFound(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{
						StorageRef: apicommon.ObjectRef{Name: "existing-storage"},
					},
				},
			},
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	// No BackupStorage named "nonexistent" → should return false without error.
	registered, err := autoRegisterStorage(c, "nonexistent")
	require.NoError(t, err)
	assert.False(t, registered)
	assert.Len(t, c.Instance().Spec.Backup.Storages, 1)
}

// TestAutoRegisterStorage_RespectsMaxRepos verifies that auto-registration
// won't exceed the 4-repo limit.
func TestAutoRegisterStorage_RespectsMaxRepos(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	require.NoError(t, oecorev1.AddToScheme(scheme))
	require.NoError(t, backupv1.AddToScheme(scheme))

	instance := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "my-pg", Namespace: "default"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: "percona-postgresql"},
			Backup: &oecorev1.InstanceBackupSpec{
				Enabled:  true,
				ClassRef: apicommon.ObjectRef{Name: "pg"},
				Storages: []oecorev1.InstanceBackupStorage{
					{StorageRef: apicommon.ObjectRef{Name: "s1"}},
					{StorageRef: apicommon.ObjectRef{Name: "s2"}},
					{StorageRef: apicommon.ObjectRef{Name: "s3"}},
					{StorageRef: apicommon.ObjectRef{Name: "s4"}},
				},
			},
		},
	}

	backupStorage := &backupv1.BackupStorage{
		ObjectMeta: metav1.ObjectMeta{Name: "s5", Namespace: "default"},
		Spec:       backupv1.BackupStorageSpec{BackupStorageClassRef: apicommon.ObjectRef{Name: "s3"}},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(instance, backupStorage).
		Build()

	c := controller.NewContext(context.Background(), k8sClient, instance, "percona-postgresql")

	// All 4 slots full — should return an error.
	registered, err := autoRegisterStorage(c, "s5")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maximum number of backup repositories")
	assert.False(t, registered)
	assert.Len(t, c.Instance().Spec.Backup.Storages, 4)
}

const (
	repoTestNamespace = "everest"

	repoTestClassUID        = "pg-class-uid"
	repoTestStorageClassUID = "s3-uid"
)

// s3Storage returns an Accepted s3 BackupStorage named name, which core has
// judged Compatible with the pg BackupClass, keeping its backups under the
// prefix team-a of the bucket backups, and its credentials Secret.
func s3Storage(name, parameters string, tls *apicommon.TLSConfig) []client.Object {
	return []client.Object{
		&backupv1.BackupStorage{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: repoTestNamespace, Generation: 1},
			Spec: backupv1.BackupStorageSpec{
				BackupStorageClassRef: apicommon.ObjectRef{Name: s3.ClassName},
				Location:              backupv1.BackupStorageLocation{ObjectStore: &backupv1.ObjectStoreLocation{Bucket: "backups", Prefix: "team-a"}},
				Parameters:            &runtime.RawExtension{Raw: []byte(parameters)},
				Authentication: apicommon.Authentication{
					Mode:                 s3.AuthModeAccessKey,
					CredentialsSecretRef: &apicommon.SecretRef{Name: name + "-creds"},
				},
				TLS: tls,
			},
			Status: backupv1.BackupStorageStatus{
				Conditions: []metav1.Condition{{
					Type: backupv1.BackupStorageConditionAccepted, Status: metav1.ConditionTrue,
					Reason: backupv1.ReasonAccepted, ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
				}},
				BackupClasses: []backupv1.BackupClassVerdict{{
					Name:          "pg",
					Compatibility: apicommon.CompatibilityCompatible,
					Observed: backupv1.BackupClassVerdictInputs{
						StorageGeneration:      1,
						ClassUID:               repoTestClassUID,
						ClassGeneration:        1,
						StorageClassUID:        repoTestStorageClassUID,
						StorageClassGeneration: 1,
					},
				}},
			},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-creds", Namespace: repoTestNamespace},
			Data: map[string][]byte{
				s3.KeyAWSAccessKeyID:     []byte("key"),
				s3.KeyAWSSecretAccessKey: []byte("secret"),
			},
		},
	}
}

// backupInstance returns the Instance pg with backups enabled on one entry per
// storage name.
func backupInstance(storages ...string) *oecorev1.Instance {
	in := &oecorev1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace, UID: "pg-uid"},
		Spec: oecorev1.InstanceSpec{
			ProviderRef: apicommon.ObjectRef{Name: common.ProviderName},
			Backup:      &oecorev1.InstanceBackupSpec{Enabled: true, ClassRef: apicommon.ObjectRef{Name: "pg"}},
		},
	}
	for _, s := range storages {
		in.Spec.Backup.Storages = append(in.Spec.Backup.Storages, oecorev1.InstanceBackupStorage{StorageRef: apicommon.ObjectRef{Name: s}})
	}
	return in
}

// newRepoTestContext returns a Context for in whose client holds objs, the pg
// BackupClass, the s3 BackupStorageClass and the Provider.
func newRepoTestContext(t *testing.T, in *oecorev1.Instance, objs ...client.Object) *controller.Context {
	t.Helper()
	s, fixtures := repoTestFixtures(t)
	k8s := fake.NewClientBuilder().WithScheme(s).WithObjects(append(objs, fixtures...)...).Build()
	return controller.NewContext(t.Context(), k8s, in, common.ProviderName)
}

// repoTestFixtures returns the scheme of newRepoTestContext's client and the
// objects it adds to it.
func repoTestFixtures(t *testing.T) (*runtime.Scheme, []client.Object) {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, oecorev1.AddToScheme(s))
	require.NoError(t, backupv1.AddToScheme(s))
	require.NoError(t, pgv2.AddToScheme(s))
	require.NoError(t, appsv1.AddToScheme(s))
	class := &backupv1.BackupClass{
		ObjectMeta: metav1.ObjectMeta{Name: "pg", UID: repoTestClassUID, Generation: 1},
		Spec: backupv1.BackupClassSpec{
			ExecutionMode: backupv1.BackupExecutionModeProviderManaged,
			BackupStorageClasses: []backupv1.BackupStorageClassSupport{
				{Name: s3.ClassName, AuthModes: []string{s3.AuthModeAccessKey}},
			},
		},
	}
	provider := &oecorev1.Provider{
		ObjectMeta: metav1.ObjectMeta{Name: common.ProviderName},
		Spec: oecorev1.ProviderSpec{ComponentTypes: map[string]oecorev1.ComponentType{
			componentTypePGBackRest: {
				DefaultVersion: "2.56.0",
				Versions:       []oecorev1.ComponentVersion{{Version: "2.56.0", Image: "percona/pgbackrest:2.56.0"}},
			},
		}},
	}
	storageClass := &backupv1.BackupStorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: s3.ClassName, UID: repoTestStorageClassUID, Generation: 1},
	}
	return s, []client.Object{class, storageClass, provider}
}

// liveBackupCluster returns the PerconaPGCluster pg with the slot map slots
// and the repos repo1, for the storage aws, and repo2, for a storage the
// Instance dropped.
func liveBackupCluster(slots string) *pgv2.PerconaPGCluster {
	return &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pg",
			Namespace:   repoTestNamespace,
			Annotations: map[string]string{repoSlotMapAnnotation: slots},
		},
		Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{PGBackRest: pgv2.PGBackRestArchive{
			Repos: []upstreamv1beta1.PGBackRestRepo{
				{Name: "repo1", S3: &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
				{Name: "repo2", S3: &upstreamv1beta1.RepoS3{Bucket: "other", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
			},
			Global: map[string]string{
				"repo1-path":           "/team-a/backups/everest/pg/pg-uid/aws",
				"repo1-retention-full": "7",
				"repo2-path":           "/team-a/backups/everest/pg/pg-uid/gone",
			},
			Configuration: []corev1.VolumeProjection{
				{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-repo1-creds"}}},
				{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-repo2-creds"}}},
			},
		}}},
	}
}

const awsParameters = `{"region":"eu-west-1","endpointURL":"https://s3.eu-west-1.amazonaws.com"}`

// adoptedLiveCluster returns a PerconaPGCluster as if a v1 cluster for
// storage "aws" had just been adopted: repo1 already holds a stale
// (pre-adoption) path, different from what BackupPathFor computes for "aws"
// on this Instance ("team-a/backups/everest/pg/pg-uid/aws", see s3Storage
// and backupInstance), and stanzaCreated reflects whether WAL has actually
// been archived there (true) or not (false, e.g. a cluster not yet
// bootstrapped).
func adoptedLiveCluster(stanzaCreated bool) *pgv2.PerconaPGCluster {
	cluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pg",
			Namespace:   repoTestNamespace,
			Annotations: map[string]string{repoSlotMapAnnotation: `{"aws":0}`},
		},
		Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{PGBackRest: pgv2.PGBackRestArchive{
			Repos: []upstreamv1beta1.PGBackRestRepo{
				{Name: "repo1", S3: &upstreamv1beta1.RepoS3{Bucket: "v1-bucket", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
			},
			Global: map[string]string{
				"repo1-path": "/pg-pgbouncer/dbc-uid-123",
			},
			Configuration: []corev1.VolumeProjection{
				{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-repo1-creds"}}},
			},
		}}},
	}
	cluster.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{
		Repos: []upstreamv1beta1.RepoStatus{{Name: "repo1", StanzaCreated: stanzaCreated}},
	}
	return cluster
}

// succeededBackup returns a Succeeded PerconaPGBackup of cluster on repoName,
// as collectRepoBackups requires to count a repo as having its first backup.
func succeededBackup(name, cluster, repoName string) *pgv2.PerconaPGBackup {
	completed := metav1.Now()
	return &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: repoTestNamespace},
		Spec:       pgv2.PerconaPGBackupSpec{PGCluster: cluster, RepoName: &repoName},
		Status:     pgv2.PerconaPGBackupStatus{State: pgv2.BackupSucceeded, CompletedAt: &completed},
	}
}

// TestMigrateRepoSlotPaths demonstrates the fix for
// https://github.com/openeverest/provider-percona-postgresql/issues/173:
// a live repo whose path has already been archived to (stanzaCreated=true)
// must never have that path rewritten in place. Instead the storage moves to
// a free slot, and the old slot is returned as retiring until the new one
// has its own stanza and first backup.
func TestMigrateRepoSlotPaths(t *testing.T) {
	t.Parallel()

	t.Run("starts a migration when the live path differs and archiving is established", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Equal(t, 1, slotMap["aws"], "aws moves to the free slot instead of rewriting repo1's path")
		require.Len(t, retiring, 1)
		assert.Equal(t, retiringRepoSlot{Slot: 0, Storage: "aws"}, retiring[0])
	})

	t.Run("does not migrate when the live path matches", func(t *testing.T) {
		t.Parallel()

		live := liveBackupCluster(`{"aws":0,"gone":1}`) // repo1-path already matches aws's computed path
		live.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{
			Repos: []upstreamv1beta1.RepoStatus{{Name: "repo1", StanzaCreated: true}},
		}
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", `{"region":"eu-west-1","endpointURL":"http://s3.eu-west-1.amazonaws.com"}`, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := reconcileRepoSlotMap(loadRepoSlotMap(live), in.Spec.Backup.Storages)

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Empty(t, retiring)
		assert.Equal(t, 0, slotMap["aws"])
	})

	t.Run("rewrites the path in place when nothing has archived there yet", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(false) // stanza never created: safe to repoint
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Empty(t, retiring)
		assert.Equal(t, 0, slotMap["aws"], "no established archiving to protect, so the slot is reused directly")
	})

	t.Run("keeps retiring a slot whose replacement is not ready yet", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":1}`
		live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
		live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: false})
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 1}

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		require.Len(t, retiring, 1, "repo2 has no stanza yet, so repo1 keeps being held")
		assert.Equal(t, retiringRepoSlot{Slot: 0, Storage: "aws"}, retiring[0])
	})

	t.Run("completes a migration once the new slot has its stanza and first backup", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":1}`
		live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
		live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: true})
		in := backupInstance("aws")
		objs := append(s3Storage("aws", awsParameters, nil), succeededBackup("pg-repo2-full-abcde", "pg", "repo2"))
		c := newRepoTestContext(t, in, objs...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 1}

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Empty(t, retiring, "repo2 has its stanza and first backup, so repo1 is no longer held")
		assert.Equal(t, 1, slotMap["aws"])
	})

	t.Run("does not stage a migration in a repo the live cluster still has", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Spec.Backups.PGBackRest.Repos = append(live.Spec.Backups.PGBackRest.Repos, upstreamv1beta1.PGBackRestRepo{Name: "repo2"})
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		_, _, err = migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Equal(t, 2, slotMap["aws"], "repo2 is v1's too, so the storage moves to repo3")
	})

	t.Run("waits for a live repo no storage is assigned to when no other slot is left", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		for _, name := range []string{"repo2", "repo3", "repo4"} {
			live.Spec.Backups.PGBackRest.Repos = append(live.Spec.Backups.PGBackRest.Repos, upstreamv1beta1.PGBackRestRepo{Name: name})
		}
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		retiring, _, err := migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.NoError(t, err)
		assert.Equal(t, 0, slotMap["aws"], "repo2..repo4 are dropped first")
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring)
	})

	t.Run("blocks with a BackupConfigError when every slot is already in use", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":0,"s2":1,"s3":2,"s4":3}`
		in := backupInstance("aws", "s2", "s3", "s4")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0, "s2": 1, "s3": 2, "s4": 3}

		_, _, err = migrateRepoSlotPaths(c, live, slotMap, storages, "")

		require.Error(t, err)
		cfgErr := controller.AsBackupConfigError(err)
		require.NotNil(t, cfgErr)
		assert.Equal(t, "RepoSlotMigrationBlocked", cfgErr.Reason)
		assert.Equal(t, 0, slotMap["aws"], "slotMap is left untouched when the migration cannot be staged")
	})
}

// TestApplyBackupSettings_RepoPathMigration is the end-to-end version of
// TestMigrateRepoSlotPaths: it exercises applyBackupSettings directly, as
// Sync does, across the two reconciles that take a storage from an adopted
// v1 path to its v2 one without ever rewriting a live, archiving repo's path
// in place.
func TestApplyBackupSettings_RepoPathMigration(t *testing.T) {
	t.Parallel()

	live := adoptedLiveCluster(true)
	repo1Secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg-pgbackrest-repo1-creds", Namespace: repoTestNamespace}}
	c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live, repo1Secret)...)
	cluster := &pgv2.PerconaPGCluster{}

	_, err := applyBackupSettings(c, cluster, false)
	require.NoError(t, err)

	// repo1 (aws's old, already-archiving slot) must be held exactly as the
	// live cluster has it, not repointed at the new path.
	require.Len(t, cluster.Spec.Backups.PGBackRest.Repos, 2)
	assert.Equal(t, "/pg-pgbouncer/dbc-uid-123", cluster.Spec.Backups.PGBackRest.Global["repo1-path"])
	// aws itself now renders on the new, free slot (repo2).
	assert.Equal(t, "/team-a/backups/everest/pg/pg-uid/aws", cluster.Spec.Backups.PGBackRest.Global["repo2-path"])
	assert.Equal(t, `{"aws":1}`, cluster.Annotations[repoSlotMapAnnotation])
	assert.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, cluster.Annotations[repoPathMigrationAnnotation])
	// repo1's credentials Secret must survive: it is still held.
	require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds"))
	require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo2-creds"))

	t.Run("cuts over once repo2 has its stanza and first backup", func(t *testing.T) {
		live2 := cluster.DeepCopy()
		live2.ObjectMeta = metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace, Annotations: cluster.Annotations}
		live2.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{
			Repos: []upstreamv1beta1.RepoStatus{
				{Name: "repo1", StanzaCreated: true},
				{Name: "repo2", StanzaCreated: true},
			},
		}
		// The first reconcile applied repo2's credentials Secret, so the
		// Instance controls it: Apply refuses to write into an object the
		// Instance does not control.
		repo2Secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: "pg-pgbackrest-repo2-creds", Namespace: repoTestNamespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: oecorev1.GroupVersion.String(), Kind: "Instance", Name: "pg", UID: "pg-uid", Controller: new(true),
			}},
		}}
		c2 := newRepoTestContext(t, backupInstance("aws"),
			append(s3Storage("aws", awsParameters, nil), live2, repo2Secret, succeededBackup("pg-repo2-full-abcde", "pg", "repo2"))...)
		cluster2 := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c2, cluster2, false)
		require.NoError(t, err)

		require.Len(t, cluster2.Spec.Backups.PGBackRest.Repos, 1)
		assert.Equal(t, "repo2", cluster2.Spec.Backups.PGBackRest.Repos[0].Name)
		assert.Equal(t, "/team-a/backups/everest/pg/pg-uid/aws", cluster2.Spec.Backups.PGBackRest.Global["repo2-path"])
		assert.NotContains(t, cluster2.Spec.Backups.PGBackRest.Global, "repo1-path")
		assert.Equal(t, `{"aws":1}`, cluster2.Annotations[repoSlotMapAnnotation])
		assert.NotContains(t, cluster2.Annotations, repoPathMigrationAnnotation)
		// repo1's credentials Secret is no longer mounted anywhere, so it's cleaned up.
		require.NoError(t, c2.Get(&corev1.Secret{}, "pg-pgbackrest-repo2-creds"))
		assert.True(t, apierrors.IsNotFound(c2.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds")))
	})
}

func TestBuildPGBackRestRepos(t *testing.T) {
	t.Parallel()

	t.Run("renders an accepted storage under its path in the bucket", func(t *testing.T) {
		t.Parallel()

		three := int32(3)
		in := backupInstance("aws")
		in.Spec.Backup.Storages[0].Schedules = []oecorev1.InstanceBackupSchedule{{
			Name: "full", Enabled: true, Cron: "0 2 * * *",
			Retention: &oecorev1.BackupScheduleRetention{Type: oecorev1.BackupScheduleRetentionTypeCount, Count: &three},
		}}
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)

		got, err := buildPGBackRestRepos(c, &pgv2.PerconaPGCluster{}, repoSlotMap{"aws": 0})

		require.NoError(t, err)
		cron := "0 2 * * *"
		assert.Equal(t, []upstreamv1beta1.PGBackRestRepo{{
			Name:            "repo1",
			S3:              &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"},
			BackupSchedules: &upstreamv1beta1.PGBackRestBackupSchedules{Full: &cron},
		}}, got.repos)
		assert.Equal(t, map[string]string{
			"repo1-path":                "/team-a/backups/everest/pg/pg-uid/aws",
			"repo1-retention-full":      "3",
			"repo1-retention-full-type": "count",
		}, got.global)
		assert.Equal(t, []corev1.VolumeProjection{
			{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-repo1-creds"}}},
		}, got.configuration)
		require.Len(t, got.secrets, 1)
		assert.Equal(t, "pg-pgbackrest-repo1-creds", got.secrets[0].Name)
		assert.Equal(t, map[string]string{
			"repo1-s3-credentials.conf": "[global]\nrepo1-s3-key=key\nrepo1-s3-key-secret=secret\n",
		}, got.secrets[0].StringData)
		assert.Equal(t, map[string]struct{}{"pg-pgbackrest-repo1-creds": {}}, got.secretNames)
	})

	t.Run("an S3-compatible gateway keeps its port, path style and skipped verification", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("seaweedfs"), s3Storage("seaweedfs",
			`{"region":"us-east-1","endpointURL":"https://seaweedfs.seaweedfs.svc:8333","forcePathStyle":true,"implementation":"other"}`,
			&apicommon.TLSConfig{InsecureSkipVerify: true},
		)...)

		got, err := buildPGBackRestRepos(c, &pgv2.PerconaPGCluster{}, repoSlotMap{"seaweedfs": 1})

		require.NoError(t, err)
		require.Len(t, got.repos, 1)
		assert.Equal(t, "repo2", got.repos[0].Name)
		assert.Equal(t, &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "seaweedfs.seaweedfs.svc:8333", Region: "us-east-1"}, got.repos[0].S3)
		assert.Equal(t, map[string]string{
			"repo2-path":               "/team-a/backups/everest/pg/pg-uid/seaweedfs",
			"repo2-s3-uri-style":       "path",
			"repo2-storage-verify-tls": "n",
		}, got.global)
	})

	t.Run("a custom CA is mounted next to the credentials", func(t *testing.T) {
		t.Parallel()

		const pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
		objs := s3Storage("aws", awsParameters, &apicommon.TLSConfig{
			CA: &apicommon.CABundleSource{SecretKeyRef: &apicommon.SecretKeyRef{Name: "s3-ca", Key: "ca.crt"}},
		})
		objs = append(objs, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "s3-ca", Namespace: repoTestNamespace},
			Data:       map[string][]byte{"ca.crt": []byte(pem)},
		})
		c := newRepoTestContext(t, backupInstance("aws"), objs...)

		got, err := buildPGBackRestRepos(c, &pgv2.PerconaPGCluster{}, repoSlotMap{"aws": 0})

		require.NoError(t, err)
		assert.Equal(t, "/etc/pgbackrest/conf.d/repo1-storage-ca.crt", got.global["repo1-storage-ca-file"])
		assert.NotContains(t, got.global, "repo1-storage-verify-tls")
		require.Len(t, got.secrets, 1)
		assert.Equal(t, pem, got.secrets[0].StringData["repo1-storage-ca.crt"])
	})

	for _, tt := range []struct {
		name       string
		parameters string
		wantReason string
	}{
		{
			name:       "plain HTTP is rejected",
			parameters: `{"region":"us-east-1","endpointURL":"http://minio.minio.svc:9000","forcePathStyle":true}`,
			wantReason: oecorev1.ReasonUnsupportedParameter,
		},
		{
			name:       "GCS is rejected",
			parameters: `{"region":"auto","endpointURL":"https://storage.googleapis.com","implementation":"gcs"}`,
			wantReason: oecorev1.ReasonImplementationUnsupported,
		},
		{
			name:       "an unknown parameter is rejected",
			parameters: `{"region":"us-east-1","endpointURL":"https://s3.amazonaws.com","storageClass":"GLACIER"}`,
			wantReason: oecorev1.ReasonUnsupportedParameter,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", tt.parameters, nil)...)

			got, err := buildPGBackRestRepos(c, &pgv2.PerconaPGCluster{}, repoSlotMap{"aws": 0})

			require.NoError(t, err)
			assert.Empty(t, got.repos)
			assert.Empty(t, got.global)
			assert.Empty(t, got.secrets)
			storages, err := c.BackupStorages()
			require.NoError(t, err)
			require.Len(t, storages, 1)
			assert.Equal(t, tt.wantReason, storages[0].Reason)
		})
	}

	t.Run("an entry that is not applied keeps what the live cluster has for its slot", func(t *testing.T) {
		t.Parallel()

		in := backupInstance("aws")
		live := liveBackupCluster(`{"aws":0,"gone":1}`)
		c := newRepoTestContext(t, in, s3Storage("aws", `{"region":"eu-west-1","endpointURL":"http://s3.eu-west-1.amazonaws.com"}`, nil)...)

		got, err := buildPGBackRestRepos(c, live, reconcileRepoSlotMap(loadRepoSlotMap(live), in.Spec.Backup.Storages))

		require.NoError(t, err)
		assert.Equal(t, live.Spec.Backups.PGBackRest.Repos[:1], got.repos)
		assert.Equal(t, map[string]string{
			"repo1-path":           "/team-a/backups/everest/pg/pg-uid/aws",
			"repo1-retention-full": "7",
		}, got.global)
		assert.Equal(t, live.Spec.Backups.PGBackRest.Configuration[:1], got.configuration)
		assert.Empty(t, got.secrets)
		assert.Equal(t, map[string]struct{}{"pg-pgbackrest-repo1-creds": {}}, got.secretNames)
	})

	t.Run("a new entry that is not applied is left out, even in a slot another storage used", func(t *testing.T) {
		t.Parallel()

		in := backupInstance("fresh")
		live := liveBackupCluster(`{"aws":0,"gone":1}`)
		c := newRepoTestContext(t, in)
		slots := reconcileRepoSlotMap(loadRepoSlotMap(live), in.Spec.Backup.Storages)
		require.Equal(t, repoSlotMap{"fresh": 0}, slots)

		got, err := buildPGBackRestRepos(c, live, slots)

		require.NoError(t, err)
		assert.Empty(t, got.repos)
		assert.Empty(t, got.global)
		assert.Empty(t, got.configuration)
		assert.Empty(t, got.secretNames)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		assert.Equal(t, oecorev1.ReasonBackupStorageNotFound, storages[0].Reason)
	})
}

func TestApplyBackupSettings(t *testing.T) {
	t.Parallel()

	t.Run("applies the credentials of the rendered repos and deletes the others", func(t *testing.T) {
		t.Parallel()

		stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg-pgbackrest-repo2-creds", Namespace: repoTestNamespace}}
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), stale)...)
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.Enabled)
		assert.True(t, *cluster.Spec.Backups.Enabled)
		require.Len(t, cluster.Spec.Backups.PGBackRest.Repos, 1)
		assert.Equal(t, `{"aws":0}`, cluster.Annotations[repoSlotMapAnnotation])
		require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds"))
		assert.True(t, apierrors.IsNotFound(c.Get(&corev1.Secret{}, "pg-pgbackrest-repo2-creds")))
	})

	// Guards against https://github.com/openeverest/provider-percona-postgresql/issues/156:
	// operators up to 3.1.1 swallow "pgbackrest archive-push" failures in
	// archive_command when trackLatestRestorableTime is on (their own
	// default), silently losing WAL segments. No operator Deployment can be
	// found here, so the version that would make tracking safe is unknown
	// and it must stay off. TestApplyBackupSettings_RestorableTimeTracking
	// covers the operator versions.
	t.Run("keeps trackLatestRestorableTime off while the operator version is unknown", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.TrackLatestRestorableTime)
		assert.False(t, *cluster.Spec.Backups.TrackLatestRestorableTime)
	})

	t.Run("keeps every credential secret while a restore is running", func(t *testing.T) {
		t.Parallel()

		// repo2-creds is not mounted by any configured storage -- e.g. it
		// backs a repo ensureExternalBackupRepo added directly to the live
		// PerconaPGCluster for a Restore from an External Backup. It must
		// survive while that restore (or any other) is running, even though
		// the "aws" storage's own repo1-creds is unaffected either way.
		stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg-pgbackrest-repo2-creds", Namespace: repoTestNamespace}}
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), stale)...)
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, true)
		require.NoError(t, err)

		require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds"))
		require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo2-creds"))
	})

	t.Run("disables backups while no repo can be rendered and keeps the slot", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("fresh"))
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		require.NotNil(t, cluster.Spec.Backups.Enabled)
		assert.False(t, *cluster.Spec.Backups.Enabled)
		assert.Empty(t, cluster.Spec.Backups.PGBackRest.Repos)
		assert.Equal(t, `{"fresh":0}`, cluster.Annotations[repoSlotMapAnnotation])
	})

	// Sync resolves and gates pgCluster.Spec.Backups.PGBackRest.Image before
	// calling applyBackupSettings (see provider.go), independent of whether
	// backups are enabled. applyBackupSettings must leave that value alone
	// rather than overwrite it with the ungated catalog default: doing so
	// would roll pgBackRest's pods on a provider upgrade without maintenance
	// approval (the bug this test guards against).
	t.Run("does not overwrite an image already resolved by the caller", func(t *testing.T) {
		t.Parallel()

		const heldImage = "percona/pgbackrest:2.55.0"
		c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		cluster := &pgv2.PerconaPGCluster{}
		cluster.Spec.Backups.PGBackRest.Image = heldImage

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		assert.Equal(t, heldImage, cluster.Spec.Backups.PGBackRest.Image)
	})

	// A direct caller that doesn't pre-resolve the image (unlike Sync) still
	// gets one, gated against the live cluster's current image.
	t.Run("resolves and gates the image as a fallback when the caller left it unset", func(t *testing.T) {
		t.Parallel()

		const (
			oldImage = "percona/pgbackrest:2.55.0"
			newImage = "percona/pgbackrest:2.56.0"
		)
		live := liveBackupCluster(`{"aws":0}`)
		live.Spec.Backups.PGBackRest.Image = oldImage
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live)...)
		cluster := &pgv2.PerconaPGCluster{}

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		assert.Equal(t, oldImage, cluster.Spec.Backups.PGBackRest.Image, "kept the existing image until approved")
		assert.True(t, c.MaintenanceRequested())

		t.Run("applies once approved", func(t *testing.T) {
			approvedIn := backupInstance("aws")
			approvedIn.Spec.Maintenance = &oecorev1.MaintenanceSpec{Approved: "pgBackRest-image-" + newImage}
			approvedC := newRepoTestContext(t, approvedIn, append(s3Storage("aws", awsParameters, nil), live)...)
			approvedCluster := &pgv2.PerconaPGCluster{}

			_, err := applyBackupSettings(approvedC, approvedCluster, false)
			require.NoError(t, err)

			assert.Equal(t, newImage, approvedCluster.Spec.Backups.PGBackRest.Image)
		})
	})
}

// TestApplyBackupSettings_AdoptedCredentials covers a cluster OpenEverest v1
// set up: the credentials of all its repos are in one Secret this provider
// neither names nor renders. pgBackRest needs it for as long as one of v1's
// repos is configured.
func TestApplyBackupSettings_AdoptedCredentials(t *testing.T) {
	t.Parallel()

	const v1Secret = "pg-pgbackrest-secrets"
	mounted := func(cluster *pgv2.PerconaPGCluster) []string {
		var names []string
		for _, projection := range cluster.Spec.Backups.PGBackRest.Configuration {
			names = append(names, projection.Secret.Name)
		}
		return names
	}

	live := adoptedLiveCluster(true)
	live.Annotations = nil
	live.Spec.Backups.PGBackRest.Configuration[0].Secret.Name = v1Secret
	c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live)...)
	cluster := &pgv2.PerconaPGCluster{}

	_, err := applyBackupSettings(c, cluster, false)
	require.NoError(t, err)

	require.Len(t, cluster.Spec.Backups.PGBackRest.Repos, 2)
	assert.ElementsMatch(t, []string{v1Secret, "pg-pgbackrest-repo2-creds"}, mounted(cluster))

	reconcile := func(t *testing.T, repo2Ready bool) *pgv2.PerconaPGCluster {
		t.Helper()
		next := cluster.DeepCopy()
		next.ObjectMeta = metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace, Annotations: cluster.Annotations}
		next.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{Repos: []upstreamv1beta1.RepoStatus{
			{Name: "repo1", StanzaCreated: true},
			{Name: "repo2", StanzaCreated: repo2Ready},
		}}
		objs := append(s3Storage("aws", awsParameters, nil), next)
		if repo2Ready {
			objs = append(objs, succeededBackup("pg-repo2-full-abcde", "pg", "repo2"))
		}
		out := &pgv2.PerconaPGCluster{}
		_, err := applyBackupSettings(newRepoTestContext(t, backupInstance("aws"), objs...), out, false)
		require.NoError(t, err)
		return out
	}

	t.Run("stays mounted once until repo2 is ready", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, []string{v1Secret, "pg-pgbackrest-repo2-creds"}, mounted(reconcile(t, false)))
	})

	t.Run("is unmounted with repo1", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []string{"pg-pgbackrest-repo2-creds"}, mounted(reconcile(t, true)))
	})
}

// migratingLiveCluster returns adoptedLiveCluster with aws's move from repo1
// to repo2 under way. repo2Ready says whether repo2 has its stanza.
func migratingLiveCluster(repo2Ready bool) *pgv2.PerconaPGCluster {
	live := adoptedLiveCluster(true)
	live.Annotations = map[string]string{
		repoSlotMapAnnotation:       `{"aws":1}`,
		repoPathMigrationAnnotation: `[{"slot":0,"storage":"aws"}]`,
	}
	pgBackRest := &live.Spec.Backups.PGBackRest
	pgBackRest.Repos = append(pgBackRest.Repos, upstreamv1beta1.PGBackRestRepo{
		Name: "repo2", S3: &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"},
	})
	pgBackRest.Global["repo2-path"] = "/team-a/backups/everest/pg/pg-uid/aws"
	live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: repo2Ready})
	return live
}

func repoNames(cluster *pgv2.PerconaPGCluster) []string {
	var names []string
	for _, repo := range cluster.Spec.Backups.PGBackRest.Repos {
		names = append(names, repo.Name)
	}
	return names
}

// A backup configuration error in the middle of a migration must not make the
// provider forget it: the next good reconcile would drop repo1 at once.
func TestKeepBackupSettings_KeepsMigration(t *testing.T) {
	t.Parallel()

	live := migratingLiveCluster(false)
	kept := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace}}
	keepBackupSettings(kept, live)
	kept.Status = live.Status

	c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), kept)...)
	cluster := &pgv2.PerconaPGCluster{}
	_, err := applyBackupSettings(c, cluster, false)
	require.NoError(t, err)

	assert.ElementsMatch(t, []string{"repo1", "repo2"}, repoNames(cluster), "repo2 isn't ready, so repo1 stays")
	assert.Equal(t, "/pg-pgbouncer/dbc-uid-123", cluster.Spec.Backups.PGBackRest.Global["repo1-path"])
}

func TestApplyBackupSettings_StorageAddedDuringMigration(t *testing.T) {
	t.Parallel()

	t.Run("does not get the retiring slot", func(t *testing.T) {
		t.Parallel()

		in := backupInstance("aws", "new")
		objs := append(s3Storage("aws", awsParameters, nil), s3Storage("new", awsParameters, nil)...)
		live := migratingLiveCluster(false)
		c := newRepoTestContext(t, in, append(objs, live)...)
		cluster := &pgv2.PerconaPGCluster{}

		// What an on-demand backup to the new storage resolves to before the
		// slot map has it: repo1 would put it in v1's repo.
		repoName, found := storageNameToRepoName(c, "new", live)
		assert.True(t, found)
		assert.Equal(t, "repo3", repoName)

		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo3"}, repoNames(cluster))
		assert.Equal(t, "/pg-pgbouncer/dbc-uid-123", cluster.Spec.Backups.PGBackRest.Global["repo1-path"])
		assert.JSONEq(t, `{"aws":1,"new":2}`, cluster.Annotations[repoSlotMapAnnotation])
		assert.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, cluster.Annotations[repoPathMigrationAnnotation])
	})

	t.Run("gets it once the migration completes and no other slot is free", func(t *testing.T) {
		t.Parallel()

		in := backupInstance("aws", "b", "c", "new")
		live := migratingLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":1,"b":2,"c":3}`
		objs := []client.Object{live, succeededBackup("pg-repo2-full-abcde", "pg", "repo2")}
		for _, name := range []string{"aws", "b", "c", "new"} {
			objs = append(objs, s3Storage(name, awsParameters, nil)...)
		}
		c := newRepoTestContext(t, in, objs...)
		cluster := &pgv2.PerconaPGCluster{}

		// repo1 has to go first: giving "new" its slot at once would rewrite
		// its path in place.
		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"repo2", "repo3", "repo4"}, repoNames(cluster))
		assert.JSONEq(t, `{"aws":1,"b":2,"c":3}`, cluster.Annotations[repoSlotMapAnnotation])
		assert.NotContains(t, cluster.Annotations, repoPathMigrationAnnotation)

		// Applied, but the operator hasn't dropped repo1 yet.
		live.Annotations = cluster.Annotations
		live.Spec = cluster.Spec
		require.NoError(t, c.Client().Update(c.Context(), live))
		cluster = &pgv2.PerconaPGCluster{}
		_, err = applyBackupSettings(c, cluster, false)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"repo2", "repo3", "repo4"}, repoNames(cluster))

		live.Status.PGBackRest.Repos = live.Status.PGBackRest.Repos[1:]
		require.NoError(t, c.Client().Update(c.Context(), live))
		cluster = &pgv2.PerconaPGCluster{}
		_, err = applyBackupSettings(c, cluster, false)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo3", "repo4"}, repoNames(cluster))
		assert.JSONEq(t, `{"aws":1,"b":2,"c":3,"new":0}`, cluster.Annotations[repoSlotMapAnnotation])
	})
}

// OpenEverest v1 keeps the credentials of all repos in one Secret, so no v1
// repo's slot can be reused while the Secret is still mounted: pgBackRest
// refuses an option that is set twice.
func TestApplyBackupSettings_AdoptedSharedCredentials(t *testing.T) {
	t.Parallel()

	const v1Secret = "pg-pgbackrest-secrets"
	projection := func(name string) corev1.VolumeProjection {
		return corev1.VolumeProjection{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: name}}}
	}
	v1Cluster := func(repos ...string) *pgv2.PerconaPGCluster {
		live := adoptedLiveCluster(true)
		live.Annotations = nil
		pgBackRest := &live.Spec.Backups.PGBackRest
		pgBackRest.Configuration = []corev1.VolumeProjection{projection(v1Secret)}
		for _, name := range repos {
			pgBackRest.Repos = append(pgBackRest.Repos, upstreamv1beta1.PGBackRestRepo{Name: name, S3: pgBackRest.Repos[0].S3})
			pgBackRest.Global[name+"-path"] = "/pg-pgbouncer/" + name
			live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: name, StanzaCreated: true})
		}
		return live
	}
	// midMigration is v1Cluster("repo2") after a and b moved to repo3 and repo4.
	midMigration := func() *pgv2.PerconaPGCluster {
		live := v1Cluster("repo2", "repo3", "repo4")
		live.Annotations = map[string]string{
			repoSlotMapAnnotation:       `{"a":2,"b":3}`,
			repoPathMigrationAnnotation: `[{"slot":0,"storage":"a"},{"slot":1,"storage":"b"}]`,
		}
		pgBackRest := &live.Spec.Backups.PGBackRest
		pgBackRest.Global["repo3-path"] = "/team-a/backups/everest/pg/pg-uid/a"
		pgBackRest.Global["repo4-path"] = "/team-a/backups/everest/pg/pg-uid/b"
		pgBackRest.Configuration = append(pgBackRest.Configuration, projection("pg-pgbackrest-repo3-creds"), projection("pg-pgbackrest-repo4-creds"))
		return live
	}
	storages := func(names ...string) []client.Object {
		var objs []client.Object
		for _, name := range names {
			objs = append(objs, s3Storage(name, awsParameters, nil)...)
		}
		return objs
	}

	t.Run("moves every storage", func(t *testing.T) {
		t.Parallel()

		cluster := &pgv2.PerconaPGCluster{}
		c := newRepoTestContext(t, backupInstance("a", "b"), append(storages("a", "b"), v1Cluster("repo2"))...)
		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo3", "repo4"}, repoNames(cluster))
		assert.JSONEq(t, `{"a":2,"b":3}`, cluster.Annotations[repoSlotMapAnnotation])
	})

	t.Run("no v1 repo's slot is free until all storages moved", func(t *testing.T) {
		t.Parallel()

		objs := append(storages("a", "b", "c"), midMigration(), succeededBackup("pg-repo3-full", "pg", "repo3"))
		c := newRepoTestContext(t, backupInstance("a", "b", "c"), objs...)
		_, err := applyBackupSettings(c, &pgv2.PerconaPGCluster{}, false)

		cfgErr := controller.AsBackupConfigError(err)
		require.NotNil(t, cfgErr, "got %v", err)
		assert.Equal(t, "SlotAssignmentFailed", cfgErr.Reason)
	})

	t.Run("v1's repos and Secret go together", func(t *testing.T) {
		t.Parallel()

		objs := append(storages("a", "b"), midMigration(),
			succeededBackup("pg-repo3-full", "pg", "repo3"), succeededBackup("pg-repo4-full", "pg", "repo4"))
		cluster := &pgv2.PerconaPGCluster{}
		_, err := applyBackupSettings(newRepoTestContext(t, backupInstance("a", "b"), objs...), cluster, false)
		require.NoError(t, err)

		assert.ElementsMatch(t, []string{"repo3", "repo4"}, repoNames(cluster))
		assert.NotContains(t, cluster.Spec.Backups.PGBackRest.Configuration, projection(v1Secret))
		assert.NotContains(t, cluster.Annotations, repoPathMigrationAnnotation)
	})

	// v1's Secret, in the format OpenEverest v1 writes.
	v1Credentials := func(conf string) *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: v1Secret, Namespace: repoTestNamespace},
			Data:       map[string][]byte{"s3.conf": []byte(conf)},
		}
	}
	const v1Conf = `[global]
repo1-s3-key        = key1
repo1-s3-key-secret = secret1
repo2-s3-key        = key2
repo2-s3-key-secret = secret2
repo3-s3-key        = key3
repo3-s3-key-secret = secret3
`

	t.Run("does not stage a storage in a v1 repo's slot", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("a", "b"), append(storages("a", "b"), v1Cluster("repo2", "repo3"), v1Credentials(v1Conf))...)
		cluster := &pgv2.PerconaPGCluster{}
		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)

		// repo3 has no storage, so it goes first and b takes its slot later.
		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo4"}, repoNames(cluster))
		assert.JSONEq(t, `{"a":3,"b":1}`, cluster.Annotations[repoSlotMapAnnotation])
	})

	t.Run("moves storages in turns when there is one free slot", func(t *testing.T) {
		t.Parallel()

		v1Paths := map[string]string{"repo1": "/pg-pgbouncer/dbc-uid-123", "repo2": "/pg-pgbouncer/repo2", "repo3": "/pg-pgbouncer/repo3"}
		live := v1Cluster("repo2", "repo3")
		objs := append(storages("a", "b", "c"), live, v1Credentials(v1Conf))
		// v1's own backups must not count for a storage that gets the slot later.
		for repo, path := range v1Paths {
			b := succeededBackup("v1-"+repo, "pg", repo)
			b.Status.Destination = "s3://v1-bucket" + path
			objs = append(objs, b)
		}
		c := newRepoTestContext(t, backupInstance("a", "b", "c"), objs...)

		// reconcile applies one pass and does what the operator does after it.
		reconcile := func() *pgv2.PerconaPGCluster {
			t.Helper()
			cluster := &pgv2.PerconaPGCluster{}
			_, err := applyBackupSettings(c, cluster, false)
			require.NoError(t, err)

			// An archiving repo must never get another path.
			for repo, path := range live.Spec.Backups.PGBackRest.Global {
				if next, ok := cluster.Spec.Backups.PGBackRest.Global[repo]; ok && strings.HasSuffix(repo, "-path") {
					assert.Equal(t, path, next, repo)
				}
			}
			// Every repo has its credentials exactly once.
			var want []corev1.VolumeProjection
			for _, repo := range repoNames(cluster) {
				want = append(want, projection("pg-pgbackrest-"+repo+"-creds"))
			}
			assert.ElementsMatch(t, want, cluster.Spec.Backups.PGBackRest.Configuration)

			live.Annotations = cluster.Annotations
			live.Spec = cluster.Spec
			live.Status.PGBackRest.Repos = nil
			for _, repo := range repoNames(cluster) {
				live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: repo, StanzaCreated: true})
			}
			require.NoError(t, c.Client().Update(c.Context(), live))
			return cluster
		}
		backUp := func(repo string) {
			t.Helper()
			b := succeededBackup("new-"+repo, "pg", repo)
			b.Status.Destination = "s3://backups" + live.Spec.Backups.PGBackRest.Global[repo+"-path"]
			require.NoError(t, c.Client().Create(c.Context(), b))
		}
		slots := func(cluster *pgv2.PerconaPGCluster) string { return cluster.Annotations[repoSlotMapAnnotation] }

		cluster := reconcile()
		assert.JSONEq(t, `{"a":3,"b":1,"c":2}`, slots(cluster))
		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo3", "repo4"}, repoNames(cluster))
		for repo, path := range v1Paths {
			assert.Equal(t, path, cluster.Spec.Backups.PGBackRest.Global[repo+"-path"])
		}
		creds := &corev1.Secret{}
		require.NoError(t, c.Get(creds, "pg-pgbackrest-repo2-creds"))
		assert.Equal(t, "[global]\nrepo2-s3-key        = key2\nrepo2-s3-key-secret = secret2\n", creds.StringData["repo2-s3-credentials.conf"])
		assert.False(t, awaitsRepoSlot(cluster, "a"))
		assert.True(t, awaitsRepoSlot(cluster, "b"))
		assert.True(t, awaitsRepoSlot(cluster, "c"))

		assert.JSONEq(t, `{"a":3,"b":1,"c":2}`, slots(reconcile()), "nothing moves before a has a backup")

		backUp("repo4")
		assert.ElementsMatch(t, []string{"repo2", "repo3", "repo4"}, repoNames(reconcile()))
		cluster = reconcile()
		assert.JSONEq(t, `{"a":3,"b":0,"c":2}`, slots(cluster))
		assert.False(t, awaitsRepoSlot(cluster, "b"))
		assert.JSONEq(t, `{"a":3,"b":0,"c":2}`, slots(reconcile()), "v1's backup on repo1 is not b's")

		backUp("repo1")
		assert.ElementsMatch(t, []string{"repo1", "repo3", "repo4"}, repoNames(reconcile()))
		assert.JSONEq(t, `{"a":3,"b":0,"c":1}`, slots(reconcile()))

		backUp("repo2")
		cluster = reconcile()
		assert.ElementsMatch(t, []string{"repo1", "repo2", "repo4"}, repoNames(cluster))
		assert.NotContains(t, cluster.Annotations, repoPathMigrationAnnotation)
	})

	t.Run("a new storage doesn't take the only free slot", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("a", "b", "c", "new"), append(storages("a", "b", "c", "new"), v1Cluster("repo2", "repo3"), v1Credentials(v1Conf))...)
		cluster := &pgv2.PerconaPGCluster{}
		_, err := applyBackupSettings(c, cluster, false)
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":3,"b":1,"c":2}`, cluster.Annotations[repoSlotMapAnnotation])
	})

	for name, conf := range map[string]string{
		"an option of no repo": v1Conf + "log-level-console=info\n",
		"another section":      v1Conf + "[db]\nrepo1-s3-key=x\n",
		"no credentials":       "[global]\nrepo1-s3-key=x\n",
	} {
		t.Run("changes nothing when the Secret can't be split: "+name, func(t *testing.T) {
			t.Parallel()

			c := newRepoTestContext(t, backupInstance("a", "b", "c"), append(storages("a", "b", "c"), v1Cluster("repo2", "repo3"), v1Credentials(conf))...)
			_, err := applyBackupSettings(c, &pgv2.PerconaPGCluster{}, false)

			cfgErr := controller.AsBackupConfigError(err)
			require.NotNil(t, cfgErr, "got %v", err)
			assert.Equal(t, "RepoSlotMigrationBlocked", cfgErr.Reason)
		})
	}
}

func TestRepoNameToStorageName_ReusedSlot(t *testing.T) {
	t.Parallel()

	live := adoptedLiveCluster(true)
	c := newRepoTestContext(t, backupInstance("aws"), live)
	lookup := func(destination string) string {
		t.Helper()
		name, err := repoNameToStorageName(c.Context(), c.Client(), repoTestNamespace, "pg", "repo1", destination)
		require.NoError(t, err)
		return name
	}

	assert.Equal(t, "aws", lookup("s3://v1-bucket/pg-pgbouncer/dbc-uid-123"))
	assert.Equal(t, "aws", lookup(""), "the operator hasn't started the backup yet")
	assert.Empty(t, lookup("s3://v1-bucket/other"), "the slot had another repo then")

	live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
	require.NoError(t, c.Client().Update(c.Context(), live))
	assert.Empty(t, lookup("s3://v1-bucket/pg-pgbouncer/dbc-uid-123"), "the repo is dropped once aws moved")
}

// A backup taken now would be in the repo that is dropped once aws moved.
func TestSyncBackup_StorageAwaitsRepoSlot(t *testing.T) {
	t.Parallel()

	live := adoptedLiveCluster(true)
	live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
	backup := &backupv1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: repoTestNamespace},
		Spec: backupv1.BackupSpec{
			Origin:     backupv1.BackupOrigin{Type: backupv1.BackupOriginTypeInstance, InstanceRef: &apicommon.ObjectRef{Name: "pg"}},
			ClassRef:   apicommon.ObjectRef{Name: "pg"},
			StorageRef: apicommon.ObjectRef{Name: "aws"},
		},
	}
	c := newRepoTestContext(t, backupInstance("aws"), live, backup)

	status, err := (&Provider{}).SyncBackup(c, backup)

	require.NoError(t, err)
	assert.Equal(t, backupv1.BackupStatePending, status.State)
	assert.Equal(t, `Waiting for storage "aws" to move to another repo`, status.Message)
}
