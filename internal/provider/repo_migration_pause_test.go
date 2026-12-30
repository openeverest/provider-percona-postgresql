// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"testing"
	"time"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// clusterBackup returns a PerconaPGBackup of cluster on repoName in state.
func clusterBackup(name, cluster, repoName string, state pgv2.PGBackupState) *pgv2.PerconaPGBackup {
	return &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: repoTestNamespace},
		Spec:       pgv2.PerconaPGBackupSpec{PGCluster: cluster, RepoName: &repoName},
		Status:     pgv2.PerconaPGBackupStatus{State: state},
	}
}

func TestUnfinishedClusterBackup(t *testing.T) {
	t.Parallel()

	deleting := clusterBackup("pg-deleting", "pg", "repo1", pgv2.BackupRunning)
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	deleting.Finalizers = []string{"internal.percona.com/delete-backup"}

	for _, tc := range []struct {
		name    string
		backups []client.Object
		want    string
	}{
		{name: "none", want: ""},
		{name: "new", backups: []client.Object{clusterBackup("pg-new", "pg", "repo1", "")}, want: "pg-new"},
		{name: "starting", backups: []client.Object{clusterBackup("pg-starting", "pg", "repo1", pgv2.BackupStarting)}, want: "pg-starting"},
		{name: "running", backups: []client.Object{clusterBackup("pg-running", "pg", "repo1", pgv2.BackupRunning)}, want: "pg-running"},
		{
			name: "finished ones don't count",
			backups: []client.Object{
				clusterBackup("pg-succeeded", "pg", "repo1", pgv2.BackupSucceeded),
				clusterBackup("pg-failed", "pg", "repo1", pgv2.BackupFailed),
			},
		},
		{name: "nor one being deleted", backups: []client.Object{deleting}},
		{name: "nor another cluster's", backups: []client.Object{clusterBackup("other-running", "other", "repo1", pgv2.BackupRunning)}},
		{
			name: "the first by name",
			backups: []client.Object{
				clusterBackup("pg-b", "pg", "repo1", pgv2.BackupRunning),
				clusterBackup("pg-a", "pg", "repo2", ""),
			},
			want: "pg-a",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := newRepoTestContext(t, backupInstance("aws"), tc.backups...)

			got, err := unfinishedClusterBackup(c)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestMigrateRepoSlotPathsWhileABackupRuns checks that no repo slot migration
// step is taken while the operator runs a backup: see unfinishedClusterBackup.
func TestMigrateRepoSlotPathsWhileABackupRuns(t *testing.T) {
	t.Parallel()

	// moved is adoptedLiveCluster once aws has moved to repo2 and repo2 has
	// its stanza: the migration completes with repo2's first backup.
	moved := func() *pgv2.PerconaPGCluster {
		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":1}`
		live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
		live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: true})
		return live
	}

	t.Run("keeps the old repo of a complete migration", func(t *testing.T) {
		t.Parallel()

		objs := append(s3Storage("aws", awsParameters, nil),
			succeededBackup("pg-repo2-full-abcde", "pg", "repo2"),
			clusterBackup("pg-user", "pg", "repo2", pgv2.BackupRunning))
		c := newRepoTestContext(t, backupInstance("aws"), objs...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 1}

		retiring, deferred, err := migrateRepoSlotPaths(c, moved(), slotMap, storages, "pg-user")

		require.NoError(t, err)
		assert.True(t, deferred)
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring, "repo1 stays until pg-user has finished")
		assert.Equal(t, 1, slotMap["aws"])
	})

	t.Run("retires it once the backup has finished", func(t *testing.T) {
		t.Parallel()

		objs := append(s3Storage("aws", awsParameters, nil), succeededBackup("pg-repo2-full-abcde", "pg", "repo2"))
		c := newRepoTestContext(t, backupInstance("aws"), objs...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)

		retiring, deferred, err := migrateRepoSlotPaths(c, moved(), repoSlotMap{"aws": 1}, storages, "")

		require.NoError(t, err)
		assert.False(t, deferred)
		assert.Empty(t, retiring)
	})

	t.Run("holds back no step of a migration that is not complete", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)

		retiring, deferred, err := migrateRepoSlotPaths(c, moved(), repoSlotMap{"aws": 1}, storages, "pg-user")

		require.NoError(t, err)
		assert.False(t, deferred, "repo2 has no backup yet, so there is no step to hold back")
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring)
	})

	t.Run("does not start adoption's first move", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		delete(live.Annotations, repoSlotMapAnnotation)
		c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		retiring, deferred, err := migrateRepoSlotPaths(c, live, slotMap, storages, "pg-v1-scheduled")

		require.NoError(t, err)
		assert.True(t, deferred)
		assert.Equal(t, 0, slotMap["aws"], "aws keeps repo1 and waits")
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring)
	})

	t.Run("does not move a waiting storage into a free repo", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
		c := newRepoTestContext(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0}

		retiring, deferred, err := migrateRepoSlotPaths(c, live, slotMap, storages, "pg-user")

		require.NoError(t, err)
		assert.True(t, deferred)
		assert.Equal(t, 0, slotMap["aws"], "repo2 is free, but the move waits for pg-user")
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring)
	})

	t.Run("reports no RepoSlotMigrationBlocked", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":0,"s2":1,"s3":2,"s4":3}`
		c := newRepoTestContext(t, backupInstance("aws", "s2", "s3", "s4"), s3Storage("aws", awsParameters, nil)...)
		storages, err := c.BackupStorages()
		require.NoError(t, err)
		slotMap := repoSlotMap{"aws": 0, "s2": 1, "s3": 2, "s4": 3}

		retiring, deferred, err := migrateRepoSlotPaths(c, live, slotMap, storages, "pg-user")

		require.NoError(t, err, "the check is made once pg-user has finished")
		assert.False(t, deferred, "no repo is free, so no step is held back")
		assert.Equal(t, []retiringRepoSlot{{Slot: 0, Storage: "aws"}}, retiring)
		assert.Equal(t, 0, slotMap["aws"])
	})
}

// TestApplyBackupSettingsWhileABackupRuns checks what Sync renders: while the
// operator runs a backup, the repositories and their credentials stay exactly
// as the live cluster has them.
func TestApplyBackupSettingsWhileABackupRuns(t *testing.T) {
	t.Parallel()

	assertLiveBackups := func(t *testing.T, live, got *pgv2.PerconaPGCluster) {
		t.Helper()
		assert.Equal(t, live.Spec.Backups.PGBackRest.Repos, got.Spec.Backups.PGBackRest.Repos)
		assert.Equal(t, live.Spec.Backups.PGBackRest.Configuration, got.Spec.Backups.PGBackRest.Configuration)
		assert.Equal(t, live.Spec.Backups.PGBackRest.Global, got.Spec.Backups.PGBackRest.Global)
	}

	t.Run("adoption's first move", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		delete(live.Annotations, repoSlotMapAnnotation)
		repo1Secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg-pgbackrest-repo1-creds", Namespace: repoTestNamespace}}
		running := clusterBackup("pg-v1-scheduled", "pg", "repo1", pgv2.BackupRunning)
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live, repo1Secret, running)...)
		cluster := &pgv2.PerconaPGCluster{}

		pausedBy, err := applyBackupSettings(c, cluster, false)

		require.NoError(t, err)
		assert.Equal(t, "pg-v1-scheduled", pausedBy)
		assertLiveBackups(t, live, cluster)
		assert.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, cluster.Annotations[repoPathMigrationAnnotation])
		assert.True(t, apierrors.IsNotFound(c.Get(&corev1.Secret{}, "pg-pgbackrest-repo2-creds")), "repo2 isn't rendered yet")
	})

	t.Run("a complete migration", func(t *testing.T) {
		t.Parallel()

		live := adoptedLiveCluster(true)
		live.Annotations[repoSlotMapAnnotation] = `{"aws":1}`
		live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
		// As the Sync that moved aws rendered it: the storages' repos first,
		// then the held ones.
		live.Spec.Backups.PGBackRest.Repos = append([]upstreamv1beta1.PGBackRestRepo{
			{Name: "repo2", S3: &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
		}, live.Spec.Backups.PGBackRest.Repos...)
		live.Spec.Backups.PGBackRest.Global["repo2-path"] = "/team-a/backups/everest/pg/pg-uid/aws"
		live.Spec.Backups.PGBackRest.Configuration = append([]corev1.VolumeProjection{
			{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-repo2-creds"}}},
		}, live.Spec.Backups.PGBackRest.Configuration...)
		live.Status.PGBackRest.Repos = append(live.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: true})
		secrets := []client.Object{
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg-pgbackrest-repo1-creds", Namespace: repoTestNamespace}},
			// The Sync that moved aws applied repo2's credentials Secret, so
			// the Instance controls it: Apply refuses to write into an object
			// the Instance does not control.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Name: "pg-pgbackrest-repo2-creds", Namespace: repoTestNamespace,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: oecorev1.GroupVersion.String(), Kind: "Instance", Name: "pg", UID: "pg-uid", Controller: new(true),
				}},
			}},
		}
		objs := append(append(s3Storage("aws", awsParameters, nil), live, succeededBackup("pg-repo2-migration-1", "pg", "repo2")), secrets...)

		running := clusterBackup("pg-user", "pg", "repo2", pgv2.BackupRunning)
		c := newRepoTestContext(t, backupInstance("aws"), append(objs, running)...)
		cluster := &pgv2.PerconaPGCluster{}

		pausedBy, err := applyBackupSettings(c, cluster, false)

		require.NoError(t, err)
		assert.Equal(t, "pg-user", pausedBy)
		assertLiveBackups(t, live, cluster)
		assert.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, cluster.Annotations[repoPathMigrationAnnotation])
		require.NoError(t, c.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds"), "repo1 is still mounted")

		// Once pg-user has finished, repo1 is retired.
		running.Status.State = pgv2.BackupSucceeded
		c = newRepoTestContext(t, backupInstance("aws"), append(objs, running)...)
		cluster = &pgv2.PerconaPGCluster{}

		pausedBy, err = applyBackupSettings(c, cluster, false)

		require.NoError(t, err)
		assert.Empty(t, pausedBy)
		require.Len(t, cluster.Spec.Backups.PGBackRest.Repos, 1)
		assert.Equal(t, "repo2", cluster.Spec.Backups.PGBackRest.Repos[0].Name)
		assert.NotContains(t, cluster.Annotations, repoPathMigrationAnnotation)
		assert.True(t, apierrors.IsNotFound(c.Get(&corev1.Secret{}, "pg-pgbackrest-repo1-creds")))
	})

	t.Run("no migration step to hold back", func(t *testing.T) {
		t.Parallel()

		live := liveBackupCluster(`{"aws":0}`)
		running := clusterBackup("pg-user", "pg", "repo1", pgv2.BackupRunning)
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live, running)...)

		pausedBy, err := applyBackupSettings(c, &pgv2.PerconaPGCluster{}, false)

		require.NoError(t, err)
		assert.Empty(t, pausedBy, "a backup alone doesn't make Sync wait")
	})
}

func TestRepoSlotMigrationPausedWait(t *testing.T) {
	t.Parallel()

	live := adoptedLiveCluster(true)
	live.Annotations[repoSlotMapAnnotation] = `{"aws":1}`
	live.Annotations[repoPathMigrationAnnotation] = `[{"slot":0,"storage":"aws"}]`
	c := newRepoTestContext(t, backupInstance("aws"), live)

	err := repoSlotMigrationPausedWait(c, "pg-user", 0)

	require.True(t, controller.IsWaitError(err))
	assert.Equal(t, 30*time.Second, controller.GetWaitDuration(err))
	assert.Contains(t, err.Error(), "Moving backups to a new pgBackRest repository: storage aws from repo1 to repo2")
	assert.Contains(t, err.Error(), "The next step waits for the backup pg-user to finish")

	err = repoSlotMigrationPausedWait(c, "pg-user", 10*time.Second)

	require.True(t, controller.IsWaitError(err))
	assert.Equal(t, 10*time.Second, controller.GetWaitDuration(err), "a migration backup retry that is due sooner wins")
}
