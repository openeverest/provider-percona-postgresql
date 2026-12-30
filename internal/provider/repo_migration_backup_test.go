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

	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// migratingCluster returns the cluster of an Instance adopted from v1 with
// two storages: a moved from repo1 to repo3, b from repo2 to repo4. The
// provider renders the storages' new repos first, so repo3 is the operator's
// replica-create repo, and every repo has its stanza.
func migratingCluster(changes ...func(*pgv2.PerconaPGCluster)) *pgv2.PerconaPGCluster {
	cluster := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg",
			Namespace: repoTestNamespace,
			Annotations: map[string]string{
				repoSlotMapAnnotation:       `{"a":2,"b":3}`,
				repoPathMigrationAnnotation: `[{"slot":0,"storage":"a"},{"slot":1,"storage":"b"}]`,
			},
		},
		Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{
			Enabled: new(true),
			PGBackRest: pgv2.PGBackRestArchive{Repos: []upstreamv1beta1.PGBackRestRepo{
				{Name: "repo3"}, {Name: "repo4"}, {Name: "repo1"}, {Name: "repo2"},
			}},
		}},
		Status: pgv2.PerconaPGClusterStatus{
			State: pgv2.AppStateReady,
			PGBackRest: &upstreamv1beta1.PGBackRestStatus{Repos: []upstreamv1beta1.RepoStatus{
				{Name: "repo1", StanzaCreated: true},
				{Name: "repo2", StanzaCreated: true},
				{Name: "repo3", StanzaCreated: true},
				{Name: "repo4", StanzaCreated: true},
			}},
		},
	}
	for _, change := range changes {
		change(cluster)
	}
	return cluster
}

// migrationBackups returns the PerconaPGBackups the provider took to complete
// repo slot migrations.
func migrationBackups(t *testing.T, c *controller.Context) []pgv2.PerconaPGBackup {
	t.Helper()
	backups, err := listRepoMigrationBackups(c)
	require.NoError(t, err)
	return backups
}

// endBackup sets the state the operator reports for the backup name, ended at.
func endBackup(t *testing.T, c *controller.Context, name string, state pgv2.PGBackupState, at time.Time) {
	t.Helper()
	b := &pgv2.PerconaPGBackup{}
	require.NoError(t, c.Get(b, name))
	completed := metav1.NewTime(at)
	b.Status.State = state
	b.Status.CompletedAt = &completed
	if state == pgv2.BackupFailed {
		b.Status.Error = "repo4: access denied"
	}
	require.NoError(t, c.Client().Update(c.Context(), b))
}

func TestEnsureRepoMigrationBackups(t *testing.T) {
	t.Parallel()

	t.Run("backs up the new repo the operator does not, once", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("a", "b"), migratingCluster())
		// The API keeps times to the second.
		now := time.Now().Truncate(time.Second)

		retryIn, _, err := ensureRepoMigrationBackups(c, now)
		require.NoError(t, err)
		assert.Zero(t, retryIn)

		// Only repo4: repo3 is the operator's replica-create repo, and repo1
		// and repo2 are retiring.
		backups := migrationBackups(t, c)
		require.Len(t, backups, 1)
		b := backups[0]
		assert.Equal(t, "pg-repo4-migration-1", b.Name)
		assert.Equal(t, "pg", b.Spec.PGCluster)
		assert.Equal(t, "repo4", safeDerefString(b.Spec.RepoName))
		assert.Equal(t, []string{"--type=full"}, b.Spec.Options)
		assert.Equal(t, map[string]string{labelRepoMigrationBackup: "repo4", labelRepoMigrationBackupAttempt: "1"}, b.Labels)
		require.Len(t, b.OwnerReferences, 1)
		assert.Equal(t, "Instance", b.OwnerReferences[0].Kind)
		assert.True(t, *b.OwnerReferences[0].Controller)

		// The next reconciles find it.
		for range 2 {
			_, _, err = ensureRepoMigrationBackups(c, now)
			require.NoError(t, err)
		}
		assert.Len(t, migrationBackups(t, c), 1)

		// It completes the migration: nothing more is taken.
		endBackup(t, c, "pg-repo4-migration-1", pgv2.BackupSucceeded, now)
		retryIn, _, err = ensureRepoMigrationBackups(c, now.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, retryIn)
		assert.Len(t, migrationBackups(t, c), 1)
	})

	t.Run("retries a failed backup with a growing backoff", func(t *testing.T) {
		t.Parallel()

		c := newRepoTestContext(t, backupInstance("a", "b"), migratingCluster())
		// The API keeps times to the second.
		now := time.Now().Truncate(time.Second)
		_, _, err := ensureRepoMigrationBackups(c, now)
		require.NoError(t, err)
		endBackup(t, c, "pg-repo4-migration-1", pgv2.BackupFailed, now)

		// Not before a minute has passed.
		retryIn, waitingFor, err := ensureRepoMigrationBackups(c, now.Add(20*time.Second))
		require.NoError(t, err)
		assert.Equal(t, 40*time.Second, retryIn)
		assert.Contains(t, waitingFor, "storage b from repo2 to repo4 (the backup pg-repo4-migration-1 of repo4 failed: repo4: access denied; "+
			"it is retried after "+now.Add(time.Minute).UTC().Format(time.RFC3339)+")")
		assert.Len(t, migrationBackups(t, c), 1)

		_, _, err = ensureRepoMigrationBackups(c, now.Add(time.Minute))
		require.NoError(t, err)
		backups := migrationBackups(t, c)
		require.Len(t, backups, 2)
		assert.Equal(t, "2", backups[1].Labels[labelRepoMigrationBackupAttempt])
		assert.Equal(t, "pg-repo4-migration-2", backups[1].Name)

		// The second failure waits twice as long.
		endBackup(t, c, "pg-repo4-migration-2", pgv2.BackupFailed, now.Add(2*time.Minute))
		retryIn, _, err = ensureRepoMigrationBackups(c, now.Add(3*time.Minute))
		require.NoError(t, err)
		assert.Equal(t, time.Minute, retryIn)
		assert.Len(t, migrationBackups(t, c), 2)
	})

	tests := []struct {
		name    string
		cluster *pgv2.PerconaPGCluster
		objs    []client.Object
	}{
		{
			name: "not before the new repo has its stanza",
			cluster: migratingCluster(func(cluster *pgv2.PerconaPGCluster) {
				cluster.Status.PGBackRest.Repos[3].StanzaCreated = false
			}),
		},
		{
			name:    "not while the cluster is initializing",
			cluster: migratingCluster(func(cluster *pgv2.PerconaPGCluster) { cluster.Status.State = pgv2.AppStateInit }),
		},
		{
			name:    "not once the new repo has a backup",
			cluster: migratingCluster(),
			objs:    []client.Object{succeededBackup("pg-backup-b", "pg", "repo4")},
		},
		{
			name:    "not while another backup of the new repo is under way",
			cluster: migratingCluster(),
			objs: []client.Object{&pgv2.PerconaPGBackup{
				ObjectMeta: metav1.ObjectMeta{Name: "pg-backup-b", Namespace: repoTestNamespace},
				Spec:       pgv2.PerconaPGBackupSpec{PGCluster: "pg", RepoName: new("repo4")},
				Status:     pgv2.PerconaPGBackupStatus{State: pgv2.BackupRunning},
			}},
		},
		{
			name: "not for a storage that waits for a slot",
			cluster: migratingCluster(func(cluster *pgv2.PerconaPGCluster) {
				cluster.Annotations[repoSlotMapAnnotation] = `{"a":2,"b":1}`
			}),
		},
		{
			name: "not once the migrations are done",
			cluster: migratingCluster(func(cluster *pgv2.PerconaPGCluster) {
				delete(cluster.Annotations, repoPathMigrationAnnotation)
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newRepoTestContext(t, backupInstance("a", "b"), append(tt.objs, tt.cluster)...)

			retryIn, _, err := ensureRepoMigrationBackups(c, time.Now())
			require.NoError(t, err)
			assert.Zero(t, retryIn)
			assert.Empty(t, migrationBackups(t, c))
		})
	}
}

func TestMirrorSkipsRepoMigrationBackups(t *testing.T) {
	t.Parallel()

	c := newRepoTestContext(t, backupInstance("a", "b"), migratingCluster())
	_, _, err := ensureRepoMigrationBackups(c, time.Now())
	require.NoError(t, err)
	backups := migrationBackups(t, c)
	require.Len(t, backups, 1)

	got, err := (&Provider{}).Mirror(t.Context(), c.Client(), &backups[0])
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestSyncOutcome(t *testing.T) {
	t.Parallel()

	configErr := &controller.BackupConfigError{Reason: "SlotAssignmentFailed", Message: "no repo slot assigned"}
	assert.Equal(t, error(configErr), syncOutcome(configErr, time.Minute, "retrying"))
	assert.NoError(t, syncOutcome(nil, 0, ""))

	err := syncOutcome(nil, 40*time.Second, "the backup pg-repo4-migration-1 of repo4 failed")
	require.True(t, controller.IsWaitError(err))
	assert.Equal(t, 40*time.Second, controller.GetWaitDuration(err))
	assert.Contains(t, err.Error(), "the backup pg-repo4-migration-1 of repo4 failed")
}
