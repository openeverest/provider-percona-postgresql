package provider

import (
	"testing"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	apicommon "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// externalBackup returns an External-origin Backup CR on storage, whose
// pgBackRest repo path and backup set label are encoded in path (as
// ImportBackups lays it out: "<repoPath>/<label>").
func externalBackup(name, storage, path string) *backupv1alpha1.Backup {
	return &backupv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: repoTestNamespace},
		Spec: backupv1alpha1.BackupSpec{
			Origin: backupv1alpha1.BackupOrigin{
				Type:     backupv1alpha1.BackupOriginTypeExternal,
				External: &backupv1alpha1.BackupOriginExternal{Path: path},
			},
			ClassRef:       apicommon.ObjectRef{Name: "pg"},
			StorageRef:     apicommon.ObjectRef{Name: storage},
			DeletionPolicy: backupv1alpha1.BackupDeletionPolicyRetain,
		},
	}
}

func TestResolveExternalSource(t *testing.T) {
	t.Parallel()

	t.Run("splits the repo path and label, joined under the storage's prefix", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("b1", "aws", "mycluster/cluster-uid/20261001-120000F")
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), backup)...)

		bs, repoPath, label, pending, err := resolveExternalSource(c, backup)

		require.NoError(t, err)
		require.Nil(t, pending)
		require.NotNil(t, bs)
		assert.Equal(t, "aws", bs.Name)
		assert.Equal(t, "team-a/mycluster/cluster-uid", repoPath)
		assert.Equal(t, "20261001-120000F", label)
	})

	t.Run("a repo at the storage's root has no directory component", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("b1", "aws", "20261001-120000F")
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), backup)...)

		_, repoPath, label, pending, err := resolveExternalSource(c, backup)

		require.NoError(t, err)
		require.Nil(t, pending)
		assert.Equal(t, "team-a", repoPath)
		assert.Equal(t, "20261001-120000F", label)
	})

	t.Run("missing origin.external.path fails", func(t *testing.T) {
		t.Parallel()

		backup := &backupv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: repoTestNamespace},
			Spec: backupv1alpha1.BackupSpec{
				Origin:     backupv1alpha1.BackupOrigin{Type: backupv1alpha1.BackupOriginTypeExternal},
				StorageRef: apicommon.ObjectRef{Name: "aws"},
			},
		}
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), backup)...)

		_, _, _, pending, err := resolveExternalSource(c, backup)

		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, backupv1alpha1.RestoreStateFailed, pending.State)
	})

	t.Run("missing BackupStorage waits", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("b1", "gone", "mycluster/uid/20261001-120000F")
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), backup)...)

		_, _, _, pending, err := resolveExternalSource(c, backup)

		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, backupv1alpha1.RestoreStatePending, pending.State)
	})
}

func TestEnsureExternalBackupRepo(t *testing.T) {
	t.Parallel()

	t.Run("adds a repo in the first free slot and applies its credentials", func(t *testing.T) {
		t.Parallel()

		live := liveBackupCluster(`{"aws":0,"gone":1}`) // repo1=aws (slot 0), repo2=gone (slot 1): both occupied.
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, append(s3Storage("external-storage", awsParameters, nil), live)...)

		bs, err := c.BackupStorage("external-storage")
		require.NoError(t, err)

		repoName, pending, err := ensureExternalBackupRepo(c, bs, "team-a/mycluster/uid")
		require.NoError(t, err)
		require.Nil(t, pending)
		assert.Equal(t, "repo3", repoName, "repo1 and repo2 are occupied; the next free slot is repo3")

		updated := &pgv2.PerconaPGCluster{}
		require.NoError(t, c.Client().Get(c.Context(), client.ObjectKey{Namespace: repoTestNamespace, Name: "pg"}, updated))
		require.Len(t, updated.Spec.Backups.PGBackRest.Repos, 3)
		assert.Equal(t, "repo3", updated.Spec.Backups.PGBackRest.Repos[2].Name)
		assert.Equal(t, "backups", updated.Spec.Backups.PGBackRest.Repos[2].S3.Bucket)
		assert.Equal(t, "/team-a/mycluster/uid", updated.Spec.Backups.PGBackRest.Global["repo3-path"])
		assert.Contains(t, secretNamesOf(updated.Spec.Backups.PGBackRest.Configuration), pgBackRestCredentialSecretName("pg", "repo3"))

		var secret corev1.Secret
		require.NoError(t, c.Client().Get(c.Context(), client.ObjectKey{
			Namespace: repoTestNamespace, Name: pgBackRestCredentialSecretName("pg", "repo3"),
		}, &secret))
	})

	t.Run("reuses an existing repo for the same bucket and path", func(t *testing.T) {
		t.Parallel()

		// A cluster with a single repo (repo1, for "aws") plus repo2 already
		// pointing at this very external backup's bucket and path, as if a
		// previous reconcile had added it.
		live := &pgv2.PerconaPGCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pg",
				Namespace:   repoTestNamespace,
				Annotations: map[string]string{repoSlotMapAnnotation: `{"aws":0}`},
			},
			Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{PGBackRest: pgv2.PGBackRestArchive{
				Repos: []upstreamv1beta1.PGBackRestRepo{
					{Name: "repo1", S3: &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
					{Name: "repo2", S3: &upstreamv1beta1.RepoS3{Bucket: "backups", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
				},
				Global: map[string]string{
					"repo1-path": "/team-a/backups/everest/pg/pg-uid/aws",
					"repo2-path": "/team-a/mycluster/uid",
				},
			}}},
		}

		in := backupInstance("aws")
		c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), live)...)

		bs, err := c.BackupStorage("aws")
		require.NoError(t, err)

		repoName, pending, err := ensureExternalBackupRepo(c, bs, "team-a/mycluster/uid")
		require.NoError(t, err)
		require.Nil(t, pending)
		assert.Equal(t, "repo2", repoName)

		updated := &pgv2.PerconaPGCluster{}
		require.NoError(t, c.Client().Get(c.Context(), client.ObjectKey{Namespace: repoTestNamespace, Name: "pg"}, updated))
		assert.Len(t, updated.Spec.Backups.PGBackRest.Repos, 2, "no new repo must be added when one already matches")
	})

	t.Run("matches the endpoint when two stores share a bucket and path and all slots are occupied", func(t *testing.T) {
		t.Parallel()

		live := liveBackupCluster(`{"gateway":0,"aws":1,"c":2,"d":3}`)
		archive := &live.Spec.Backups.PGBackRest
		archive.Repos[0].S3.Endpoint = "gateway.example.com:9000"
		archive.Repos[1].S3.Bucket = "backups"
		archive.Global["repo1-path"] = "/team-a/mycluster/uid"
		archive.Global["repo2-path"] = "/team-a/mycluster/uid"
		archive.Repos = append(archive.Repos,
			upstreamv1beta1.PGBackRestRepo{Name: "repo3", S3: &upstreamv1beta1.RepoS3{Bucket: "other-c"}},
			upstreamv1beta1.PGBackRestRepo{Name: "repo4", S3: &upstreamv1beta1.RepoS3{Bucket: "other-d"}},
		)
		c := newRepoTestContext(t, backupInstance("aws"), append(s3Storage("aws", awsParameters, nil), live)...)
		bs, err := c.BackupStorage("aws")
		require.NoError(t, err)

		repoName, pending, err := ensureExternalBackupRepo(c, bs, "team-a/mycluster/uid")
		require.NoError(t, err)
		require.Nil(t, pending)
		assert.Equal(t, "repo2", repoName)
	})

	t.Run("fails when every repo slot is occupied", func(t *testing.T) {
		t.Parallel()

		live := liveBackupCluster(`{"aws":0,"b":1,"c":2,"d":3}`)
		live.Spec.Backups.PGBackRest.Repos = []upstreamv1beta1.PGBackRestRepo{
			{Name: "repo1", S3: &upstreamv1beta1.RepoS3{Bucket: "backups"}},
			{Name: "repo2", S3: &upstreamv1beta1.RepoS3{Bucket: "backups"}},
			{Name: "repo3", S3: &upstreamv1beta1.RepoS3{Bucket: "backups"}},
			{Name: "repo4", S3: &upstreamv1beta1.RepoS3{Bucket: "backups"}},
		}
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), live)...)

		bs, err := c.BackupStorage("aws")
		require.NoError(t, err)

		_, pending, err := ensureExternalBackupRepo(c, bs, "mycluster/uid")
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, backupv1alpha1.RestoreStateFailed, pending.State)
	})

	t.Run("the cluster not existing yet returns a placeholder without patching anything", func(t *testing.T) {
		t.Parallel()

		in := backupInstance("aws")
		c := newRepoTestContext(t, in, s3Storage("aws", awsParameters, nil)...)

		bs, err := c.BackupStorage("aws")
		require.NoError(t, err)

		repoName, pending, err := ensureExternalBackupRepo(c, bs, "mycluster/uid")
		require.NoError(t, err)
		require.Nil(t, pending)
		assert.Equal(t, "repo1", repoName)
	})
}

// secretNamesOf returns the Secret names projected by configuration.
func secretNamesOf(configuration []corev1.VolumeProjection) []string {
	names := make([]string, 0, len(configuration))
	for _, p := range configuration {
		if p.Secret != nil {
			names = append(names, p.Secret.Name)
		}
	}
	return names
}

func TestResolveBackupSource_External(t *testing.T) {
	t.Parallel()

	mkRestore := func(instanceName, backupName string) *backupv1alpha1.Restore {
		return &backupv1alpha1.Restore{
			ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: repoTestNamespace},
			Spec: backupv1alpha1.RestoreSpec{
				InstanceRef: apicommon.ObjectRef{Name: instanceName},
				DataSource: backupv1alpha1.DataSource{
					Type:   backupv1alpha1.DataSourceTypeBackup,
					Backup: &backupv1alpha1.DataSourceBackup{BackupRef: apicommon.ObjectRef{Name: backupName}},
				},
			},
		}
	}

	t.Run("restoring into an existing cluster adds a repo and pins the backup set", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("ext1", "aws", "mycluster/uid/20261001-120000F")
		// liveBackupCluster already occupies repo1 (aws) and repo2 (a
		// dropped storage); the next free slot is repo3.
		live := liveBackupCluster(`{"aws":0}`)
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), backup, live)...)

		repoName, options, pending, err := resolveBackupSource(c, mkRestore("pg", "ext1"), nil)

		require.NoError(t, err)
		require.Nil(t, pending)
		require.NotNil(t, repoName)
		assert.Equal(t, "repo3", *repoName)
		assert.Equal(t, []string{"--set=20261001-120000F", "--type=immediate"}, options)
	})

	t.Run("a failed source Backup is rejected", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("ext1", "aws", "mycluster/uid/20261001-120000F")
		backup.Status.State = backupv1alpha1.BackupStateFailed
		in := backupInstance("aws")
		c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), backup)...)

		_, _, pending, err := resolveBackupSource(c, mkRestore("pg", "ext1"), nil)

		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, backupv1alpha1.RestoreStateFailed, pending.State)
	})

	t.Run("seeding a brand new Instance only validates, without touching any cluster", func(t *testing.T) {
		t.Parallel()

		backup := externalBackup("ext1", "aws", "mycluster/uid/20261001-120000F")
		in := backupInstance("aws")
		in.Name = "new-pg"
		in.Spec.DataSource = &backupv1alpha1.DataSource{
			Type:   backupv1alpha1.DataSourceTypeBackup,
			Backup: &backupv1alpha1.DataSourceBackup{BackupRef: apicommon.ObjectRef{Name: "ext1"}},
		}
		c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), backup)...)

		seeding := &backupv1alpha1.Restore{
			ObjectMeta: metav1.ObjectMeta{Name: "new-pg" + controller.DataSourceRestoreNameSuffix, Namespace: repoTestNamespace},
			Spec: backupv1alpha1.RestoreSpec{
				InstanceRef: apicommon.ObjectRef{Name: "new-pg"},
				DataSource:  *in.Spec.DataSource,
			},
		}

		repoName, options, pending, err := resolveBackupSource(c, seeding, nil)

		require.NoError(t, err)
		require.Nil(t, pending)
		require.NotNil(t, repoName)
		assert.Empty(t, options, "the seeding path discards these options; buildExternalDataSourceBootstrap computes its own")

		var cluster pgv2.PerconaPGCluster
		err = c.Client().Get(c.Context(), client.ObjectKey{Namespace: repoTestNamespace, Name: "new-pg"}, &cluster)
		assert.True(t, apierrors.IsNotFound(err), "no PerconaPGCluster must be created as a side effect")
	})
}

func TestBuildExternalDataSourceBootstrap(t *testing.T) {
	t.Parallel()

	backup := externalBackup("ext1", "aws", "mycluster/uid/20261001-120000F")
	in := backupInstance("aws")
	in.Name = "new-pg"
	c := newRepoTestContext(t, in, append(s3Storage("aws", awsParameters, nil), backup)...)

	bootstrap, pending, err := buildExternalDataSourceBootstrap(c, backup)

	require.NoError(t, err)
	require.Nil(t, pending)
	require.NotNil(t, bootstrap)
	require.NotNil(t, bootstrap.DataSource.PGBackRest)
	assert.Equal(t, "repo1", bootstrap.DataSource.PGBackRest.Repo.Name)
	assert.Equal(t, "backups", bootstrap.DataSource.PGBackRest.Repo.S3.Bucket)
	assert.Equal(t, "db", bootstrap.DataSource.PGBackRest.Stanza)
	assert.Equal(t, []string{"--set=20261001-120000F", "--type=immediate"}, bootstrap.DataSource.PGBackRest.Options)
	assert.Equal(t, "/team-a/mycluster/uid", bootstrap.DataSource.PGBackRest.Global["repo1-path"])
	require.NotNil(t, bootstrap.CredentialSecret)
	assert.Equal(t, "new-pg-pgbackrest-datasource-creds", bootstrap.CredentialSecret.Name)

	var cluster pgv2.PerconaPGCluster
	err = c.Client().Get(c.Context(), client.ObjectKey{Namespace: repoTestNamespace, Name: "new-pg"}, &cluster)
	assert.True(t, apierrors.IsNotFound(err), "the ad hoc repo must not be registered on any cluster")
}
