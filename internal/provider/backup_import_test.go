package provider

import (
	"testing"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	apicommon "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// sampleBackupInfo is a realistic pgBackRest backup.info document: one full
// backup (db-id 1, PostgreSQL 16) and one, later, differential backup taken
// after the stanza was recreated against PostgreSQL 18 (db-id 2).
const sampleBackupInfo = `[backup:current]
20261001-120000F={"backup-timestamp-start":1696161600,"backup-timestamp-stop":1696161660,"backup-type":"full","db-id":1}
20261015-090000F_20261015-091500D={"backup-timestamp-start":1697360400,"backup-timestamp-stop":1697360450,"backup-type":"diff","db-id":2}

[db]
db-id=2
db-version="18"

[db:history]
1={"db-catalog-version":202307071,"db-control-version":1300,"db-system-id":7276153828989277206,"db-version":"16"}
2={"db-catalog-version":202507181,"db-control-version":1301,"db-system-id":1122334455667788,"db-version":"18"}
`

func TestParseBackupInfo(t *testing.T) {
	t.Parallel()

	backups, history, err := parseBackupInfo([]byte(sampleBackupInfo))
	require.NoError(t, err)

	require.Len(t, backups, 2)
	full := backups["20261001-120000F"]
	assert.Equal(t, int64(1696161600), full.TimestampStart)
	assert.Equal(t, int64(1696161660), full.TimestampStop)
	assert.Equal(t, "full", full.Type)
	assert.Equal(t, "1", full.DBID.String())

	diff := backups["20261015-090000F_20261015-091500D"]
	assert.Equal(t, "diff", diff.Type)
	assert.Equal(t, "2", diff.DBID.String())

	require.Len(t, history, 2)
	assert.Equal(t, "16", history["1"].DBVersion)
	assert.Equal(t, "18", history["2"].DBVersion)
}

func TestParseBackupInfo_IgnoresBlankLinesAndUnknownSections(t *testing.T) {
	t.Parallel()

	data := `[backup:current]
a={"backup-timestamp-start":1,"backup-timestamp-stop":2,"backup-type":"full","db-id":1}

[db]
db-id=1

[archive:current]
000000010000000000000001={"db-id":1}
`
	backups, history, err := parseBackupInfo([]byte(data))
	require.NoError(t, err)
	assert.Len(t, backups, 1)
	assert.Empty(t, history, "the [db] and [archive:current] sections are not db:history and must be ignored")
}

func TestParseBackupInfo_MalformedEntryErrors(t *testing.T) {
	t.Parallel()

	_, _, err := parseBackupInfo([]byte("[backup:current]\nbad=not-json\n"))
	require.Error(t, err)
}

func TestPgBackRestRepoPathFromInfoKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		wantPath string
		wantOK   bool
	}{
		{
			name:     "repo at the storage's root",
			key:      "backup/db/backup.info",
			wantPath: "",
			wantOK:   true,
		},
		{
			name:     "OpenEverest v1 layout: /<cluster name>/<cluster UID>",
			key:      "mycluster/5e39a7e2-7d2d-4c1a-9a9a-000000000000/backup/db/backup.info",
			wantPath: "mycluster/5e39a7e2-7d2d-4c1a-9a9a-000000000000",
			wantOK:   true,
		},
		{
			name:   "not a backup.info key",
			key:    "mycluster/5e39a7e2/archive/db/00000001.history",
			wantOK: false,
		},
		{
			name:   "similarly-named but unrelated key",
			key:    "something-else-backup/db/backup.info.bak",
			wantOK: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotPath, gotOK := pgBackRestRepoPathFromInfoKey(tt.key)
			assert.Equal(t, tt.wantOK, gotOK)
			if tt.wantOK {
				assert.Equal(t, tt.wantPath, gotPath)
			}
		})
	}
}

func testImport() *backupv1alpha1.BackupImport {
	return &backupv1alpha1.BackupImport{
		ObjectMeta: metav1.ObjectMeta{Name: "imp", Namespace: "team-a"},
		Spec: backupv1alpha1.BackupImportSpec{
			ClassRef:   apicommon.ObjectRef{Name: "pg"},
			StorageRef: apicommon.ObjectRef{Name: "my-s3"},
		},
	}
}

func TestParsePgBackRestBackupInfo(t *testing.T) {
	t.Parallel()

	imp := testImport()
	backups, err := parsePgBackRestBackupInfo(imp, "mycluster/cluster-uid", []byte(sampleBackupInfo))
	require.NoError(t, err)
	require.Len(t, backups, 2)

	byLabel := map[string]*backupv1alpha1.Backup{}
	for _, b := range backups {
		byLabel[b.Spec.Origin.External.Path] = b
	}

	full, ok := byLabel["mycluster/cluster-uid/20261001-120000F"]
	require.True(t, ok)
	assert.Equal(t, "team-a", full.Namespace)
	assert.Equal(t, backupv1alpha1.BackupOriginTypeExternal, full.Spec.Origin.Type)
	assert.Equal(t, metav1.Unix(1696161600, 0), full.Spec.Origin.External.StartedAt)
	assert.Equal(t, metav1.Unix(1696161660, 0), full.Spec.Origin.External.CompletedAt)
	assert.Equal(t, "16", full.Spec.Origin.External.SourceMetadata.EngineVersion)
	assert.Equal(t, "full", full.Spec.Origin.External.SourceMetadata.BackupType)
	assert.Equal(t, "pg", full.Spec.ClassRef.Name)
	assert.Equal(t, "my-s3", full.Spec.StorageRef.Name)
	assert.Equal(t, backupv1alpha1.BackupDeletionPolicyRetain, full.Spec.DeletionPolicy)
	assert.Equal(t, importBackupName("my-s3", "mycluster/cluster-uid/20261001-120000F"), full.Name)

	diff, ok := byLabel["mycluster/cluster-uid/20261015-090000F_20261015-091500D"]
	require.True(t, ok)
	assert.Equal(t, "18", diff.Spec.Origin.External.SourceMetadata.EngineVersion)
	assert.Equal(t, "diff", diff.Spec.Origin.External.SourceMetadata.BackupType)
}

func TestParsePgBackRestBackupInfo_RepoAtStorageRoot(t *testing.T) {
	t.Parallel()

	imp := testImport()
	backups, err := parsePgBackRestBackupInfo(imp, "", []byte(sampleBackupInfo))
	require.NoError(t, err)
	require.Len(t, backups, 2)
	for _, b := range backups {
		assert.NotContains(t, b.Spec.Origin.External.Path, "//", "an empty repo path must not leave a leading slash before the label")
	}
}

func TestImportBackupName_DeterministicAndDistinct(t *testing.T) {
	t.Parallel()

	a1 := importBackupName("storage-a", "mycluster/uid/20261001-120000F")
	a2 := importBackupName("storage-a", "mycluster/uid/20261001-120000F")
	assert.Equal(t, a1, a2, "same inputs must yield the same name")

	b := importBackupName("storage-b", "mycluster/uid/20261001-120000F")
	assert.NotEqual(t, a1, b, "different storages must yield different names")

	c := importBackupName("storage-a", "mycluster/uid/20261015-090000F_20261015-091500D")
	assert.NotEqual(t, a1, c, "different paths must yield different names")
}
