package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"path"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	backupv1alpha1 "github.com/openeverest/openeverest/api/v2/backup/v1alpha1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-percona-postgresql/internal/openeverestcompat"
)

// Compile-time interface check.
var _ controller.BackupImporter = (*Provider)(nil)

// pgBackRestBackupInfoKeySuffix is the object-key suffix of a pgBackRest
// repository's backup.info metadata file, under the operator's stanza "db"
// (pgBackRestStanza): "backup/<stanza>/backup.info". The directory holding
// it (minus this suffix) is the repository path, the value a repo's
// "repoN-path" option is configured with.
const pgBackRestBackupInfoKeySuffix = "backup/" + pgBackRestStanza + "/backup.info"

// maxBackupInfoSize caps how much of a backup.info file is read. These files
// list every backup set in the repository and grow with history, but stay
// small (a few KB per entry) for any realistic number of backups.
const maxBackupInfoSize = 4 << 20 // 4 MiB

// pgBackRestBackupEntry is one entry of a backup.info file's
// "[backup:current]" section: a backup set label (the INI key, e.g.
// "20261001-120000F") mapped to this JSON object.
type pgBackRestBackupEntry struct {
	// TimestampStart is the backup's start time, Unix seconds.
	TimestampStart int64 `json:"backup-timestamp-start"`
	// TimestampStop is the backup's completion time, Unix seconds.
	TimestampStop int64 `json:"backup-timestamp-stop"`
	// Type is the pgBackRest backup type: "full", "diff" or "incr".
	Type string `json:"backup-type"`
	// DBID keys into the file's "[db:history]" section to resolve the
	// PostgreSQL version the backup was taken of.
	DBID json.Number `json:"db-id"`
}

// pgBackRestDBHistoryEntry is one entry of a backup.info file's
// "[db:history]" section: a db-id (the INI key) mapped to this JSON object.
type pgBackRestDBHistoryEntry struct {
	// DBVersion is the PostgreSQL major version, e.g. "16".
	DBVersion string `json:"db-version"`
}

// ImportBackups implements controller.BackupImporter. It lists storage,
// finds every pgBackRest repository by its "backup/db/backup.info" metadata
// file (the operator's stanza is always "db"), parses it, and returns one
// External Backup per backup set recorded there. This also discovers
// repositories laid out by OpenEverest v1 (path "/<cluster
// name>/<cluster UID>") and by any other tool or cluster that wrote under
// the storage with the same stanza name.
func (p *Provider) ImportBackups(
	ctx context.Context,
	imp *backupv1alpha1.BackupImport,
	storage *backupv1alpha1.BackupStorage,
) (controller.BackupImportExecutionStatus, error) {
	l := log.FromContext(ctx).WithValues("backupImport", imp.Name, "storage", storage.Name)

	s3c, err := openeverestcompat.NewS3Client(ctx, p.client, storage)
	if err != nil {
		return controller.BackupImportExecutionStatus{}, fmt.Errorf("build S3 client: %w", err)
	}

	bucket := storage.Spec.Location.ObjectStore.Bucket
	// Backup paths are relative to the storage's location.
	var prefix string
	if storage.Spec.Location.ObjectStore.Prefix != "" {
		prefix = storage.Spec.Location.ObjectStore.Prefix + "/"
	}

	var backups []*backupv1alpha1.Backup

	paginator := s3.NewListObjectsV2Paginator(s3c, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})

	for paginator.HasMorePages() {
		page, perr := paginator.NextPage(ctx)
		if perr != nil {
			return controller.BackupImportExecutionStatus{}, fmt.Errorf("list objects in bucket %q: %w", bucket, perr)
		}

		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			repoPath, ok := pgBackRestRepoPathFromInfoKey(strings.TrimPrefix(key, prefix))
			if !ok {
				continue
			}

			data, gerr := getBackupInfoObject(ctx, s3c, bucket, key)
			if gerr != nil {
				return controller.BackupImportExecutionStatus{}, fmt.Errorf("read %q: %w", key, gerr)
			}

			found, perr := parsePgBackRestBackupInfo(imp, repoPath, data)
			if perr != nil {
				l.Error(perr, "skipping unparseable backup.info", "key", key)
				continue
			}

			backups = append(backups, found...)
		}
	}

	l.Info("discovered pgBackRest backups", "count", len(backups))
	return controller.BackupImportExecutionStatus{
		Backups: backups,
		State:   backupv1alpha1.BackupImportStateSucceeded,
	}, nil
}

// pgBackRestRepoPathFromInfoKey returns the repository path encoded in key,
// a storage-prefix-relative object key, when key is a "backup/db/backup.info"
// metadata file: "" when the repository sits at the storage's root, or the
// directory holding "backup/db/backup.info" otherwise. ok is false for any
// other key.
func pgBackRestRepoPathFromInfoKey(key string) (repoPath string, ok bool) {
	switch {
	case key == pgBackRestBackupInfoKeySuffix:
		return "", true
	case strings.HasSuffix(key, "/"+pgBackRestBackupInfoKeySuffix):
		return strings.TrimSuffix(key, "/"+pgBackRestBackupInfoKeySuffix), true
	default:
		return "", false
	}
}

// getBackupInfoObject reads the full contents of a single backup.info object.
func getBackupInfoObject(ctx context.Context, s3c *s3.Client, bucket, key string) ([]byte, error) {
	resp, err := s3c.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck // read-only body close
	return io.ReadAll(io.LimitReader(resp.Body, maxBackupInfoSize))
}

// parsePgBackRestBackupInfo decodes a single backup.info document and builds
// the external Backup CR for every backup set it records, carrying the
// import's classRef/storageRef and a deterministic name so re-running
// discovery never duplicates.
func parsePgBackRestBackupInfo(imp *backupv1alpha1.BackupImport, repoPath string, data []byte) ([]*backupv1alpha1.Backup, error) {
	entries, history, err := parseBackupInfo(data)
	if err != nil {
		return nil, fmt.Errorf("parse backup.info: %w", err)
	}

	backups := make([]*backupv1alpha1.Backup, 0, len(entries))
	for label, entry := range entries {
		var dbVersion string
		if h, ok := history[entry.DBID.String()]; ok {
			dbVersion = h.DBVersion
		}

		backupPath := path.Join(repoPath, label)
		backups = append(backups, &backupv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      importBackupName(imp.Spec.StorageRef.Name, backupPath),
				Namespace: imp.Namespace,
			},
			Spec: backupv1alpha1.BackupSpec{
				Origin: backupv1alpha1.BackupOrigin{
					Type: backupv1alpha1.BackupOriginTypeExternal,
					External: &backupv1alpha1.BackupOriginExternal{
						Path:        backupPath,
						StartedAt:   metav1.Unix(entry.TimestampStart, 0),
						CompletedAt: metav1.Unix(entry.TimestampStop, 0),
						SourceMetadata: &backupv1alpha1.BackupSourceMetadata{
							EngineVersion: dbVersion,
							BackupType:    entry.Type,
						},
					},
				},
				ClassRef:       imp.Spec.ClassRef,
				StorageRef:     imp.Spec.StorageRef,
				DeletionPolicy: backupv1alpha1.BackupDeletionPolicyRetain,
			},
		})
	}

	// Map iteration order is randomized; sort for a deterministic result.
	sort.Slice(backups, func(i, j int) bool { return backups[i].Name < backups[j].Name })

	return backups, nil
}

// parseBackupInfo decodes a pgBackRest backup.info file: an INI file whose
// "[backup:current]" section maps each backup set label to a JSON object
// describing it, and whose "[db:history]" section maps each db-id pgBackRest
// has seen to a JSON object naming the PostgreSQL version of that id. Every
// other section is ignored.
func parseBackupInfo(data []byte) (map[string]pgBackRestBackupEntry, map[string]pgBackRestDBHistoryEntry, error) {
	backups := map[string]pgBackRestBackupEntry{}
	history := map[string]pgBackRestDBHistoryEntry{}

	var section string
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), maxBackupInfoSize)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.TrimSuffix(strings.TrimPrefix(line, "["), "]")
			continue
		}

		idx := strings.Index(line, "=")
		if idx < 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		value := strings.TrimSpace(line[idx+1:])

		switch section {
		case "backup:current":
			var e pgBackRestBackupEntry
			if err := json.Unmarshal([]byte(value), &e); err != nil {
				return nil, nil, fmt.Errorf("backup set %q: %w", key, err)
			}
			backups[key] = e
		case "db:history":
			var h pgBackRestDBHistoryEntry
			if err := json.Unmarshal([]byte(value), &h); err != nil {
				return nil, nil, fmt.Errorf("db history %q: %w", key, err)
			}
			history[key] = h
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}

	return backups, history, nil
}

// importBackupName derives a deterministic Backup CR name from the (storage,
// path) pair so re-running discovery never creates duplicates. The name is
// "import-" followed by a 64-bit FNV-1a hash rendered as 16 hex digits, which
// is stable, DNS-safe, and collision-resistant for practical bucket sizes.
func importBackupName(storageName, path string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(storageName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(path))
	return fmt.Sprintf("import-%016x", h.Sum64())
}
