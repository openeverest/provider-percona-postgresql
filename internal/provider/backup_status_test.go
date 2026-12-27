package provider

import (
	"testing"
	"time"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var pitrBase = time.Date(2026, 7, 30, 12, 0, 0, 0, time.UTC)

// mkOpBackup builds a Succeeded operator backup on repo1 completed at
// base+offset. restorable sets status.latestRestorableTime to one hour past
// completion.
func mkOpBackup(name string, offset time.Duration, restorable bool) pgv2.PerconaPGBackup {
	completed := metav1.NewTime(pitrBase.Add(offset))
	repo := "repo1"
	b := pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "everest"},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: "pg-prod",
			RepoName:  &repo,
		},
		Status: pgv2.PerconaPGBackupStatus{
			State:       pgv2.BackupSucceeded,
			CompletedAt: &completed,
		},
	}
	if restorable {
		t := metav1.NewTime(pitrBase.Add(offset + time.Hour))
		b.Status.LatestRestorableTime = pgv2.PITRestoreDateTime{Time: &t}
	}
	return b
}

func TestPITRWindow_NoBackups(t *testing.T) {
	t.Parallel()

	got := pitrWindow(nil, true)
	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateUnavailable, got.State)
	assert.Equal(t, pitrReasonNoBackups, got.Reason)
	assert.Nil(t, got.EarliestRestorableTime)
}

func TestPITRWindow_SpansAllBackups(t *testing.T) {
	t.Parallel()

	got := pitrWindow([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, true),
		mkOpBackup("b2", time.Hour, true),
		mkOpBackup("b3", 2*time.Hour, true),
	}, true)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateAvailable, got.State)
	// Earliest is the oldest backup's completion; latest comes from the newest.
	assert.Equal(t, pitrBase, got.EarliestRestorableTime.Time)
	assert.Equal(t, pitrBase.Add(3*time.Hour), got.LatestRestorableTime.Time)
}

// The operator refreshes latestRestorableTime on backups of the repo, so in
// the interval before a brand-new backup has been stamped the maximum across
// all backups is the correct end of the window.
func TestPITRWindow_NewestBackupNotYetStamped(t *testing.T) {
	t.Parallel()

	got := pitrWindow([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, true),
		mkOpBackup("b2", time.Hour, false),
	}, true)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateAvailable, got.State)
	assert.Equal(t, pitrBase.Add(time.Hour), got.LatestRestorableTime.Time)
}

func TestPITRWindow_NoRestorableTimeYet(t *testing.T) {
	t.Parallel()

	got := pitrWindow([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, false),
	}, true)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateUnavailable, got.State)
	assert.Equal(t, pitrReasonNoBackups, got.Reason)
	assert.Nil(t, got.LatestRestorableTime)
}

// PITRestoreDateTime decodes a JSON null as the zero time, which is no end.
func TestPITRWindow_ZeroRestorableTimeIsUnset(t *testing.T) {
	t.Parallel()

	b := mkOpBackup("b1", 0, false)
	zero := metav1.NewTime(time.Time{})
	b.Status.LatestRestorableTime = pgv2.PITRestoreDateTime{Time: &zero}

	got := pitrWindow([]pgv2.PerconaPGBackup{b}, true)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateUnavailable, got.State)
	assert.Nil(t, got.LatestRestorableTime)
}

// Without tracking nothing will ever publish an end, so the reason says why
// rather than suggesting the window is merely late.
func TestPITRWindow_NotTracked(t *testing.T) {
	t.Parallel()

	got := pitrWindow([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, false),
	}, false)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateUnavailable, got.State)
	assert.Equal(t, pitrReasonNotTracked, got.Reason)
	assert.Contains(t, got.Message, minRestorableTimeOperatorVersion)
	assert.Nil(t, got.LatestRestorableTime)
}

// A time published while tracking was on still bounds WAL the repo holds.
func TestPITRWindow_KeepsTimeStampedBeforeTrackingWentOff(t *testing.T) {
	t.Parallel()

	got := pitrWindow([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, true),
	}, false)

	require.NotNil(t, got)
	assert.Equal(t, corev1alpha1.PITRStateAvailable, got.State)
	assert.Equal(t, pitrBase.Add(time.Hour), got.LatestRestorableTime.Time)
}

func TestCollectRepoBackups_FiltersAndSorts(t *testing.T) {
	t.Parallel()

	other := mkOpBackup("other-cluster", 0, true)
	other.Spec.PGCluster = "pg-staging"

	otherRepo := "repo2"
	otherStorage := mkOpBackup("other-repo", 0, true)
	otherStorage.Spec.RepoName = &otherRepo

	running := mkOpBackup("running", 0, true)
	running.Status.State = pgv2.BackupRunning

	noRepo := mkOpBackup("no-repo", 0, true)
	noRepo.Spec.RepoName = nil

	got := collectRepoBackups([]pgv2.PerconaPGBackup{
		mkOpBackup("newer", time.Hour, true),
		other,
		otherStorage,
		running,
		noRepo,
		mkOpBackup("older", 0, true),
	}, "pg-prod", "repo1")

	require.Len(t, got, 2)
	assert.Equal(t, "older", got[0].Name, "results must be oldest first")
	assert.Equal(t, "newer", got[1].Name)
}

func TestCollectRepoBackups_EmptyRepoNameMatchesNothing(t *testing.T) {
	t.Parallel()

	got := collectRepoBackups([]pgv2.PerconaPGBackup{
		mkOpBackup("b1", 0, true),
	}, "pg-prod", "")

	assert.Empty(t, got)
}

func TestRepoStanzaCreateFailed(t *testing.T) {
	t.Parallel()

	withRepos := func(repos ...upstreamv1beta1.RepoStatus) *pgv2.PerconaPGCluster {
		cluster := &pgv2.PerconaPGCluster{}
		cluster.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{Repos: repos}
		return cluster
	}

	tests := []struct {
		name      string
		pgCluster *pgv2.PerconaPGCluster
		repoName  string
		want      bool
	}{
		{"nil cluster", nil, "repo1", false},
		{"empty repo name", withRepos(upstreamv1beta1.RepoStatus{Name: "repo1"}), "", false},
		{"no status entry yet", withRepos(), "repo1", false},
		{"other repo only", withRepos(upstreamv1beta1.RepoStatus{Name: "repo2", StanzaCreated: false}), "repo1", false},
		{"stanza created", withRepos(upstreamv1beta1.RepoStatus{Name: "repo1", StanzaCreated: true}), "repo1", false},
		{"stanza not created", withRepos(upstreamv1beta1.RepoStatus{Name: "repo1", StanzaCreated: false}), "repo1", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, repoStanzaCreateFailed(tt.pgCluster, tt.repoName))
		})
	}
}

func TestLatestEventMessage(t *testing.T) {
	t.Parallel()

	mkEvent := func(name string, offset time.Duration, involvedName, reason, message string) corev1.Event {
		return corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: name},
			InvolvedObject: corev1.ObjectReference{Name: involvedName},
			Reason:         reason,
			Message:        message,
			LastTimestamp:  metav1.NewTime(pitrBase.Add(offset)),
		}
	}

	t.Run("no match returns empty", func(t *testing.T) {
		t.Parallel()
		events := []corev1.Event{mkEvent("e1", 0, "pg-prod", "SomethingElse", "msg")}
		assert.Empty(t, latestEventMessage(events, "pg-prod", "UnableToCreateStanzas"))
	})

	t.Run("filters by involved object and reason", func(t *testing.T) {
		t.Parallel()
		events := []corev1.Event{
			mkEvent("other-cluster", 0, "pg-staging", "UnableToCreateStanzas", "wrong cluster"),
			mkEvent("other-reason", 0, "pg-prod", "StanzasCreated", "wrong reason"),
			mkEvent("match", 0, "pg-prod", "UnableToCreateStanzas", "archive directory not empty"),
		}
		assert.Equal(t, "archive directory not empty", latestEventMessage(events, "pg-prod", "UnableToCreateStanzas"))
	})

	t.Run("picks the most recent by LastTimestamp", func(t *testing.T) {
		t.Parallel()
		events := []corev1.Event{
			mkEvent("older", 0, "pg-prod", "UnableToCreateStanzas", "older error"),
			mkEvent("newer", time.Hour, "pg-prod", "UnableToCreateStanzas", "newer error"),
		}
		assert.Equal(t, "newer error", latestEventMessage(events, "pg-prod", "UnableToCreateStanzas"))
	})
}
