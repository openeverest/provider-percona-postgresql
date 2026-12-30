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
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// A repo slot migration (see migrateRepoSlotPaths) completes once the new
// repository has a Succeeded backup. The operator takes one by itself for
// one repository only: the replica-create backup, which goes to the first
// repository of spec.backups.pgbackrest.repos (percona-postgresql-operator
// v3.1.2, internal/controller/postgrescluster/pgbackrest.go, reconcileRepos:
// "the repo at index 0 is the replica creation repo"; reconcileReplicaCreateBackup
// backs up only that one). Every other new repository gets a stanza and no
// backup, so the provider takes the first full backup of each one itself,
// and a migration never waits for a person or a schedule.
const (
	// labelRepoMigrationBackup marks a PerconaPGBackup the provider took to
	// complete a repo slot migration. Its value is the repo it backs up.
	labelRepoMigrationBackup = "migration.openeverest.io/repo-migration-backup"
	// labelRepoMigrationBackupAttempt numbers the backups taken for one repo,
	// from 1. A failed one is retried under the next number.
	labelRepoMigrationBackupAttempt = "migration.openeverest.io/repo-migration-backup-attempt"

	// repoMigrationBackupRetryBase is how long the provider waits before it
	// retries a failed migration backup the first time. Each failure doubles
	// it, up to repoMigrationBackupRetryMax.
	repoMigrationBackupRetryBase = time.Minute
	repoMigrationBackupRetryMax  = 16 * time.Minute
)

// repoMigrationBackupName names attempt of the migration backup to repo.
func repoMigrationBackupName(cluster, repo string, attempt int) string {
	return fmt.Sprintf("%s-%s-migration-%d", cluster, repo, attempt)
}

// isRepoMigrationBackup reports whether the provider took b to complete a
// repo slot migration.
func isRepoMigrationBackup(b *pgv2.PerconaPGBackup) bool {
	_, ok := b.Labels[labelRepoMigrationBackup]
	return ok
}

// backupEnded reports whether the operator is done with b.
func backupEnded(b *pgv2.PerconaPGBackup) bool {
	return b.Status.State == pgv2.BackupSucceeded || b.Status.State == pgv2.BackupFailed
}

// repoMigrationAttempts are the migration backups taken for one repo.
type repoMigrationAttempts struct {
	// latest is the one with the highest attempt number, nil when there is
	// none.
	latest *pgv2.PerconaPGBackup
	// attempt is latest's number, failures how many of them failed.
	attempt  int
	failures int
}

// repoMigrationAttemptsOf returns the migration backups of cluster to repo
// among backups.
func repoMigrationAttemptsOf(backups []pgv2.PerconaPGBackup, cluster, repo string) repoMigrationAttempts {
	var out repoMigrationAttempts
	for i := range backups {
		b := &backups[i]
		if b.Spec.PGCluster != cluster || b.Labels[labelRepoMigrationBackup] != repo {
			continue
		}
		if b.Status.State == pgv2.BackupFailed {
			out.failures++
		}
		attempt, err := strconv.Atoi(b.Labels[labelRepoMigrationBackupAttempt])
		if err != nil {
			continue
		}
		if out.latest == nil || attempt > out.attempt {
			out.latest, out.attempt = b, attempt
		}
	}
	return out
}

// retryAt returns when a failed migration backup is retried: the backoff
// doubles with each failure, counted from when the last one ended.
func (a repoMigrationAttempts) retryAt() time.Time {
	delay := repoMigrationBackupRetryBase << min(max(a.failures-1, 0), 4)
	delay = min(delay, repoMigrationBackupRetryMax)
	ended := a.latest.CreationTimestamp.Time
	if a.latest.Status.CompletedAt != nil && a.latest.Status.CompletedAt.After(ended) {
		ended = a.latest.Status.CompletedAt.Time
	}
	return ended.Add(delay)
}

// repoMigrationBackupTarget is the new repo of a pending migration, which the
// provider backs up.
type repoMigrationBackupTarget struct {
	storage string
	repo    string
}

// repoMigrationBackupTargets returns the new repos of cluster's pending repo
// slot migrations that the operator does not back up by itself: every one
// but the replica-create repo, the first of spec.backups.pgbackrest.repos.
// A retiring repo is never one of them.
func repoMigrationBackupTargets(cluster *pgv2.PerconaPGCluster) []repoMigrationBackupTarget {
	retiring := loadRetiringRepoSlots(cluster)
	if len(retiring) == 0 {
		return nil
	}
	repos := cluster.Spec.Backups.PGBackRest.Repos
	replicaCreateRepo := ""
	if len(repos) > 0 {
		replicaCreateRepo = repos[0].Name
	}
	slots := loadRepoSlotMap(cluster)
	var out []repoMigrationBackupTarget
	for _, r := range retiring {
		to, ok := slots[r.Storage]
		if !ok || to == r.Slot {
			continue // waits for a slot
		}
		if slices.ContainsFunc(retiring, func(o retiringRepoSlot) bool { return o.Slot == to }) {
			continue
		}
		repo := pgBackRestRepoName(to)
		if repo == replicaCreateRepo {
			continue
		}
		out = append(out, repoMigrationBackupTarget{storage: r.Storage, repo: repo})
	}
	return out
}

// ensureRepoMigrationBackups takes the first full backup of each new repo a
// pending repo slot migration waits for that the operator does not back up
// itself. Sync calls it once it has applied the cluster.
//
// A repo gets a backup only once it has a stanza, while the cluster is not
// initializing, and while it has no Succeeded backup and none that the
// operator has not finished, whoever asked for it. The backup is named after
// the repo and its attempt number, so a reconcile that finds it, or that
// fails to create it because it exists, never takes a second one. A failed
// one is retried, under the next number, once retryAt has passed.
//
// It returns how long until the earliest retry, zero when none is due later,
// and then what the Instance waits for.
func ensureRepoMigrationBackups(c *controller.Context, now time.Time) (time.Duration, string, error) {
	cluster, err := uncachedCluster(c)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return 0, "", nil
		}
		return 0, "", err
	}
	targets := repoMigrationBackupTargets(cluster)
	if len(targets) == 0 || !cluster.Spec.Backups.IsEnabled() || isSet(cluster.Spec.Pause) || isSet(cluster.Spec.Unmanaged) ||
		cluster.Status.State == pgv2.AppStateInit {
		return 0, "", nil
	}

	list := &pgv2.PerconaPGBackupList{}
	if err := c.List(list); err != nil {
		return 0, "", fmt.Errorf("list PerconaPGBackups: %w", err)
	}

	var retryIn time.Duration
	for _, t := range targets {
		if !hasRepo(cluster, t.repo) || !isStanzaCreated(cluster, t.repo) {
			continue
		}
		if len(currentRepoBackups(cluster, collectRepoBackups(list.Items, c.Name(), t.repo))) > 0 {
			continue // caught up
		}
		if slices.ContainsFunc(list.Items, func(b pgv2.PerconaPGBackup) bool {
			return b.Spec.PGCluster == c.Name() && safeDerefString(b.Spec.RepoName) == t.repo &&
				b.DeletionTimestamp.IsZero() && !backupEnded(&b)
		}) {
			continue // one is on its way
		}

		attempts := repoMigrationAttemptsOf(list.Items, c.Name(), t.repo)
		if attempts.latest != nil && attempts.latest.Status.State == pgv2.BackupFailed {
			if wait := attempts.retryAt().Sub(now); wait > 0 {
				if retryIn == 0 || wait < retryIn {
					retryIn = wait
				}
				continue
			}
		}
		if err := createRepoMigrationBackup(c, t, attempts.attempt+1); err != nil {
			return 0, "", err
		}
	}
	if retryIn == 0 {
		return 0, "", nil
	}
	return retryIn, repoSlotMigrationWait(cluster, list.Items), nil
}

// createRepoMigrationBackup asks the operator for a full backup of t.repo, as
// attempt. The Instance controls it, so it goes with the Instance. Mirror
// leaves it out: like the operator's replica-create backup, it is the
// provider's own, which no person asked for.
func createRepoMigrationBackup(c *controller.Context, t repoMigrationBackupTarget, attempt int) error {
	repo := t.repo
	b := &pgv2.PerconaPGBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      repoMigrationBackupName(c.Name(), repo, attempt),
			Namespace: c.Namespace(),
			Labels: map[string]string{
				labelRepoMigrationBackup:        repo,
				labelRepoMigrationBackupAttempt: strconv.Itoa(attempt),
			},
		},
		Spec: pgv2.PerconaPGBackupSpec{
			PGCluster: c.Name(),
			RepoName:  &repo,
			Options:   []string{"--type=full"},
		},
	}
	if err := controllerutil.SetControllerReference(c.Instance(), b, c.Client().Scheme()); err != nil {
		return fmt.Errorf("set controller reference of PerconaPGBackup %q: %w", b.Name, err)
	}
	if err := c.Client().Create(c.Context(), b); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create PerconaPGBackup %q for the move of storage %q: %w", b.Name, t.storage, err)
	}
	return nil
}

// repoMigrationBackupState says how the provider's backup of repo is going,
// for the Ready message, or returns "" when it has taken none.
func repoMigrationBackupState(backups []pgv2.PerconaPGBackup, cluster, repo string) string {
	attempts := repoMigrationAttemptsOf(backups, cluster, repo)
	b := attempts.latest
	switch {
	case b == nil:
		return ""
	case b.Status.State == pgv2.BackupSucceeded:
		return fmt.Sprintf("%s has its first backup", repo)
	case b.Status.State == pgv2.BackupFailed:
		return fmt.Sprintf("the backup %s of %s failed: %s; it is retried after %s",
			b.Name, repo, cmp.Or(b.Status.Error, "the operator gives no reason"),
			attempts.retryAt().UTC().Format(time.RFC3339))
	default:
		return fmt.Sprintf("the backup %s of %s is under way", b.Name, repo)
	}
}

// listRepoMigrationBackups lists the migration backups of the cluster.
func listRepoMigrationBackups(c *controller.Context) ([]pgv2.PerconaPGBackup, error) {
	list := &pgv2.PerconaPGBackupList{}
	if err := c.List(list, client.HasLabels{labelRepoMigrationBackup}); err != nil {
		return nil, fmt.Errorf("list migration PerconaPGBackups: %w", err)
	}
	return list.Items, nil
}
