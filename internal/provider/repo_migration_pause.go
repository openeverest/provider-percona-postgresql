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
	"fmt"
	"slices"
	"time"

	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
)

// repoMigrationPauseRecheck is how often a Sync that holds a repo slot
// migration step back checks whether the backup it waits for has finished.
// The PerconaPGBackups of users and schedules do not wake the Instance up.
const repoMigrationPauseRecheck = 30 * time.Second

// unfinishedClusterBackup returns the name of a PerconaPGBackup of the
// cluster that the operator has not finished, "" when there is none.
//
// While there is one, migrateRepoSlotPaths takes no step: it moves no storage
// to another repo, adoption's first move included, and retires no repo. Each
// step changes spec.backups.pgbackrest.configuration, the projections of the
// repos' credentials Secrets, and that would make the backup fail. The
// operator puts the configuration into the pod template of a backup's Job
// (percona-postgresql-operator v3.1.2,
// internal/controller/postgrescluster/pgbackrest.go,
// generateBackupJobSpecIntent, calls pgbackrest.AddConfigToRepoPod in
// internal/pgbackrest/reconcile.go, which projects
// Spec.Backups.PGBackRest.Configuration into /etc/pgbackrest/conf.d), and a
// Job's pod template is immutable: every later update of the Job is rejected.
// The Job runs with COMPARE_HASH=true (cmd/pgbackrest/main.go,
// compareHashAndRunCommand), so it runs pgBackRest only when a hash of every
// file in /etc/pgbackrest/conf.d matches the one in the PostgreSQL pod. Once
// that pod has the new Secrets, the hashes never match again, and every retry
// fails until the Job reaches its backoff limit.
//
// A backup the operator has not started yet counts too: the provider reads
// the backups from a cache, and the operator could start the Job from the
// configuration before the step.
func unfinishedClusterBackup(c *controller.Context) (string, error) {
	list := &pgv2.PerconaPGBackupList{}
	if err := c.List(list); err != nil {
		return "", fmt.Errorf("list PerconaPGBackups: %w", err)
	}
	var names []string
	for i := range list.Items {
		b := &list.Items[i]
		if b.Spec.PGCluster == c.Name() && b.DeletionTimestamp.IsZero() && !backupEnded(b) {
			names = append(names, b.Name)
		}
	}
	if len(names) == 0 {
		return "", nil
	}
	slices.Sort(names)
	return names[0], nil
}

// repoSlotMigrationPausedWait is the wait a Sync returns when it held a repo
// slot migration step back for backup.
func repoSlotMigrationPausedWait(c *controller.Context, backup string, retryIn time.Duration) error {
	wait := repoMigrationPauseRecheck
	if retryIn > 0 && retryIn < wait {
		wait = retryIn
	}
	message := "Moving backups to another pgBackRest repository"
	if cluster, err := uncachedCluster(c); err == nil {
		backups, err := listRepoMigrationBackups(c)
		if err != nil {
			return err
		}
		if m := repoSlotMigrationWait(cluster, backups); m != "" {
			message = m
		}
	}
	return controller.WaitForDuration(repoSlotMigrationPausedMessage(message, backup), wait)
}

// repoSlotMigrationPausedMessage adds to the migration's message that its
// next step waits for backup.
func repoSlotMigrationPausedMessage(message, backup string) string {
	return message + ". The next step waits for the backup " + backup +
		" to finish, as changing the repositories while it runs would make it fail"
}
