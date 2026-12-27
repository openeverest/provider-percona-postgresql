package provider

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/openeverest/openeverest/api/v2/core/v1alpha1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
)

const (
	monitorUsername     = "everest-monitor"
	monitorSecretSuffix = "-monitoring-monitor"
	// monitorJobLabel is private to this provider. It is the key
	// controller.PrivateKey(common.ProviderName, "role-job") returns; switch
	// to the helper once a released core carries it.
	monitorJobLabel       = "percona-postgresql.providers.openeverest.io/role-job"
	monitorPasswordLength = 32
	monitorRoleJobVersion = "v1"
	monitorJobNameMax     = 63

	monitorRoleEnableAction  = "enable"
	monitorRoleDisableAction = "disable"

	monitorRoleEnableSQL = `\getenv monitor_username MONITOR_USERNAME
\getenv monitor_password MONITOR_PASSWORD
SELECT format('CREATE ROLE %I', :'monitor_username')
 WHERE NOT EXISTS (
   SELECT 1 FROM pg_catalog.pg_roles
    WHERE rolname = :'monitor_username'
 )
\gexec
SELECT format(
  'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT PASSWORD %L CONNECTION LIMIT 30',
  :'monitor_username',
  :'monitor_password'
)
\gexec
GRANT pg_monitor, pg_read_all_data TO :"monitor_username";
`

	monitorRoleDisableSQL = `\getenv monitor_username MONITOR_USERNAME
SELECT format(
  'ALTER ROLE %I WITH NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS',
  :'monitor_username'
)
 WHERE EXISTS (
   SELECT 1 FROM pg_catalog.pg_roles
    WHERE rolname = :'monitor_username'
 )
\gexec
SELECT format('REVOKE pg_monitor, pg_read_all_data FROM %I', :'monitor_username')
 WHERE EXISTS (
   SELECT 1 FROM pg_catalog.pg_roles
    WHERE rolname = :'monitor_username'
 )
\gexec
`
)

func monitorSecretName(instance string) string {
	return instance + monitorSecretSuffix
}

func legacyMonitorSecretName(instance string) string {
	return instance + "-pguser-" + monitorUsername
}

func syncMonitoringUser(c *controller.Context, cluster *pgv2.PerconaPGCluster) error {
	required, err := monitoringUserRequired(c)
	if err != nil {
		return err
	}

	if required {
		if err := applyMonitorSecret(c); err != nil {
			return err
		}
		revision, err := monitorSecretRevision(c)
		if err != nil || revision == "" {
			return err
		}
		job := monitorRoleJob(c, cluster, monitorRoleEnableAction, revision)
		if err := c.Apply(job); err != nil {
			return fmt.Errorf("apply monitoring role Job %q: %w", job.Name, err)
		}
		if err := deleteObsoleteMonitorJobs(c, job.Name); err != nil {
			return err
		}
		liveJob, err := jobFromClient(c, job.Name)
		if err != nil {
			return err
		}
		if monitorJobFailed(liveJob) {
			if err := c.Delete(liveJob); err != nil {
				return fmt.Errorf("delete failed monitoring role Job %q: %w", liveJob.Name, err)
			}
			return nil
		}
		if monitorJobComplete(liveJob) {
			if err := c.Delete(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Namespace: c.Namespace(),
				Name:      legacyMonitorSecretName(c.Name()),
			}}); err != nil {
				return fmt.Errorf("delete legacy monitoring Secret: %w", err)
			}
		}
		return nil
	}

	secret := &corev1.Secret{}
	hasSecret, err := c.Exists(secret, monitorSecretName(c.Name()))
	if err != nil {
		return fmt.Errorf("get monitoring Secret: %w", err)
	}
	legacy := &corev1.Secret{}
	hasLegacy, err := c.Exists(legacy, legacyMonitorSecretName(c.Name()))
	if err != nil {
		return fmt.Errorf("get legacy monitoring Secret: %w", err)
	}
	if !hasSecret && !hasLegacy {
		return deleteObsoleteMonitorJobs(c, "")
	}

	job := monitorRoleJob(c, cluster, monitorRoleDisableAction, "cleanup")
	if err := c.Apply(job); err != nil {
		return fmt.Errorf("apply monitoring role cleanup Job %q: %w", job.Name, err)
	}
	if err := deleteObsoleteMonitorJobs(c, job.Name); err != nil {
		return err
	}
	liveJob, err := jobFromClient(c, job.Name)
	if err != nil {
		return err
	}
	if monitorJobFailed(liveJob) {
		if err := c.Delete(liveJob); err != nil {
			return fmt.Errorf("delete failed monitoring role cleanup Job %q: %w", liveJob.Name, err)
		}
		return nil
	}
	if !monitorJobComplete(liveJob) {
		return nil
	}
	if err := c.Delete(secret); err != nil {
		return fmt.Errorf("delete monitoring Secret: %w", err)
	}
	if err := c.Delete(legacy); err != nil {
		return fmt.Errorf("delete legacy monitoring Secret: %w", err)
	}
	return deleteObsoleteMonitorJobs(c, "")
}

func monitoringUserRequired(c *controller.Context) (bool, error) {
	req, err := c.RequiredSources()
	if err != nil {
		return false, err
	}
	live, err := getLiveCluster(c)
	if err != nil {
		return false, err
	}
	secret := &corev1.Secret{}
	hasSecret, err := c.Exists(secret, monitorSecretName(c.Name()))
	if err != nil {
		return false, fmt.Errorf("get monitoring Secret: %w", err)
	}
	legacy := &corev1.Secret{}
	hasLegacy, err := c.Exists(legacy, legacyMonitorSecretName(c.Name()))
	if err != nil {
		return false, fmt.Errorf("get legacy monitoring Secret: %w", err)
	}
	current := hasPostgresExporter(live) || hasSecret || hasLegacy || monitorConnectionPublished(c.Instance())
	return req.Metrics.Else(current) || req.Connections.Else(current), nil
}

func applyMonitorSecret(c *controller.Context) error {
	live := &corev1.Secret{}
	exists, err := c.Exists(live, monitorSecretName(c.Name()))
	if err != nil {
		return fmt.Errorf("get monitoring Secret: %w", err)
	}
	password := live.Data[corev1alpha1.CredentialSecretKeyPassword]
	if !exists || len(password) == 0 {
		generated := []byte(rand.Text() + rand.Text())
		password = generated[:monitorPasswordLength]
	}
	secret := &corev1.Secret{
		ObjectMeta: c.ObjectMeta(monitorSecretName(c.Name())),
		Type:       corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1alpha1.CredentialSecretKeyUsername: []byte(monitorUsername),
			corev1alpha1.CredentialSecretKeyPassword: password,
		},
	}
	if err := c.Apply(secret); err != nil {
		return fmt.Errorf("apply monitoring Secret %q: %w", secret.Name, err)
	}
	return nil
}

func monitorRoleJob(c *controller.Context, cluster *pgv2.PerconaPGCluster, action, revision string) *batchv1.Job {
	name := monitorRoleJobName(c.Name(), action, revision, cluster.Spec.Image)
	sql := monitorRoleEnableSQL
	env := monitorRoleEnv(c, true)
	if action == monitorRoleDisableAction {
		sql = monitorRoleDisableSQL
		env = monitorRoleEnv(c, false)
	}
	meta := c.ObjectMeta(name)
	meta.Labels[monitorJobLabel] = "true"
	backoffLimit := int32(5)
	activeDeadlineSeconds := int64(600)
	return &batchv1.Job{
		ObjectMeta: meta,
		Spec: batchv1.JobSpec{
			BackoffLimit:          &backoffLimit,
			ActiveDeadlineSeconds: &activeDeadlineSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					monitorJobLabel: "true",
				}},
				Spec: corev1.PodSpec{
					RestartPolicy:    corev1.RestartPolicyNever,
					ImagePullSecrets: cluster.Spec.ImagePullSecrets,
					Containers: []corev1.Container{{
						Name:            "configure-monitoring-role",
						Image:           cluster.Spec.Image,
						ImagePullPolicy: cluster.Spec.ImagePullPolicy,
						Command:         []string{"/bin/sh", "-ceu"},
						Args:            []string{"psql -X --set=ON_ERROR_STOP=1 <<'SQL'\n" + sql + "SQL\n"},
						Env:             env,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							Privileged:               new(false),
							ReadOnlyRootFilesystem:   new(true),
							RunAsNonRoot:             new(true),
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
					}},
				},
			},
		},
	}
}

func monitorRoleEnv(c *controller.Context, enable bool) []corev1.EnvVar {
	adminSecret := c.Name() + "-pguser-" + defaultUsername
	env := []corev1.EnvVar{
		{Name: "PGHOST", ValueFrom: secretKeySelector(adminSecret, "host")},
		{Name: "PGPORT", ValueFrom: secretKeySelector(adminSecret, "port")},
		{Name: "PGDATABASE", ValueFrom: secretKeySelector(adminSecret, "dbname")},
		{Name: "PGUSER", ValueFrom: secretKeySelector(adminSecret, "user")},
		{Name: "PGPASSWORD", ValueFrom: secretKeySelector(adminSecret, "password")},
		{Name: "PGSSLMODE", Value: "require"},
		{Name: "MONITOR_USERNAME", Value: monitorUsername},
	}
	if enable {
		env = append(env,
			corev1.EnvVar{
				Name: "MONITOR_PASSWORD",
				ValueFrom: secretKeySelector(monitorSecretName(c.Name()),
					corev1alpha1.CredentialSecretKeyPassword),
			},
		)
	}
	return env
}

func secretKeySelector(secret, key string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: secret},
		Key:                  key,
	}}
}

func monitorRoleJobName(instance, action, revision, image string) string {
	sum := sha256.Sum256([]byte(monitorRoleJobVersion + "\x00" + action + "\x00" + image + "\x00" + revision))
	suffix := action + "-" + hex.EncodeToString(sum[:])[:8]
	prefix := instance + "-monitor-role-"
	maxPrefix := monitorJobNameMax - len(suffix) - 1
	return strings.TrimRight(prefix[:min(len(prefix), maxPrefix)], "-.") + "-" + suffix
}

func monitorJobComplete(job *batchv1.Job) bool {
	return monitorJobConditionTrue(job, batchv1.JobComplete)
}

func monitorJobFailed(job *batchv1.Job) bool {
	return monitorJobConditionTrue(job, batchv1.JobFailed)
}

func monitorJobConditionTrue(job *batchv1.Job, conditionType batchv1.JobConditionType) bool {
	if job == nil {
		return false
	}
	for _, condition := range job.Status.Conditions {
		if condition.Type == conditionType && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func jobFromClient(c *controller.Context, name string) (*batchv1.Job, error) {
	job := &batchv1.Job{}
	found, err := c.Exists(job, name)
	if err != nil {
		return nil, fmt.Errorf("get monitoring role Job %q: %w", name, err)
	}
	if !found {
		return nil, nil
	}
	return job, nil
}

func deleteObsoleteMonitorJobs(c *controller.Context, keep string) error {
	jobs := &batchv1.JobList{}
	if err := c.List(jobs, client.MatchingLabels{monitorJobLabel: "true"}); err != nil {
		return fmt.Errorf("list monitoring role Jobs: %w", err)
	}
	for i := range jobs.Items {
		if jobs.Items[i].Name == keep {
			continue
		}
		if err := c.Delete(&jobs.Items[i]); err != nil {
			return fmt.Errorf("delete monitoring role Job %q: %w", jobs.Items[i].Name, err)
		}
	}
	return nil
}

func monitorRoleReady(c *controller.Context, cluster *pgv2.PerconaPGCluster) (bool, error) {
	secret := &corev1.Secret{}
	found, err := c.Exists(secret, monitorSecretName(c.Name()))
	if err != nil {
		return false, fmt.Errorf("get monitoring Secret: %w", err)
	}
	if !found {
		return false, nil
	}
	job, err := jobFromClient(c, monitorRoleJobName(
		c.Name(), monitorRoleEnableAction, secret.ResourceVersion, cluster.Spec.Image,
	))
	if err != nil {
		return false, err
	}
	return monitorJobComplete(job), nil
}

func monitorSecretRevision(c *controller.Context) (string, error) {
	secret := &corev1.Secret{}
	found, err := c.Exists(secret, monitorSecretName(c.Name()))
	if err != nil {
		return "", fmt.Errorf("get monitoring Secret: %w", err)
	}
	if !found {
		return "", nil
	}
	return secret.ResourceVersion, nil
}

func monitorConnectionPublished(in *corev1alpha1.Instance) bool {
	if in.Status.Monitoring == nil || in.Status.Monitoring.Sources == nil {
		return false
	}
	for _, credential := range in.Status.Monitoring.Sources.Credentials {
		if credential.Profile == corev1alpha1.CredentialProfileMonitor {
			return true
		}
	}
	return false
}
