package provider

import (
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSyncMonitoringUserCreatesInstanceOwnedRoleInputs(t *testing.T) {
	c := newMetricsTestContext(t, monitoredInstance("releem"),
		connectionClass("releem"), extensionBinding("releem"))
	cluster := desiredCluster()
	cluster.Spec.Image = "percona/percona-postgresql:17"

	require.NoError(t, syncMonitoringUser(c, cluster))

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(secret, monitorSecretName(c.Instance().Name)))
	assert.Equal(t, corev1.SecretTypeBasicAuth, secret.Type)
	assert.Equal(t, monitorUsername, string(secret.Data[corev1alpha1.CredentialSecretKeyUsername]))
	assert.Len(t, secret.Data[corev1alpha1.CredentialSecretKeyPassword], monitorPasswordLength)
	assert.True(t, metav1.IsControlledBy(secret, c.Instance()))

	job := &batchv1.Job{}
	secret = &corev1.Secret{}
	require.NoError(t, c.Get(secret, monitorSecretName(c.Instance().Name)))
	name := monitorRoleJobName(c.Name(), monitorRoleEnableAction,
		secret.ResourceVersion, cluster.Spec.Image)
	require.NoError(t, c.Get(job, name))
	assert.True(t, metav1.IsControlledBy(job, c.Instance()))
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	container := job.Spec.Template.Spec.Containers[0]
	assert.Equal(t, cluster.Spec.Image, container.Image)
	sql := container.Args[0]
	assert.Contains(t, sql, "NOSUPERUSER")
	assert.Contains(t, sql, "pg_read_all_data")
	assert.NotContains(t, sql, "SUPERUSER;", "the role must not be the metrics exporter's old superuser")
	assert.NotContains(t, sql, "MONITOR_PASSWORD=")
	assert.Contains(t, envName(container.Env, "MONITOR_PASSWORD").ValueFrom.SecretKeyRef.Key,
		corev1alpha1.CredentialSecretKeyPassword)
}

func TestSyncMonitoringUserKeepsPasswordAcrossReconciles(t *testing.T) {
	password := []byte("kept-password")
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            monitorSecretName(pmmTestInstance),
			Namespace:       pmmTestNamespace,
			ResourceVersion: "42",
			OwnerReferences: controlledByInstance(),
		},
		Data: map[string][]byte{
			corev1alpha1.CredentialSecretKeyUsername: []byte(monitorUsername),
			corev1alpha1.CredentialSecretKeyPassword: password,
		},
	}
	c := newMetricsTestContext(t, monitoredInstance("releem"),
		connectionClass("releem"), extensionBinding("releem"), secret)
	cluster := desiredCluster()
	cluster.Spec.Image = "percona/percona-postgresql:17"

	require.NoError(t, syncMonitoringUser(c, cluster))

	updated := &corev1.Secret{}
	require.NoError(t, c.Get(updated, monitorSecretName(c.Name())))
	assert.Equal(t, password, updated.Data[corev1alpha1.CredentialSecretKeyPassword])
}

func TestMonitoringSourcesPublishCompletedMonitoringRole(t *testing.T) {
	password := []byte("password")
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      monitorSecretName(pmmTestInstance),
			Namespace: pmmTestNamespace,
		},
		Data: map[string][]byte{
			corev1alpha1.CredentialSecretKeyUsername: []byte(monitorUsername),
			corev1alpha1.CredentialSecretKeyPassword: password,
		},
	}
	live := liveClusterWithoutExporters()
	live.Status.Postgres.Ready = 3
	c := newMetricsTestContext(t, monitoredInstance("releem"),
		connectionClass("releem"), extensionBinding("releem"), live, secret)
	storedSecret := &corev1.Secret{}
	require.NoError(t, c.Get(storedSecret, monitorSecretName(pmmTestInstance)))
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: monitorRoleJobName(
				pmmTestInstance, monitorRoleEnableAction, storedSecret.ResourceVersion, live.Spec.Image,
			),
			Namespace: pmmTestNamespace,
		},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		}}},
	}
	require.NoError(t, c.Client().Create(c.Context(), job))

	got, err := New().MonitoringSources(c)
	require.NoError(t, err)

	assert.Equal(t, []corev1alpha1.MonitoringCredential{{
		Profile:   corev1alpha1.CredentialProfileMonitor,
		SecretRef: commonv1alpha1.SecretRef{Name: monitorSecretName(pmmTestInstance)},
	}}, got.Credentials)
	assert.Equal(t, []corev1alpha1.ConnectionEndpoint{{
		Component: "engine",
		PodSelector: map[string]string{
			controller.InstanceLabel:  pmmTestInstance,
			controller.ComponentLabel: "engine",
		},
		Container: containerDatabase,
		Port:      intstr.FromInt32(defaultPostgresPort),
		TLS: &corev1alpha1.ConnectionTLS{
			CA: &commonv1alpha1.CABundleSource{SecretKeyRef: &commonv1alpha1.SecretKeyRef{
				Name: pmmTestInstance + defaultCertificateSecretSuffix,
				Key:  caKey,
			}},
		},
		Auth: &corev1alpha1.MetricsEndpointAuth{
			CredentialProfile: corev1alpha1.CredentialProfileMonitor,
		},
	}}, got.Connections)
}

func TestMonitoringSourcesWaitForMonitoringRole(t *testing.T) {
	live := liveClusterWithoutExporters()
	live.Status.Postgres.Ready = 3
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      monitorSecretName(pmmTestInstance),
			Namespace: pmmTestNamespace,
		},
		Data: map[string][]byte{
			corev1alpha1.CredentialSecretKeyUsername: []byte(monitorUsername),
			corev1alpha1.CredentialSecretKeyPassword: []byte("pending"),
		},
	}
	c := newMetricsTestContext(t, monitoredInstance("releem"),
		connectionClass("releem"), extensionBinding("releem"), live, secret)

	got, err := New().MonitoringSources(c)
	require.NoError(t, err)
	assert.Empty(t, got.Credentials)
	assert.Empty(t, got.Connections)
}

func TestSyncMonitoringUserDisablesRoleAndDeletesSecrets(t *testing.T) {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name:      monitorSecretName(pmmTestInstance),
		Namespace: pmmTestNamespace,
	}}
	legacy := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name:      legacyMonitorSecretName(pmmTestInstance),
		Namespace: pmmTestNamespace,
	}}
	c := newMetricsTestContext(t, monitoredInstance(), secret, legacy)
	cluster := desiredCluster()
	cluster.Spec.Image = "percona/percona-postgresql:17"

	require.NoError(t, syncMonitoringUser(c, cluster))
	job := &batchv1.Job{}
	name := monitorRoleJobName(c.Name(), monitorRoleDisableAction, "cleanup", cluster.Spec.Image)
	require.NoError(t, c.Get(job, name))
	assert.NotContains(t, job.Spec.Template.Spec.Containers[0].Args[0], "MONITOR_PASSWORD")
	assert.Contains(t, job.Spec.Template.Spec.Containers[0].Args[0], "NOLOGIN")

	job.Status.Conditions = []batchv1.JobCondition{{
		Type:   batchv1.JobComplete,
		Status: corev1.ConditionTrue,
	}}
	require.NoError(t, c.Client().Status().Update(c.Context(), job))
	require.NoError(t, syncMonitoringUser(c, cluster))

	err := c.Get(&corev1.Secret{}, monitorSecretName(c.Name()))
	assert.True(t, apierrors.IsNotFound(err))
	err = c.Get(&corev1.Secret{}, legacyMonitorSecretName(c.Name()))
	assert.True(t, apierrors.IsNotFound(err))
	jobs := &batchv1.JobList{}
	require.NoError(t, c.List(jobs, client.MatchingLabels{monitorJobLabel: "true"}))
	assert.Empty(t, jobs.Items)
}

func envName(vars []corev1.EnvVar, name string) corev1.EnvVar {
	for _, variable := range vars {
		if variable.Name == name {
			return variable
		}
	}
	return corev1.EnvVar{}
}

func TestMonitorRoleJobNameFitsKubernetesLimit(t *testing.T) {
	name := monitorRoleJobName(
		strings.Repeat("a", 63), monitorRoleEnableAction, "42", "percona/postgresql",
	)
	assert.LessOrEqual(t, len(name), monitorJobNameMax)
}
