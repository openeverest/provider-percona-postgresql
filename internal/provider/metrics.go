package provider

import (
	"fmt"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// Component types in versions.yaml that pin the exporter images.
	postgresExporterComponentType  = "postgresExporter"
	pgbouncerExporterComponentType = "pgbouncerExporter"

	postgresExporterContainerName  = "postgres-exporter"
	pgbouncerExporterContainerName = "pgbouncer-exporter"
	postgresExporterPort           = 9187
	pgbouncerExporterPort          = 9127
	metricsPortName                = "metrics"
	metricsPath                    = "/metrics"

	// The PgBouncer admin console has no backing database to run auth_query
	// in, so it is pointed at "postgres", where the operator installs the
	// auth function as in every database. stats_users lets the exporter run
	// the read-only SHOW commands.
	pgbouncerStatsUsersSetting = "stats_users"
	pgbouncerAuthDBNameSetting = "auth_dbname"
	pgbouncerAuthDBName        = "postgres"

	defaultPostgresPort  int32 = 5432
	defaultPGBouncerPort int32 = 5432

	// exporterUID is the "nobody" user both exporter images run as. It is set
	// numerically so runAsNonRoot can be verified, except on OpenShift, whose
	// SCC assigns a UID from the namespace range and rejects any other.
	exporterUID int64 = 65534
)

var metricsExporterResources = corev1.ResourceRequirements{
	Requests: corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("50m"),
		corev1.ResourceMemory: resource.MustParse("64Mi"),
	},
}

// configureMetricsExporters runs postgres_exporter next to every PostgreSQL
// pod and pgbouncer_exporter next to every PgBouncer pod while a monitoring
// class bound to the Instance requires metrics, together with the login they
// share. It must run after cluster.Spec.Users is set.
func configureMetricsExporters(c *controller.Context, cluster *pgv2.PerconaPGCluster) error {
	required, err := metricsExportersRequired(c)
	if err != nil || !required {
		return err
	}

	spec, err := c.ProviderSpec()
	if err != nil {
		return fmt.Errorf("get provider spec: %w", err)
	}
	postgresImage := controller.GetDefaultImage(spec, postgresExporterComponentType)
	if postgresImage == "" {
		return fmt.Errorf("provider spec has no image for component type %q", postgresExporterComponentType)
	}
	pgbouncerImage := controller.GetDefaultImage(spec, pgbouncerExporterComponentType)
	if pgbouncerImage == "" {
		return fmt.Errorf("provider spec has no image for component type %q", pgbouncerExporterComponentType)
	}

	openShift, err := isOpenShift(c.Client())
	if err != nil {
		return err
	}
	var runAsUser *int64
	if !openShift {
		runAsUser = new(exporterUID)
	}

	// The images float with the provider's version catalog rather than an
	// Instance field the owner controls, so a provider upgrade that bumps
	// one must go through maintenance approval instead of rolling the pods
	// on its own (see gatedSidecarImage). live is "" for every sidecar on a
	// cluster that doesn't exist yet or doesn't run them yet, so a cluster
	// newly adding the exporters applies directly: there is nothing running
	// to disrupt.
	live, err := getLiveCluster(c)
	if err != nil {
		return err
	}

	secretName := monitorSecretName(c.Name())

	postgresPort := defaultPostgresPort
	if cluster.Spec.Port != nil {
		postgresPort = *cluster.Spec.Port
	}
	for i := range cluster.Spec.InstanceSets {
		set := &cluster.Spec.InstanceSets[i]
		image := gatedSidecarImage(c, engineRestartSeverity(live), "postgres_exporter",
			existingInstanceSetSidecarImage(live, set.Name, postgresExporterContainerName), postgresImage)
		set.Sidecars = append(set.Sidecars, postgresExporterSidecar(image, secretName, postgresPort, runAsUser))
	}

	if cluster.Spec.Proxy == nil || cluster.Spec.Proxy.PGBouncer == nil {
		return nil
	}
	bouncer := cluster.Spec.Proxy.PGBouncer
	bouncerPort := defaultPGBouncerPort
	if bouncer.Port != nil {
		bouncerPort = *bouncer.Port
	}
	pgbouncerImage = gatedSidecarImage(c, pgBouncerRestartSeverity(live), "pgbouncer_exporter",
		existingPGBouncerSidecarImage(live, pgbouncerExporterContainerName), pgbouncerImage)
	bouncer.Sidecars = append(bouncer.Sidecars, pgbouncerExporterSidecar(pgbouncerImage, secretName, bouncerPort, runAsUser))
	if bouncer.Config.Global == nil {
		bouncer.Config.Global = map[string]string{}
	}
	bouncer.Config.Global[pgbouncerStatsUsersSetting] = monitorUsername
	bouncer.Config.Global[pgbouncerAuthDBNameSetting] = pgbouncerAuthDBName
	return nil
}

// metricsExportersRequired says whether the exporters run this pass: when a
// bound class requires metrics or, while that is unresolved, when the live
// cluster already runs them, since removing and re-adding a sidecar would roll
// the pods twice for nothing.
func metricsExportersRequired(c *controller.Context) (bool, error) {
	req, err := c.RequiredSources()
	if err != nil {
		return false, err
	}
	live, err := getLiveCluster(c)
	if err != nil {
		return false, err
	}
	return req.Metrics.Else(hasPostgresExporter(live)), nil
}

// existingInstanceSetSidecarImage returns the image of the sidecar named
// containerName on the live cluster's instance set named setName, "" when
// the set or the sidecar doesn't exist yet.
func existingInstanceSetSidecarImage(live *pgv2.PerconaPGCluster, setName, containerName string) string {
	for _, set := range live.Spec.InstanceSets {
		if set.Name == setName {
			return existingContainerImage(set.Sidecars, containerName)
		}
	}
	return ""
}

// existingPGBouncerSidecarImage returns the image of the sidecar named
// containerName on the live cluster's PGBouncer Deployment, "" when PGBouncer
// or the sidecar doesn't exist yet.
func existingPGBouncerSidecarImage(live *pgv2.PerconaPGCluster, containerName string) string {
	if live.Spec.Proxy == nil || live.Spec.Proxy.PGBouncer == nil {
		return ""
	}
	return existingContainerImage(live.Spec.Proxy.PGBouncer.Sidecars, containerName)
}

// hasPostgresExporter reports whether the cluster runs postgres_exporter. Both
// exporters are always added together, so this answers for both.
func hasPostgresExporter(cluster *pgv2.PerconaPGCluster) bool {
	for _, set := range cluster.Spec.InstanceSets {
		if hasContainer(set.Sidecars, postgresExporterContainerName) {
			return true
		}
	}
	return false
}

// hasPGBouncerExporter reports whether the cluster runs pgbouncer_exporter.
func hasPGBouncerExporter(cluster *pgv2.PerconaPGCluster) bool {
	if cluster.Spec.Proxy == nil || cluster.Spec.Proxy.PGBouncer == nil {
		return false
	}
	return hasContainer(cluster.Spec.Proxy.PGBouncer.Sidecars, pgbouncerExporterContainerName)
}

func hasContainer(containers []corev1.Container, name string) bool {
	for _, container := range containers {
		if container.Name == name {
			return true
		}
	}
	return false
}

// postgresExporterSidecar scrapes the PostgreSQL server in its own pod. The
// operator's pg_hba only admits TCP clients over TLS with a password, so the
// exporter connects to the loopback address with sslmode=require.
func postgresExporterSidecar(image, secretName string, port int32, runAsUser *int64) corev1.Container {
	return exporterSidecar(postgresExporterContainerName, image, postgresExporterPort, runAsUser,
		[]string{fmt.Sprintf("--web.listen-address=:%d", postgresExporterPort)},
		[]corev1.EnvVar{
			{Name: "DATA_SOURCE_URI", Value: fmt.Sprintf("127.0.0.1:%d/postgres?sslmode=require", port)},
			secretEnv("DATA_SOURCE_USER", secretName, corev1alpha1.CredentialSecretKeyUsername),
			secretEnv("DATA_SOURCE_PASS", secretName, corev1alpha1.CredentialSecretKeyPassword),
		},
	)
}

// pgbouncerExporterSidecar scrapes the PgBouncer admin console in its own pod.
// The operator configures PgBouncer to require TLS from clients.
func pgbouncerExporterSidecar(image, secretName string, port int32, runAsUser *int64) corev1.Container {
	return exporterSidecar(pgbouncerExporterContainerName, image, pgbouncerExporterPort, runAsUser,
		[]string{
			fmt.Sprintf("--pgBouncer.connectionString=postgres://127.0.0.1:%d/pgbouncer?sslmode=require", port),
			fmt.Sprintf("--web.listen-address=:%d", pgbouncerExporterPort),
		},
		// libpq-style variables fill in the login the connection string
		// leaves out.
		[]corev1.EnvVar{
			secretEnv("PGUSER", secretName, corev1alpha1.CredentialSecretKeyUsername),
			secretEnv("PGPASSWORD", secretName, corev1alpha1.CredentialSecretKeyPassword),
		},
	)
}

// exporterSidecar builds an exporter container with the restricted security
// context the operator gives its own containers, which it does not apply to
// sidecars. A nil runAsUser leaves the UID to the platform.
func exporterSidecar(name, image string, port int32, runAsUser *int64, args []string, env []corev1.EnvVar) corev1.Container {
	return corev1.Container{
		Name:  name,
		Image: image,
		Args:  args,
		// Credentials go through the environment so they do not show in the
		// process list.
		Env: env,
		Ports: []corev1.ContainerPort{{
			Name:          metricsPortName,
			ContainerPort: port,
			Protocol:      corev1.ProtocolTCP,
		}},
		Resources: metricsExporterResources,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			Privileged:               new(false),
			ReadOnlyRootFilesystem:   new(true),
			RunAsNonRoot:             new(true),
			RunAsUser:                runAsUser,
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
}

func secretEnv(name, secretName, key string) corev1.EnvVar {
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
				Key:                  key,
			},
		},
	}
}
