package provider

import (
	"fmt"

	commonv1alpha1 "github.com/openeverest/openeverest/api/v2/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/api/v2/core/v1alpha1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/openeverest/provider-percona-postgresql/definition"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

var _ controller.MonitoringSourcesProvider = (*Provider)(nil)

// MonitoringSources implements controller.MonitoringSourcesProvider. While
// the exporters run, one endpoint per component is published, selected by the
// labels labelPods sets, once the operator reports a ready pod for that
// component, so a rolling restart or scale keeps serving endpoints published.
func (p *Provider) MonitoringSources(c *controller.Context) (*corev1alpha1.MonitoringSources, error) {
	cluster, err := getLiveCluster(c)
	if err != nil {
		return nil, err
	}
	s := &corev1alpha1.MonitoringSources{}
	if hasPostgresExporter(cluster) && cluster.Status.Postgres.Ready > 0 {
		s.Metrics = append(s.Metrics, metricsEndpoint(c, common.ComponentEngine, componentTypePostgreSQL))
	}
	if hasPGBouncerExporter(cluster) && cluster.Status.PGBouncer.Ready > 0 {
		s.Metrics = append(s.Metrics, metricsEndpoint(c, common.ComponentProxy, componentTypePGBouncer))
	}
	req, err := c.RequiredSources()
	if err != nil {
		return nil, err
	}
	if req.Connections.Else(monitorConnectionPublished(c.Instance())) {
		ready, err := monitorRoleReady(c, cluster)
		if err != nil {
			return nil, err
		}
		if ready && cluster.Status.Postgres.Ready > 0 {
			credentials, connections, err := monitoringConnectionSources(c, cluster)
			if err != nil {
				return nil, err
			}
			s.Credentials = credentials
			s.Connections = connections
		}
	}
	return s, nil
}

func monitoringConnectionSources(
	c *controller.Context,
	cluster *pgv2.PerconaPGCluster,
) ([]corev1alpha1.MonitoringCredential, []corev1alpha1.ConnectionEndpoint, error) {
	tls, err := tlsParameters(c.Instance())
	if err != nil {
		return nil, nil, err
	}
	port := defaultPostgresPort
	if cluster.Spec.Port != nil {
		port = *cluster.Spec.Port
	}
	return []corev1alpha1.MonitoringCredential{{
			Profile:   corev1alpha1.CredentialProfileMonitor,
			SecretRef: commonv1alpha1.SecretRef{Name: monitorSecretName(c.Name())},
		}},
		[]corev1alpha1.ConnectionEndpoint{{
			Component: common.ComponentEngine,
			PodSelector: map[string]string{
				controller.InstanceLabel:  c.Name(),
				controller.ComponentLabel: common.ComponentEngine,
			},
			Container: containerDatabase,
			Port:      intstr.FromInt32(port),
			TLS: &corev1alpha1.ConnectionTLS{
				Mode: connectionTLSMode(tls.Mode),
				CA: &commonv1alpha1.CABundleSource{SecretKeyRef: &commonv1alpha1.SecretKeyRef{
					Name: clientCertificateSecretName(c, tls),
					Key:  caKey,
				}},
			},
			Auth: &corev1alpha1.MetricsEndpointAuth{
				CredentialProfile: corev1alpha1.CredentialProfileMonitor,
			},
		}},
		nil
}

// metricsEndpoint is where the exporter of a component listens. The runtime
// overwrites kind from the component type the Provider declares.
func metricsEndpoint(c *controller.Context, component, kind string) corev1alpha1.MetricsEndpoint {
	return corev1alpha1.MetricsEndpoint{
		Component: component,
		Kind:      kind,
		PodSelector: map[string]string{
			controller.InstanceLabel:  c.Name(),
			controller.ComponentLabel: component,
		},
		Port:   intstr.FromString(metricsPortName),
		Path:   metricsPath,
		Scheme: "http",
	}
}

// getLiveCluster returns the PerconaPGCluster as it is now, empty before it
// exists.
func getLiveCluster(c *controller.Context) (*pgv2.PerconaPGCluster, error) {
	live := &pgv2.PerconaPGCluster{}
	if err := c.Get(live, c.Name()); err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get PerconaPGCluster %q: %w", c.Name(), err)
	}
	return live, nil
}

// connectionTLSMode is the mode published for an engine whose TLS mode is
// mode: Required when it refuses connections without TLS, omitted (Optional)
// otherwise.
func connectionTLSMode(mode definition.TLSMode) corev1alpha1.ConnectionTLSMode {
	if mode == definition.TLSModeRequire {
		return corev1alpha1.ConnectionTLSRequired
	}
	return ""
}
