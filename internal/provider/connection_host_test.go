package provider

import (
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func clusterWithPGBouncerExpose(exposeType string) *pgv2.PerconaPGCluster {
	cluster := &pgv2.PerconaPGCluster{}
	cluster.Spec.Proxy = &pgv2.PGProxySpec{PGBouncer: &pgv2.PGBouncerSpec{}}
	if exposeType != "" {
		cluster.Spec.Proxy.PGBouncer.ServiceExpose = &pgv2.ServiceExpose{Type: exposeType}
	}
	return cluster
}

func TestPGBouncerLoadBalancerExposed(t *testing.T) {
	t.Parallel()

	assert.True(t, pgBouncerLoadBalancerExposed(clusterWithPGBouncerExpose("LoadBalancer")))
	assert.False(t, pgBouncerLoadBalancerExposed(clusterWithPGBouncerExpose("ClusterIP")))
	assert.False(t, pgBouncerLoadBalancerExposed(clusterWithPGBouncerExpose("")))
	assert.False(t, pgBouncerLoadBalancerExposed(&pgv2.PerconaPGCluster{}))
}

func TestPGBouncerEnabled(t *testing.T) {
	t.Parallel()

	withReplicas := func(replicas *int32) *pgv2.PerconaPGCluster {
		cluster := clusterWithPGBouncerExpose("")
		cluster.Spec.Proxy.PGBouncer.Replicas = replicas
		return cluster
	}
	zero, two := int32(0), int32(2)

	assert.False(t, pgBouncerEnabled(&pgv2.PerconaPGCluster{}))
	assert.True(t, pgBouncerEnabled(withReplicas(nil)))
	assert.False(t, pgBouncerEnabled(withReplicas(&zero)))
	assert.True(t, pgBouncerEnabled(withReplicas(&two)))
}

func TestReplaceURIHost(t *testing.T) {
	t.Parallel()

	got := replaceURIHost(
		"postgresql://app:p%40ss@db-pgbouncer.ns.svc:5432/app?sslmode=require",
		"203.0.113.10",
	)
	assert.Equal(t, "postgresql://app:p%40ss@203.0.113.10:5432/app?sslmode=require", got)
}

func TestReplaceURIHost_KeepsURIWhenUnparseable(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "://bad", replaceURIHost("://bad", "203.0.113.10"))
	assert.Empty(t, replaceURIHost("", "203.0.113.10"))
}

func TestPostgresUserSecretName(t *testing.T) {
	t.Parallel()

	clusterWithSecretName := func(name string) *pgv2.PerconaPGCluster {
		cluster := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "my-pg"}}
		cluster.Spec.Users = []upstreamv1beta1.PostgresUserSpec{
			{Name: "postgres", SecretName: upstreamv1beta1.PostgresIdentifier(name)},
		}
		return cluster
	}

	t.Run("explicit secretName wins over the operator's default", func(t *testing.T) {
		t.Parallel()
		cluster := clusterWithSecretName("everest-secrets-my-pg")
		assert.Equal(t, "everest-secrets-my-pg", explicitPostgresUserSecretName(cluster))
		assert.Equal(t, "everest-secrets-my-pg", postgresUserSecretName(cluster))
	})

	t.Run("no secretName falls back to the operator's default", func(t *testing.T) {
		t.Parallel()
		cluster := clusterWithSecretName("")
		assert.Empty(t, explicitPostgresUserSecretName(cluster))
		assert.Equal(t, "my-pg-pguser-postgres", postgresUserSecretName(cluster))
	})

	t.Run("no users at all falls back to the operator's default", func(t *testing.T) {
		t.Parallel()
		cluster := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "my-pg"}}
		assert.Empty(t, explicitPostgresUserSecretName(cluster))
		assert.Equal(t, "my-pg-pguser-postgres", postgresUserSecretName(cluster))
	})
}

func TestApplyServiceExpose(t *testing.T) {
	t.Parallel()

	service := func(serviceType corev1.ServiceType) *corev1alpha1.Service {
		return &corev1alpha1.Service{ServiceType: serviceType}
	}

	tests := []struct {
		name           string
		engine         *corev1alpha1.Service
		proxy          *corev1alpha1.Service
		wantExpose     *pgv2.ServiceExpose
		wantExposeRepl *pgv2.ServiceExpose
		wantProxy      *pgv2.ServiceExpose
	}{
		{
			name: "no service leaves the operator defaults",
		},
		{
			name:      "proxy ClusterIP",
			proxy:     service(corev1.ServiceTypeClusterIP),
			wantProxy: &pgv2.ServiceExpose{Type: "ClusterIP"},
		},
		{
			name:      "proxy NodePort",
			proxy:     service(corev1.ServiceTypeNodePort),
			wantProxy: &pgv2.ServiceExpose{Type: "NodePort"},
		},
		{
			name: "proxy LoadBalancer with annotations and source ranges",
			proxy: &corev1alpha1.Service{
				ServiceType: corev1.ServiceTypeLoadBalancer,
				Annotations: map[string]string{"a": "b"},
				LoadBalancerService: &corev1alpha1.LoadBalancerService{
					SourceRanges: corev1alpha1.SourceRanges{"10.0.0.0/8"},
				},
			},
			wantProxy: &pgv2.ServiceExpose{
				Type:                     "LoadBalancer",
				Annotations:              map[string]string{"a": "b"},
				LoadBalancerSourceRanges: []string{"10.0.0.0/8"},
			},
		},
		{
			name:           "engine LoadBalancer exposes primary and replicas, independent of proxy",
			engine:         service(corev1.ServiceTypeLoadBalancer),
			wantExpose:     &pgv2.ServiceExpose{Type: "LoadBalancer"},
			wantExposeRepl: &pgv2.ServiceExpose{Type: "LoadBalancer"},
		},
		{
			name:           "engine and proxy exposure are independent",
			engine:         service(corev1.ServiceTypeLoadBalancer),
			proxy:          service(corev1.ServiceTypeClusterIP),
			wantExpose:     &pgv2.ServiceExpose{Type: "LoadBalancer"},
			wantExposeRepl: &pgv2.ServiceExpose{Type: "LoadBalancer"},
			wantProxy:      &pgv2.ServiceExpose{Type: "ClusterIP"},
		},
		{
			name: "engine LoadBalancer with annotations and source ranges",
			engine: &corev1alpha1.Service{
				ServiceType: corev1.ServiceTypeLoadBalancer,
				Annotations: map[string]string{"a": "b"},
				LoadBalancerService: &corev1alpha1.LoadBalancerService{
					SourceRanges: corev1alpha1.SourceRanges{"10.0.0.0/8"},
				},
			},
			wantExpose: &pgv2.ServiceExpose{
				Type:                     "LoadBalancer",
				Annotations:              map[string]string{"a": "b"},
				LoadBalancerSourceRanges: []string{"10.0.0.0/8"},
			},
			wantExposeRepl: &pgv2.ServiceExpose{
				Type:                     "LoadBalancer",
				Annotations:              map[string]string{"a": "b"},
				LoadBalancerSourceRanges: []string{"10.0.0.0/8"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := clusterWithPGBouncerExpose("")
			applyServiceExpose(cluster,
				corev1alpha1.ComponentSpec{Service: tt.engine},
				corev1alpha1.ComponentSpec{Service: tt.proxy},
			)
			assert.Equal(t, tt.wantExpose, cluster.Spec.Expose)
			assert.Equal(t, tt.wantExposeRepl, cluster.Spec.ExposeReplicas)
			assert.Equal(t, tt.wantProxy, cluster.Spec.Proxy.PGBouncer.ServiceExpose)
		})
	}
}

func TestBuildServiceExposeSourceRanges(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		serviceType corev1.ServiceType
		wantRanges  []string
	}{
		{name: "LoadBalancer", serviceType: corev1.ServiceTypeLoadBalancer, wantRanges: []string{"10.0.0.0/8", "192.168.1.100/32"}},
		{name: "ClusterIP", serviceType: corev1.ServiceTypeClusterIP},
		{name: "NodePort", serviceType: corev1.ServiceTypeNodePort},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			expose := buildServiceExpose(&corev1alpha1.Service{
				ServiceType: tt.serviceType,
				Annotations: map[string]string{"a": "b"},
				LoadBalancerService: &corev1alpha1.LoadBalancerService{
					SourceRanges: corev1alpha1.SourceRanges{"10.0.0.0/8", "192.168.1.100"},
				},
			})
			assert.Equal(t, string(tt.serviceType), expose.Type)
			assert.Equal(t, map[string]string{"a": "b"}, expose.Annotations)
			assert.Equal(t, tt.wantRanges, expose.LoadBalancerSourceRanges)
		})
	}
}
