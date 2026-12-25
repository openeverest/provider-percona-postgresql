package provider

import (
	"context"
	"testing"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

func reclaimInstance(parameters string) *corev1alpha1.Instance {
	engine := corev1alpha1.ComponentSpec{}
	if parameters != "" {
		engine.Parameters = &runtime.RawExtension{Raw: []byte(parameters)}
	}
	return &corev1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "ns"},
		Spec: corev1alpha1.InstanceSpec{
			Components: map[string]corev1alpha1.ComponentSpec{common.ComponentEngine: engine},
		},
	}
}

func reclaimContext(t *testing.T, parameters string, objs ...client.Object) (*controller.Context, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, pgv2.AddToScheme(scheme))
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return controller.NewContext(context.Background(), k8s, reclaimInstance(parameters), common.ProviderName), k8s
}

func TestCleanupSyncsDeletePVCFinalizer(t *testing.T) {
	for name, tc := range map[string]struct {
		parameters string
		finalizers []string
		want       []string
	}{
		"Retain drops the finalizer of an existing cluster": {
			parameters: `{"storageReclaimPolicy":"Retain"}`,
			finalizers: []string{finalizerDeleteSSL, finalizerDeletePVC},
			want:       []string{finalizerDeleteSSL},
		},
		"unset adds it back": {
			finalizers: []string{finalizerDeleteSSL},
			want:       []string{finalizerDeleteSSL, finalizerDeletePVC},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, k8s := reclaimContext(t, tc.parameters, &pgv2.PerconaPGCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "ns", Finalizers: tc.finalizers},
			})

			require.Error(t, New().Cleanup(c), "Cleanup waits for the cluster to be gone")

			cluster := &pgv2.PerconaPGCluster{}
			require.NoError(t, k8s.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "db"}, cluster))
			assert.False(t, cluster.DeletionTimestamp.IsZero())
			assert.Equal(t, tc.want, cluster.Finalizers)
		})
	}
}

func TestCleanupKeepsUserSecretsWithRetainedData(t *testing.T) {
	secret := func(name, role string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: map[string]string{
			"postgres-operator.crunchydata.com/cluster": "db",
			"postgres-operator.crunchydata.com/role":    role,
		}}}
	}
	for parameters, want := range map[string][]string{
		"":                                  nil,
		`{"storageReclaimPolicy":"Retain"}`: {"user"},
	} {
		c, k8s := reclaimContext(t, parameters, secret("user", "pguser"), secret("tls", "pgbackrest"))

		require.NoError(t, New().Cleanup(c))

		list := &corev1.SecretList{}
		require.NoError(t, k8s.List(context.Background(), list))
		var names []string
		for _, s := range list.Items {
			names = append(names, s.Name)
		}
		assert.Equal(t, want, names, parameters)
	}
}

func TestValidateStorageReclaimPolicy(t *testing.T) {
	for parameters, valid := range map[string]bool{
		"":                                   true,
		`{"storageReclaimPolicy":"Retain"}`:  true,
		`{"storageReclaimPolicy":"Delete"}`:  true,
		`{"storageReclaimPolicy":"delete"}`:  false,
		`{"storageReclaimPolicy":"Recycle"}`: false,
	} {
		err := validateStorageReclaimPolicy(reclaimInstance(parameters).Spec.Components[common.ComponentEngine])
		assert.Equal(t, valid, err == nil, "%s: %v", parameters, err)
	}
}
