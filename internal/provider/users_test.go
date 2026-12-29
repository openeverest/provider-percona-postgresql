package provider

import (
	"testing"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestApplyUsers_NoAutoCreateUserSchema checks that an Instance adopting a
// cluster whose postgres user lists no databases still renders Databases
// (needed for the Secret keys) without the operator creating a new schema
// for it: see https://github.com/openeverest/provider-percona-postgresql/issues/152.
func TestApplyUsers_NoAutoCreateUserSchema(t *testing.T) {
	cluster := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "my-pg"}}
	applyUsers(cluster, "everest-secrets-my-pg")

	require.NotNil(t, cluster.Spec.AutoCreateUserSchema)
	assert.False(t, *cluster.Spec.AutoCreateUserSchema)
	require.Len(t, cluster.Spec.Users, 1)
	user := cluster.Spec.Users[0]
	assert.Equal(t, upstreamv1beta1.PostgresIdentifier(defaultUsername), user.Name)
	assert.Equal(t, []upstreamv1beta1.PostgresIdentifier{"postgres"}, user.Databases)
}

// TestApplyUsers_SecretName checks the postgres user's Secret is the
// operator's default for new and adopted clusters alike.
func TestApplyUsers_SecretName(t *testing.T) {
	for name, tc := range map[string]struct {
		live string
		want upstreamv1beta1.PostgresIdentifier
	}{
		"a new cluster leaves it to the operator's default": {},
		"a cluster adopted from OpenEverest v1 moves to the default": {
			live: "everest-secrets-my-pg",
			want: "my-pg-pguser-postgres",
		},
		"a cluster that already names the default keeps it": {
			live: "my-pg-pguser-postgres",
			want: "my-pg-pguser-postgres",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "my-pg"}}
			applyUsers(cluster, tc.live)
			require.Len(t, cluster.Spec.Users, 1)
			assert.Equal(t, tc.want, cluster.Spec.Users[0].SecretName)
		})
	}
	assert.Equal(t, "my-pg-pguser-postgres", postgresUserSecret("my-pg"))
}
