package provider

import (
	"testing"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
)

// TestApplyUsers_NoAutoCreateUserSchema checks that an Instance adopting a
// cluster whose postgres user lists no databases still renders Databases
// (needed for the Secret keys) without the operator creating a new schema
// for it: see https://github.com/openeverest/provider-percona-postgresql/issues/152.
func TestApplyUsers_NoAutoCreateUserSchema(t *testing.T) {
	cluster := &pgv2.PerconaPGCluster{}
	applyUsers(cluster, "existing-secret")

	if cluster.Spec.AutoCreateUserSchema == nil || *cluster.Spec.AutoCreateUserSchema {
		t.Fatalf("AutoCreateUserSchema = %v, want pointer to false", cluster.Spec.AutoCreateUserSchema)
	}

	if len(cluster.Spec.Users) != 1 {
		t.Fatalf("Users = %#v, want exactly one user", cluster.Spec.Users)
	}
	user := cluster.Spec.Users[0]
	if user.Name != defaultUsername {
		t.Errorf("Users[0].Name = %q, want %q", user.Name, defaultUsername)
	}
	wantDatabases := []upstreamv1beta1.PostgresIdentifier{"postgres"}
	if len(user.Databases) != len(wantDatabases) || user.Databases[0] != wantDatabases[0] {
		t.Errorf("Users[0].Databases = %v, want %v", user.Databases, wantDatabases)
	}
	if string(user.SecretName) != "existing-secret" {
		t.Errorf("Users[0].SecretName = %q, want %q", user.SecretName, "existing-secret")
	}
}

