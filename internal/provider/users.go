package provider

import (
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
)

// applyUsers sets spec.users and spec.autoCreateUserSchema.
//
// The postgres user's Secret is the operator's default,
// postgresUserSecret. New clusters leave secretName empty, which names it:
// rendering it would hit the field's 63-character limit for long names,
// which the default doesn't have. A cluster whose spec names a Secret,
// liveSecretName, is one adopted from OpenEverest v1, whose
// everest-secrets-<name> the migration to OpenEverest 2.0 retires, or one
// this provider already named: it renders the default explicitly, so that
// server-side apply replaces the name v1's field manager set. The operator
// finds the user's current Secret by its labels, not its name, and copies
// the password and its verifier to the Secret spec.users names: the
// password doesn't change and no pod restarts.
func applyUsers(cluster *pgv2.PerconaPGCluster, liveSecretName string) {
	secretName := ""
	if liveSecretName != "" {
		secretName = postgresUserSecret(cluster.Name)
	}
	// Listing "postgres" in Databases is only there to make the operator
	// populate the Secret's dbname/uri/pgbouncer-uri keys; it must not also
	// make the operator create a same-named schema for the user. With
	// autoCreateUserSchema on (the operator's default), it would: the
	// "postgres" user's search_path then resolves unqualified objects to
	// that new schema before "public", silently diverging from stock
	// PostgreSQL and from how OpenEverest v1 clusters we adopt already
	// behave. We render autoCreateUserSchema: false for every cluster,
	// adopted or new, so this never happens.
	autoCreateUserSchema := false
	cluster.Spec.AutoCreateUserSchema = &autoCreateUserSchema
	cluster.Spec.Users = []upstreamv1beta1.PostgresUserSpec{
		{
			Name:       defaultUsername,
			Databases:  []upstreamv1beta1.PostgresIdentifier{"postgres"},
			SecretName: upstreamv1beta1.PostgresIdentifier(secretName),
		},
	}
}


// postgresUserSecret is the Secret of the postgres user of the cluster
// named cluster: the operator's default, <cluster>-pguser-postgres.
func postgresUserSecret(cluster string) string {
	return cluster + "-pguser-" + defaultUsername
}
