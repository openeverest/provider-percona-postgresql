package provider

import (
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
)

// applyUsers sets spec.users and spec.autoCreateUserSchema. existingUserSecretName
// carries forward an existing secretName so a cluster adopted from
// OpenEverest v1 (whose field manager previously owned it) keeps its Secret:
// once we stop rendering a field, its last value survives until something
// else clears it, and the operator would then regenerate credentials under
// its own default name. New clusters leave this "" and get the operator's
// default.
func applyUsers(cluster *pgv2.PerconaPGCluster, existingUserSecretName string) {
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
			SecretName: upstreamv1beta1.PostgresIdentifier(existingUserSecretName),
		},
	}
}

