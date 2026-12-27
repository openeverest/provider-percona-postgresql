// Package components contains parameters types for provider component types.
//
// Each struct here corresponds to a component type defined in versions.yaml
// and is converted to an OpenAPI schema during generation.
// Add fields when a component type needs custom parameters beyond
// what the base Instance spec provides.
//
// +k8s:openapi-gen=true
package components

// PgbouncerParameters defines custom parameters for pgbouncer components.
type PgbouncerParameters struct {
	// Configuration allows specifying custom PgBouncer configuration
	// parameters as a YAML document of flat key/value pairs, e.g.:
	//
	//   max_client_conn: "500"
	//   default_pool_size: 20
	//   query_wait_timeout: 30
	//
	// applied on top of, and overriding, the operator's built-in defaults.
	// More info: https://www.pgbouncer.org/config.html
	// +optional
	Configuration string `json:"configuration,omitempty"`
}

// PostgresqlParameters defines custom parameters for postgresql components.
type PostgresqlParameters struct {
	// Configuration allows specifying custom PostgreSQL configuration
	// parameters as a YAML document of flat key/value pairs, e.g.:
	//
	//   max_connections: "500"
	//   shared_buffers: 1GB
	//   wal_level: replica
	//
	// applied on top of, and overrides, the operator's built-in defaults.
	// +optional
	Configuration string `json:"configuration,omitempty"`

	// PgHBA declares which clients may connect to which databases as which
	// users: pg_hba.conf records, one per line, such as
	//
	//   hostssl orders orders_app 10.0.0.0/8 scram-sha-256
	//   host    orders all        all        reject
	//
	// Blank lines and # comments are ignored. Records are checked in order,
	// after the operator's own rules (replication, pgBouncer, monitoring) and
	// before the default rule that lets every user in over TLS with a
	// password, so end with a reject record to allow only what is listed.
	// Records may be host, hostssl or hostnossl with the methods
	// scram-sha-256, md5, cert, ldap, radius or reject; trust is not allowed.
	// With tls.mode requireTLS, unencrypted connections stay rejected.
	// +optional
	PgHBA string `json:"pgHBA,omitempty"`

	// LogCollector configures the operator's log collector: a Fluent Bit
	// "logs" sidecar on each instance pod that streams PostgreSQL and
	// pgBackRest logs to its stdout as JSON, plus a "logrotate" sidecar that
	// caps the log files on the data volume.
	// +optional
	LogCollector *LogCollectorParameters `json:"logCollector,omitempty"`

	// GIS switches the engine to the PostGIS variant of the Percona
	// Distribution for PostgreSQL image and creates the postgis extension.
	// +optional
	GIS *GISParameters `json:"gis,omitempty"`

	// StorageReclaimPolicy controls what happens to the data volumes when the
	// Instance is deleted: "Delete" (default) removes them; "Retain" keeps them
	// and the database user Secrets, so an Instance with the same name in the
	// same namespace starts on the old data.
	// +optional
	StorageReclaimPolicy string `json:"storageReclaimPolicy,omitempty"`
}

// GISParameters configures the PostGIS spatial extension for the engine.
type GISParameters struct {
	// Enabled selects the PostGIS build of the engine image for the
	// instance's PostgreSQL version instead of the plain image, and creates
	// the postgis extension in the postgres database (CREATE EXTENSION
	// postgis). Switching it restarts every instance pod with the new image
	// (a rolling restart); on an existing instance this requires
	// maintenance approval (spec.maintenance), a newly created instance
	// applies it immediately. Turning it back off does not remove the
	// already-installed extension or revert the image by itself.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// LogCollectorParameters configures the log collector.
type LogCollectorParameters struct {
	// Enabled turns the log collector on or off. Unset turns it on for new
	// instances and leaves existing ones as they are (off for instances
	// created before the log collector was available). Changing it restarts
	// the instance pods.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}
