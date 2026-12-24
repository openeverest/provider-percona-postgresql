package provider

import (
	"encoding/json"
	"fmt"
	"strings"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	crunchyv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/openeverest/provider-percona-postgresql/definition/components"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

// componentTypePostgreSQLGis is the catalog entry for the PostGIS variant of
// the engine image (definition/versions.yaml). It is not referenced by any
// component or version bundle: the engine component always has type
// "postgresql", and Sync chooses between the two catalogs at runtime based
// on the gis.enabled parameter.
const componentTypePostgreSQLGis = "postgresqlGis"

// gisImageRepo identifies a PostGIS image by its repository, to tell apart an
// image already applied to the cluster from a plain postgresql one, without
// needing a dedicated status field.
const gisImageRepo = "percona-distribution-postgresql-with-postgis"

// gisInitSQL is run once, by the operator's databaseInitSQL job, to turn on
// the extension the PostGIS image ships but does not enable by itself.
// IF NOT EXISTS makes it safe to run again if the ConfigMap changes.
const gisInitSQL = "CREATE EXTENSION IF NOT EXISTS postgis;\n"

// gisInitSQLKey is the ConfigMap data key the SQL above is stored under.
const gisInitSQLKey = "gis-init.sql"

// engineGISEnabled returns the engine's gis.enabled parameter, false when
// unset.
func engineGISEnabled(engine corev1alpha1.ComponentSpec) (bool, error) {
	if engine.Parameters == nil || len(engine.Parameters.Raw) == 0 {
		return false, nil
	}
	params := &components.PostgresqlParameters{}
	if err := json.Unmarshal(engine.Parameters.Raw, params); err != nil {
		return false, fmt.Errorf("decode engine component parameters: %w", err)
	}
	if params.GIS == nil || params.GIS.Enabled == nil {
		return false, nil
	}
	return *params.GIS.Enabled, nil
}

// gisImageForVersion resolves the PostGIS variant image for the engine
// version in effect. Percona's compatibility matrix pairs each postgresql
// version with exactly one postgis image, keyed by that same version — not
// by matching build suffixes (e.g. postgresql 17.10-1 pairs with postgis
// 17.10-2, a different build than 17.10-1 itself, and not some newer
// 17.x postgis build either). So this is a plain, exact lookup in the
// postgresqlGis catalog by engineVersion; there is no sensible fallback to
// "same major, newest build" without risking an image built against a
// different, incompatible PostgreSQL server ABI.
func gisImageForVersion(spec *corev1alpha1.ProviderSpec, engineVersion string) (string, error) {
	ct, ok := spec.ComponentTypes[componentTypePostgreSQLGis]
	if !ok {
		return "", fmt.Errorf("the provider's catalog has no %q component type for gis", componentTypePostgreSQLGis)
	}
	for _, v := range ct.Versions {
		if v.Version == engineVersion {
			return v.Image, nil
		}
	}
	if engineVersion == "" {
		return "", fmt.Errorf("cannot resolve a postgis image: no engine version to match against")
	}
	return "", fmt.Errorf("the provider's catalog has no postgis image paired with postgresql version %q", engineVersion)
}

// validateEngineGIS checks that the gis.enabled parameter, if true, resolves
// to an image.
func validateEngineGIS(spec *corev1alpha1.ProviderSpec, engine corev1alpha1.ComponentSpec, engineVersion string) error {
	enabled, err := engineGISEnabled(engine)
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	_, err = gisImageForVersion(spec, engineVersion)
	return err
}

// resolveEngineImage picks the engine image: the user's explicit override,
// or else the postgis or plain postgresql catalog image for engineVersion,
// chosen by the gis.enabled parameter.
//
// Switching the gis flavor on an existing cluster restarts every instance
// pod with a new image, so (unlike a plain version/image change, which this
// provider already applies without gating) it goes through maintenance
// approval as a rolling restart. A cluster that doesn't exist yet, or whose
// image already matches what gis.enabled calls for, applies without asking:
// there is nothing running to disrupt, or nothing to change.
//
// live is the cluster as it is now, used only to classify the restart's
// severity (see engineRestartSeverity): a single running engine replica
// turns the switch into an outage rather than a blip.
func resolveEngineImage(c *controller.Context, live *pgv2.PerconaPGCluster, spec *corev1alpha1.ProviderSpec, engine corev1alpha1.ComponentSpec, engineVersion, existingImage string) (string, error) {
	if engine.Image != "" {
		return engine.Image, nil
	}

	gisEnabled, err := engineGISEnabled(engine)
	if err != nil {
		return "", err
	}

	var desired string
	if gisEnabled {
		desired, err = gisImageForVersion(spec, engineVersion)
		if err != nil {
			return "", err
		}
	} else {
		if engineVersion != "" {
			desired = controller.GetImageForVersion(spec, common.ComponentEngine, engineVersion)
		}
		if desired == "" {
			desired = controller.GetDefaultImage(spec, componentTypePostgreSQL)
		}
		if desired == "" {
			return "", fmt.Errorf("cannot resolve default postgres image from versions catalog")
		}
	}

	if existingImage == "" || existingImage == desired {
		return desired, nil
	}
	if strings.Contains(existingImage, gisImageRepo) == gisEnabled {
		// The image changed for a reason other than the gis toggle (e.g. a
		// version bump within the same flavor); that already applies today
		// without gating.
		return desired, nil
	}

	token := "gis-image-" + desired
	action := "enable"
	if !gisEnabled {
		action = "disable"
	}
	if !c.RequestMaintenance(token,
		fmt.Sprintf("switch the engine image to %s to %s PostGIS", desired, action),
		engineRestartSeverity(live),
	) {
		return existingImage, nil
	}
	return desired, nil
}

// applyGISInitSQL arranges for the postgis extension to be created once the
// gis image is in use. The operator tracks the ConfigMap's content and
// reruns the init job when it changes, so enabling gis later (not only at
// creation) still gets the extension created.
//
// imageRolledOut must be false while any existing PostgreSQL pod still runs
// an image other than the one just applied: the operator's init-SQL job runs
// once, against whichever pod is primary right now, the very first time
// spec.databaseInitSQL is set, and never retries, not even if the ConfigMap's
// content changes later. Setting it in the same reconcile as a flavor switch
// races the rolling restart: if the job reaches the old, still-running pod
// first, "CREATE EXTENSION postgis" fails there (the extension isn't part of
// the plain image), psql exits 0 anyway without --set ON_ERROR_STOP, and the
// operator marks the job permanently done regardless. So this is deferred
// until engineImageRolledOut confirms every pod already runs the new image,
// including the primary.
func applyGISInitSQL(c *controller.Context, cluster *pgv2.PerconaPGCluster, gisEnabled, imageRolledOut bool) error {
	if !gisEnabled || !imageRolledOut {
		return nil
	}
	name := c.Name() + "-gis-init"
	if err := c.Apply(&corev1.ConfigMap{
		ObjectMeta: c.ObjectMeta(name),
		Data:       map[string]string{gisInitSQLKey: gisInitSQL},
	}); err != nil {
		return fmt.Errorf("apply gis init SQL ConfigMap %q: %w", name, err)
	}
	cluster.Spec.DatabaseInitSQL = &crunchyv1beta1.DatabaseInitSQL{
		Name: name,
		Key:  gisInitSQLKey,
	}
	return nil
}

// engineImageRolledOut reports whether every current PostgreSQL pod of the
// cluster already runs image. A cluster with no PostgreSQL pods yet (not
// created, or not yet scheduled) counts as rolled out: there is nothing
// running an older image to race against, since no such cluster ever ran a
// different one.
func engineImageRolledOut(c *controller.Context, image string) (bool, error) {
	if image == "" {
		return false, nil
	}
	pods, err := listUncached[corev1.Pod](c, "PodList",
		client.MatchingLabels{labelCluster: c.Name(), labelData: dataPostgres})
	if err != nil {
		return false, fmt.Errorf("list PostgreSQL pods of cluster %q: %w", c.Name(), err)
	}
	for i := range pods {
		for _, container := range pods[i].Spec.Containers {
			if container.Name == containerDatabase && container.Image != image {
				return false, nil
			}
		}
	}
	return true, nil
}
