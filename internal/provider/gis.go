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
// version in effect. PostGIS images are tagged on their own release cadence
// and don't always share the matching postgresql entry's exact build suffix,
// so it first looks for an exact version match and, failing that, falls back
// to the newest postgis image for the same PostgreSQL major version.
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

	major, ok := parseMajorVersion(engineVersion)
	if !ok {
		if best := controller.GetDefaultVersion(spec, componentTypePostgreSQLGis); best != nil {
			return best.Image, nil
		}
		return "", fmt.Errorf("cannot resolve a postgis image: no usable engine version to match against")
	}

	var best *corev1alpha1.ComponentVersion
	for i := range ct.Versions {
		v := &ct.Versions[i]
		vMajor, ok := parseMajorVersion(v.Version)
		if !ok || vMajor != major {
			continue
		}
		if best == nil || versionLess(best.Version, v.Version) {
			best = v
		}
	}
	if best == nil {
		return "", fmt.Errorf("the provider's catalog has no postgis image for PostgreSQL major version %d", major)
	}
	return best.Image, nil
}

// versionLess reports whether a orders before b, comparing their dot/dash
// separated numeric components in order (e.g. "17.9-1" < "17.12.1-2").
// Non-numeric separators are ignored; this is only meant to compare the
// version strings the catalog itself uses, not arbitrary semver.
func versionLess(a, b string) bool {
	as, bs := versionParts(a), versionParts(b)
	for i := 0; i < len(as) || i < len(bs); i++ {
		var av, bv int
		if i < len(as) {
			av = as[i]
		}
		if i < len(bs) {
			bv = bs[i]
		}
		if av != bv {
			return av < bv
		}
	}
	return false
}

func versionParts(v string) []int {
	var parts []int
	num := -1
	for _, r := range v {
		if r >= '0' && r <= '9' {
			d := int(r - '0')
			if num < 0 {
				num = d
			} else {
				num = num*10 + d
			}
			continue
		}
		if num >= 0 {
			parts = append(parts, num)
			num = -1
		}
	}
	if num >= 0 {
		parts = append(parts, num)
	}
	return parts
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
func resolveEngineImage(c *controller.Context, spec *corev1alpha1.ProviderSpec, engine corev1alpha1.ComponentSpec, engineVersion, existingImage string) (string, error) {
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
		controller.MaintenanceRollingRestart,
	) {
		return existingImage, nil
	}
	return desired, nil
}

// applyGISInitSQL arranges for the postgis extension to be created once the
// gis image is in use. The operator tracks the ConfigMap's content and
// reruns the init job when it changes, so enabling gis later (not only at
// creation) still gets the extension created.
func applyGISInitSQL(c *controller.Context, cluster *pgv2.PerconaPGCluster, gisEnabled bool) error {
	if !gisEnabled {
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
