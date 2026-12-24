package provider

import (
	"encoding/json"
	"fmt"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/openeverest/provider-percona-postgresql/definition/components"
)

// componentTypeFluentBit is the catalog entry for the log collector image.
const componentTypeFluentBit = "fluentbit"

// logCollectorEnabled returns the engine's logCollector.enabled parameter,
// nil when unset.
func logCollectorEnabled(engine corev1alpha1.ComponentSpec) (*bool, error) {
	if engine.Parameters == nil || len(engine.Parameters.Raw) == 0 {
		return nil, nil
	}
	params := &components.PostgresqlParameters{}
	if err := json.Unmarshal(engine.Parameters.Raw, params); err != nil {
		return nil, fmt.Errorf("decode engine component parameters: %w", err)
	}
	if params.LogCollector == nil {
		return nil, nil
	}
	return params.LogCollector.Enabled, nil
}

// applyLogCollector configures the operator's log collector. With enabled
// unset, the operator turns it on for a new cluster and keeps an existing
// cluster's state, so upgrading the provider doesn't restart existing
// instances. Without an image in the catalog, it's left out (off) unless
// explicitly enabled, which Validate rejects.
//
// image is the provider's current catalog default; it floats across
// provider releases, unlike spec.version. existingImage is what the live
// cluster already runs ("" for a new cluster, or one that doesn't run the
// log collector yet), so a provider upgrade that bumps the catalog's default
// goes through maintenance approval instead of rolling the instance pods on
// its own (see gatedSidecarImage). live is that same cluster, used only to
// classify the restart's severity (see engineRestartSeverity).
func applyLogCollector(c *controller.Context, live *pgv2.PerconaPGCluster, cluster *pgv2.PerconaPGCluster, enabled *bool, existingImage, image string) error {
	if image == "" {
		if enabled != nil && *enabled {
			return fmt.Errorf("cannot resolve the %s image from the versions catalog", componentTypeFluentBit)
		}
		return nil
	}
	image = gatedSidecarImage(c, engineRestartSeverity(live), "log collector", existingImage, image)
	cluster.Spec.LogCollector = &pgv2.LogCollectorSpec{
		Enabled: enabled,
		Image:   image,
		// The logs and logrotate sidecars (and the init container) share these.
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("64Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("350m"),
				corev1.ResourceMemory: resource.MustParse("200Mi"),
			},
		},
	}
	return nil
}
