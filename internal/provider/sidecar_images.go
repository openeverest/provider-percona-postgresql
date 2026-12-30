package provider

import (
	"fmt"

	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	corev1 "k8s.io/api/core/v1"
)

// gatedSidecarImage resolves the image for a sidecar whose version floats
// with the provider's own version catalog instead of an Instance field the
// owner controls directly: the log collector, pgBackRest, and the metrics
// exporters. Unlike the engine and proxy images (spec.version, an explicit
// choice the owner makes and expects to roll out), these drift to whatever
// the running provider binary's catalog resolves as its default, so a
// provider upgrade that bumps one must not roll the instance on its own.
//
// existingImage is what the live cluster already runs for this sidecar, ""
// when the cluster doesn't exist yet or the sidecar isn't configured yet: in
// either case there is nothing running to disrupt, so desiredImage applies
// directly. Once a sidecar is running, a desiredImage that differs goes
// through maintenance approval at severity (see engineRestartSeverity and
// pgBouncerRestartSeverity, depending which pods the sidecar runs in),
// exactly like resolveEngineImage's gis flavor switch; held, the existing
// image keeps running until approved.
func gatedSidecarImage(c *controller.Context, severity controller.MaintenanceSeverity, component, existingImage, desiredImage string) string {
	if desiredImage == "" || existingImage == "" || existingImage == desiredImage {
		return desiredImage
	}
	token := component + "-image-" + desiredImage
	description := fmt.Sprintf("update the %s image to %s", component, desiredImage)
	if !c.RequestMaintenance(token, description, severity) {
		return existingImage
	}
	return desiredImage
}

// gatedPGBackRestImage resolves the pgBackRest image through
// gatedSidecarImage while live has backups enabled. While they are disabled
// the operator adds no pgBackRest container to any pod, whatever the replica
// count, so changing the image restarts nothing and there is nothing to
// approve. Only live counts, not the desired spec: enabling backups rolls the
// pods to add the containers anyway, so they should start on desiredImage
// rather than need a second restart later.
func gatedPGBackRestImage(c *controller.Context, live *pgv2.PerconaPGCluster, desiredImage string) string {
	// The operator treats an unset spec.backups.enabled as enabled.
	if enabled := live.Spec.Backups.Enabled; enabled != nil && !*enabled {
		return desiredImage
	}
	return gatedSidecarImage(c, engineRestartSeverity(live), "pgBackRest", live.Spec.Backups.PGBackRest.Image, desiredImage)
}

// existingContainerImage returns the image of the container named name in
// containers, "" when none of them has that name.
func existingContainerImage(containers []corev1.Container, name string) string {
	for _, container := range containers {
		if container.Name == name {
			return container.Image
		}
	}
	return ""
}
