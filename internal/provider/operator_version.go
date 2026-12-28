package provider

import (
	"errors"
	"fmt"
	"os"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
)

// operatorImageRepo identifies the bundled Percona PostgreSQL operator's
// container image, independent of the Helm release name its Deployment
// carries.
const operatorImageRepo = "percona/percona-postgresql-operator"

const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// currentNamespace returns the namespace this provider runs in — the chart's
// release namespace, which is also where the operator subchart deploys.
// Overridable in tests.
var currentNamespace = func() (string, error) {
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns, nil
	}
	data, err := os.ReadFile(inClusterNamespaceFile)
	if err != nil {
		return "", fmt.Errorf("determining provider namespace: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}

// runningOperator describes the Percona PostgreSQL operator Deployment(s)
// found next to the provider.
type runningOperator struct {
	// version is the operator's version, parsed from the image tag of its
	// Deployment's pod template.
	version string
	// rolledOut reports that every matching Deployment has finished rolling
	// out (see deploymentRolledOut), so no pod of an earlier version can
	// still be running and reconciling clusters. version alone only says
	// what the pods will run once the rollout completes.
	rolledOut bool
}

// operatorVersion returns the version of the Percona PostgreSQL operator
// actually running, parsed from its Deployment's image tag. The Deployment
// is discovered by image rather than name because the subchart derives its
// name from the Helm release. Multiple matches with conflicting tags are an
// error rather than a coin flip.
func operatorVersion(c *controller.Context) (string, error) {
	op, err := discoverOperator(c)
	return op.version, err
}

// discoverOperator finds the operator Deployment(s) the way operatorVersion
// describes and also reports whether their rollout is complete.
func discoverOperator(c *controller.Context) (runningOperator, error) {
	namespace, err := currentNamespace()
	if err != nil {
		return runningOperator{}, err
	}
	deployments := &appsv1.DeploymentList{}
	if err := c.Client().List(c.Context(), deployments, client.InNamespace(namespace)); err != nil {
		return runningOperator{}, fmt.Errorf("listing deployments in %q: %w", namespace, err)
	}
	op := runningOperator{rolledOut: true}
	for i := range deployments.Items {
		d := &deployments.Items[i]
		matched := false
		for _, container := range d.Spec.Template.Spec.Containers {
			tag, ok := operatorImageTag(container.Image)
			if !ok {
				continue
			}
			if op.version != "" && op.version != tag {
				return runningOperator{}, fmt.Errorf("multiple PostgreSQL operator deployments with conflicting versions (%s, %s) in namespace %q", op.version, tag, namespace)
			}
			op.version = tag
			matched = true
		}
		if matched && !deploymentRolledOut(d) {
			op.rolledOut = false
		}
	}
	if op.version == "" {
		return runningOperator{}, errors.New("PostgreSQL operator deployment not found in namespace " + namespace)
	}
	return op, nil
}

// deploymentRolledOut reports whether d has finished rolling out, with the
// same checks as "kubectl rollout status": the controller has observed the
// current spec, every desired replica runs the current pod template, no pod
// of an older template is left, and every updated replica is available.
func deploymentRolledOut(d *appsv1.Deployment) bool {
	desired := int32(1)
	if d.Spec.Replicas != nil {
		desired = *d.Spec.Replicas
	}
	return d.Status.ObservedGeneration >= d.Generation &&
		d.Status.UpdatedReplicas >= desired &&
		d.Status.Replicas <= d.Status.UpdatedReplicas &&
		d.Status.AvailableReplicas >= d.Status.UpdatedReplicas
}

// operatorImageTag returns the version tag when image is an operator image
// reference. The tag is everything after the last colon (a registry may carry
// a port, which sits before the first slash), with any digest stripped first;
// digest-only references carry no version and are skipped.
func operatorImageTag(image string) (string, bool) {
	image, _, _ = strings.Cut(image, "@")
	repo, tag := image, ""
	if i := strings.LastIndex(image, ":"); i >= 0 && !strings.Contains(image[i:], "/") {
		repo, tag = image[:i], image[i+1:]
	}
	if tag == "" || !strings.HasSuffix(repo, operatorImageRepo) {
		return "", false
	}
	return strings.TrimPrefix(tag, "v"), true
}
