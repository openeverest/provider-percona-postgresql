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

// operatorVersion returns the version of the Percona PostgreSQL operator
// actually running, parsed from its Deployment's image tag. The Deployment
// is discovered by image rather than name because the subchart derives its
// name from the Helm release. Multiple matches with conflicting tags are an
// error rather than a coin flip.
func operatorVersion(c *controller.Context) (string, error) {
	namespace, err := currentNamespace()
	if err != nil {
		return "", err
	}
	deployments := &appsv1.DeploymentList{}
	if err := c.Client().List(c.Context(), deployments, client.InNamespace(namespace)); err != nil {
		return "", fmt.Errorf("listing deployments in %q: %w", namespace, err)
	}
	version := ""
	for _, d := range deployments.Items {
		for _, container := range d.Spec.Template.Spec.Containers {
			tag, ok := operatorImageTag(container.Image)
			if !ok {
				continue
			}
			if version != "" && version != tag {
				return "", fmt.Errorf("multiple PostgreSQL operator deployments with conflicting versions (%s, %s) in namespace %q", version, tag, namespace)
			}
			version = tag
		}
	}
	if version == "" {
		return "", errors.New("PostgreSQL operator deployment not found in namespace " + namespace)
	}
	return version, nil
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
