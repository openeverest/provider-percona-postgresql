// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"fmt"
	"slices"

	apicommon "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	crunchyv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
)

// Labels the operator puts on instance pods; its naming package is internal.
const (
	labelCluster     = "postgres-operator.crunchydata.com/cluster"
	labelInstanceSet = "postgres-operator.crunchydata.com/instance-set"
)

// operatorSpreadKeys are the topology keys of the soft spread the operator
// always adds to instance pods, with no way to turn it off.
var operatorSpreadKeys = []string{corev1.LabelHostname, corev1.LabelTopologyZone}

func operatorSpread(topologyKey string) corev1.TopologySpreadConstraint {
	return corev1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       topologyKey,
		WhenUnsatisfiable: corev1.ScheduleAnyway,
	}
}

func collidesWithOperatorSpread(c corev1.TopologySpreadConstraint) bool {
	return c.WhenUnsatisfiable == corev1.ScheduleAnyway && slices.Contains(operatorSpreadKeys, c.TopologyKey)
}

// validateSpreadConstraints makes a user list state every constraint that
// applies: it must include the operator's soft spread across nodes and zones
// as is, since Kubernetes rejects two constraints with the same topologyKey and
// whenUnsatisfiable.
func validateSpreadConstraints(policy *apicommon.SchedulingPolicy) error {
	if policy == nil || policy.TopologySpreadConstraints == nil {
		return nil
	}
	found := map[string]bool{}
	for _, c := range *policy.TopologySpreadConstraints {
		if !collidesWithOperatorSpread(c) {
			continue
		}
		if !equality.Semantic.DeepEqual(c, operatorSpread(c.TopologyKey)) {
			return fmt.Errorf("topologySpreadConstraints: %s with ScheduleAnyway is fixed by the operator as {maxSkew: 1} without a selector", c.TopologyKey)
		}
		found[c.TopologyKey] = true
	}
	for _, key := range operatorSpreadKeys {
		if !found[key] {
			return fmt.Errorf("topologySpreadConstraints must include {topologyKey: %s, whenUnsatisfiable: ScheduleAnyway, maxSkew: 1}: the operator always applies it", key)
		}
	}
	return nil
}

// instanceSpreadConstraints returns the spread constraints to hand to the
// operator: the user's list without the two it adds itself, or nil to leave
// spreading to its default.
func instanceSpreadConstraints(policy *apicommon.SchedulingPolicy, clusterName, instanceSet string) []corev1.TopologySpreadConstraint {
	if policy == nil || policy.TopologySpreadConstraints == nil {
		return nil
	}
	var own []corev1.TopologySpreadConstraint
	for _, c := range *policy.TopologySpreadConstraints {
		if !collidesWithOperatorSpread(c) {
			own = append(own, c)
		}
	}
	return controller.TopologySpreadConstraints(&apicommon.SchedulingPolicy{TopologySpreadConstraints: &own}, map[string]string{
		labelCluster:     clusterName,
		labelInstanceSet: instanceSet,
	})
}

// engineInstanceSetToken identifies the one pending maintenance action for
// the engine InstanceSets[0] Pod template. There is only ever one such
// action in flight at a time -- the operator restarts the Pod once no
// matter how many of resources/affinity/topologySpreadConstraints changed
// -- so a fixed token is enough; a later call with a different desired
// state before this one is approved just updates the pending description
// below instead of opening a second occurrence.
const engineInstanceSetToken = "engine-pod-template"

// applyEngineInstanceSet sets the engine InstanceSet's compute resources and
// scheduling (affinity, topology spread constraints), gating any change on
// an existing cluster behind maintenance approval.
//
// The upstream Crunchy operator bakes all three straight into the instance
// StatefulSet's Pod template (generateInstanceStatefulSetIntent) and runs
// that StatefulSet with the OnDelete update strategy, picking up a changed
// template itself by deleting the Pod once its revision falls behind
// (rolloutInstances) rather than letting Kubernetes roll it automatically.
// So changing any of them restarts the instance Pod as soon as it is
// applied -- a short failover if it lands on the primary. A cluster that
// doesn't exist yet (existing == nil) has nothing running to disrupt, so it
// applies directly.
func applyEngineInstanceSet(c *controller.Context, instanceSet *pgv2.PGInstanceSetSpec, resources corev1.ResourceRequirements, affinity *corev1.Affinity, spread []corev1.TopologySpreadConstraint, existing *pgv2.PerconaPGCluster) {
	if existing == nil || len(existing.Spec.InstanceSets) == 0 {
		instanceSet.Resources = resources
		instanceSet.Affinity = affinity
		instanceSet.TopologySpreadConstraints = spread
		return
	}

	current := existing.Spec.InstanceSets[0]
	unchanged := equality.Semantic.DeepEqual(current.Resources, resources) &&
		equality.Semantic.DeepEqual(current.Affinity, affinity) &&
		equality.Semantic.DeepEqual(current.TopologySpreadConstraints, spread)
	if unchanged || c.RequestMaintenance(engineInstanceSetToken,
		"restart the PostgreSQL instance pod to apply new resources, affinity or topology spread constraints",
		controller.MaintenanceRollingRestart,
	) {
		instanceSet.Resources = resources
		instanceSet.Affinity = affinity
		instanceSet.TopologySpreadConstraints = spread
		return
	}

	// Not approved: keep what is currently running.
	instanceSet.Resources = current.Resources
	instanceSet.Affinity = current.Affinity
	instanceSet.TopologySpreadConstraints = current.TopologySpreadConstraints
}

// applyProxyScheduling places the PGBouncer pods. Unlike the postgres
// instance set, the operator does not force any affinity or topology spread
// of its own on PGBouncer pods, so the user's policy applies as-is with no
// need for the collision checks instance scheduling requires.
func applyProxyScheduling(bouncer *pgv2.PGBouncerSpec, policy *apicommon.SchedulingPolicy, podLabels map[string]string) {
	if bouncer == nil {
		return
	}
	if policy != nil {
		bouncer.Affinity = policy.Affinity
	}
	bouncer.TopologySpreadConstraints = controller.TopologySpreadConstraints(policy, podLabels)
}

// labelPods labels every component's pods so the runtime reports on them in
// the Instance status. The operator adds them to the pod templates only, never
// to the StatefulSet or Deployment selectors.
func labelPods(c *controller.Context, cluster *pgv2.PerconaPGCluster) {
	for i := range cluster.Spec.InstanceSets {
		cluster.Spec.InstanceSets[i].Metadata = &crunchyv1beta1.Metadata{Labels: c.PodLabels(common.ComponentEngine)}
	}
	cluster.Spec.Proxy.PGBouncer.Metadata = &crunchyv1beta1.Metadata{Labels: c.PodLabels(common.ComponentProxy)}
}
