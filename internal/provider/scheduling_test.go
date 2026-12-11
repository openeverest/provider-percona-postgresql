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
	"testing"

	apicommon "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func spreadPolicy(constraints ...corev1.TopologySpreadConstraint) *apicommon.SchedulingPolicy {
	return &apicommon.SchedulingPolicy{TopologySpreadConstraints: &constraints}
}

var (
	hostnameDefault = corev1.TopologySpreadConstraint{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.ScheduleAnyway}
	zoneDefault     = corev1.TopologySpreadConstraint{MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.ScheduleAnyway}
	strictHostname  = corev1.TopologySpreadConstraint{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule}
)

func TestValidateSpreadConstraints(t *testing.T) {
	t.Parallel()

	widerHostname := hostnameDefault
	widerHostname.MaxSkew = 2
	selectedZone := zoneDefault
	selectedZone.LabelSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}}

	tests := []struct {
		name    string
		policy  *apicommon.SchedulingPolicy
		wantErr string
	}{
		{name: "unset leaves the operator default"},
		{name: "policy without spread constraints", policy: &apicommon.SchedulingPolicy{}},
		{name: "list states the operator default", policy: spreadPolicy(hostnameDefault, zoneDefault)},
		{name: "list adds to the operator default", policy: spreadPolicy(zoneDefault, strictHostname, hostnameDefault)},
		{
			name:    "empty list cannot turn the operator default off",
			policy:  spreadPolicy(),
			wantErr: "must include {topologyKey: kubernetes.io/hostname, whenUnsatisfiable: ScheduleAnyway, maxSkew: 1}",
		},
		{
			name:    "list must state the zone default too",
			policy:  spreadPolicy(hostnameDefault, strictHostname),
			wantErr: "must include {topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: ScheduleAnyway, maxSkew: 1}",
		},
		{
			name:    "operator default cannot be widened",
			policy:  spreadPolicy(widerHostname, zoneDefault),
			wantErr: "kubernetes.io/hostname with ScheduleAnyway is fixed by the operator",
		},
		{
			name:    "operator default cannot be narrowed to other pods",
			policy:  spreadPolicy(hostnameDefault, selectedZone),
			wantErr: "topology.kubernetes.io/zone with ScheduleAnyway is fixed by the operator",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateSpreadConstraints(tt.policy)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestInstanceSpreadConstraints(t *testing.T) {
	t.Parallel()

	assert.Nil(t, instanceSpreadConstraints(nil, "db", "instance1"), "unset leaves spreading to the operator")
	assert.Empty(t, instanceSpreadConstraints(spreadPolicy(hostnameDefault, zoneDefault), "db", "instance1"),
		"the operator adds its own default back")

	got := instanceSpreadConstraints(spreadPolicy(hostnameDefault, strictHostname, zoneDefault), "db", "instance1")

	want := strictHostname
	want.LabelSelector = &metav1.LabelSelector{MatchLabels: map[string]string{
		labelCluster:     "db",
		labelInstanceSet: "instance1",
	}}
	assert.Equal(t, []corev1.TopologySpreadConstraint{want}, got)
}

func TestApplyEngineInstanceSet(t *testing.T) {
	t.Parallel()

	smallResources := corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}
	bigResources := corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}
	affinity := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}}
	spread := []corev1.TopologySpreadConstraint{hostnameDefault}

	existingWith := func(resources corev1.ResourceRequirements, affinity *corev1.Affinity, spread []corev1.TopologySpreadConstraint) *pgv2.PerconaPGCluster {
		return &pgv2.PerconaPGCluster{Spec: pgv2.PerconaPGClusterSpec{
			InstanceSets: pgv2.PGInstanceSets{{Name: "instance1", Resources: resources, Affinity: affinity, TopologySpreadConstraints: spread}},
		}}
	}

	t.Run("new cluster applies directly", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, smallResources, affinity, spread, nil)
		assert.Equal(t, smallResources, set.Resources)
		assert.Same(t, affinity, set.Affinity)
		assert.Equal(t, spread, set.TopologySpreadConstraints)
		assert.False(t, c.MaintenanceRequested(), "nothing running yet to disrupt")
	})

	t.Run("unchanged needs no approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		existing := existingWith(smallResources, affinity, spread)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, smallResources, affinity, spread, existing)
		assert.Equal(t, smallResources, set.Resources)
		assert.False(t, c.MaintenanceRequested())
	})

	t.Run("changed resources on an existing cluster are held without approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		existing := existingWith(smallResources, nil, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, bigResources, nil, nil, existing)
		assert.Equal(t, smallResources, set.Resources, "kept the running resources until approved")
		assert.True(t, c.MaintenanceRequested())
		pending := c.GetPendingMaintenance()
		require.Len(t, pending, 1)
		assert.Equal(t, controller.MaintenanceRollingRestart, pending[0].Severity)
		assert.Equal(t, engineInstanceSetToken, pending[0].ApprovalToken)
	})

	t.Run("changed affinity on an existing cluster is held without approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		existing := existingWith(smallResources, nil, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, smallResources, affinity, nil, existing)
		assert.Nil(t, set.Affinity, "kept the running affinity until approved")
		assert.True(t, c.MaintenanceRequested())
	})

	t.Run("changed topology spread constraints on an existing cluster is held without approval", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, nil)
		existing := existingWith(smallResources, nil, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, smallResources, nil, spread, existing)
		assert.Nil(t, set.TopologySpreadConstraints, "kept the running spread constraints until approved")
		assert.True(t, c.MaintenanceRequested())
	})

	t.Run("approved change applies", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, &corev1alpha1.MaintenanceSpec{Approved: engineInstanceSetToken})
		existing := existingWith(smallResources, nil, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, bigResources, affinity, spread, existing)
		assert.Equal(t, bigResources, set.Resources)
		assert.Same(t, affinity, set.Affinity)
		assert.Equal(t, spread, set.TopologySpreadConstraints)
	})

	t.Run("standing tolerance auto-approves a rolling restart", func(t *testing.T) {
		t.Parallel()
		c := gisTestContext(t, &corev1alpha1.MaintenanceSpec{AutoApproveUpTo: controller.MaintenanceRollingRestart})
		existing := existingWith(smallResources, nil, nil)
		set := &pgv2.PGInstanceSetSpec{}
		applyEngineInstanceSet(c, set, bigResources, nil, nil, existing)
		assert.Equal(t, bigResources, set.Resources)
		assert.False(t, c.MaintenanceRequested() && len(c.GetPendingMaintenance()) > 0)
	})
}

func TestApplyProxyScheduling(t *testing.T) {
	t.Parallel()

	podLabels := map[string]string{"app": "pgbouncer"}

	t.Run("nil bouncer is a no-op", func(t *testing.T) {
		t.Parallel()
		assert.NotPanics(t, func() { applyProxyScheduling(nil, nil, podLabels) })
	})

	t.Run("unset policy leaves affinity unset and clears any stale spread", func(t *testing.T) {
		t.Parallel()
		bouncer := &pgv2.PGBouncerSpec{
			Affinity:                  &corev1.Affinity{},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{hostnameDefault},
		}
		applyProxyScheduling(bouncer, nil, podLabels)
		assert.NotNil(t, bouncer.Affinity, "affinity is left untouched when no policy is set")
		assert.Nil(t, bouncer.TopologySpreadConstraints)
	})

	t.Run("policy affinity replaces the bouncer's affinity", func(t *testing.T) {
		t.Parallel()
		affinity := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}}
		bouncer := &pgv2.PGBouncerSpec{}
		applyProxyScheduling(bouncer, &apicommon.SchedulingPolicy{Affinity: affinity}, podLabels)
		assert.Same(t, affinity, bouncer.Affinity)
	})

	t.Run("spread constraints default to the pod's own labels, unlike the instance set", func(t *testing.T) {
		t.Parallel()
		bouncer := &pgv2.PGBouncerSpec{}
		applyProxyScheduling(bouncer, spreadPolicy(hostnameDefault, zoneDefault), podLabels)

		want := []corev1.TopologySpreadConstraint{hostnameDefault, zoneDefault}
		for i := range want {
			want[i].LabelSelector = &metav1.LabelSelector{MatchLabels: podLabels}
		}
		assert.Equal(t, want, bouncer.TopologySpreadConstraints)
	})
}
