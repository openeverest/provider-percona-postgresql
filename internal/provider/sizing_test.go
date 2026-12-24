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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"

	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

// cpuMemory builds a ResourceList of CPU and memory; an empty value
// leaves that resource out.
func cpuMemory(cpu, memory string) corev1.ResourceList {
	list := corev1.ResourceList{}
	if cpu != "" {
		list[corev1.ResourceCPU] = resource.MustParse(cpu)
	}
	if memory != "" {
		list[corev1.ResourceMemory] = resource.MustParse(memory)
	}
	return list
}

// assertResources compares limits and requests by value, so that "1" and
// "1000m" are equal and a nil list equals an empty one.
func assertResources(t *testing.T, want, got corev1.ResourceRequirements) {
	t.Helper()
	for _, pair := range []struct {
		name      string
		want, got corev1.ResourceList
	}{{"limits", want.Limits, got.Limits}, {"requests", want.Requests, got.Requests}} {
		assert.Len(t, pair.got, len(pair.want), pair.name)
		for name, quantity := range pair.want {
			value, ok := pair.got[name]
			if assert.True(t, ok, "%s.%s is not set", pair.name, name) {
				assert.Zero(t, quantity.Cmp(value), "%s.%s: want %s, got %s", pair.name, name, quantity.String(), value.String())
			}
		}
	}
}

// sizedInstance is an Instance with the given engine and proxy components.
func sizedInstance(engine, proxy corev1alpha1.ComponentSpec) *corev1alpha1.Instance {
	return &corev1alpha1.Instance{Spec: corev1alpha1.InstanceSpec{
		Components: map[string]corev1alpha1.ComponentSpec{
			common.ComponentEngine: engine,
			common.ComponentProxy:  proxy,
		},
	}}
}

// TestComponentReplicas pins the replicas an Instance gets when it leaves
// them unset. They are GA values that must not change until the Provider
// declares them as defaults (spec 015).
func TestComponentReplicas(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		instance *corev1alpha1.Instance
		wantEng  int32
		wantProx int32
	}{
		{
			name:     "unset replicas get the defaults",
			instance: sizedInstance(corev1alpha1.ComponentSpec{}, corev1alpha1.ComponentSpec{}),
			wantEng:  2,
			wantProx: 2,
		},
		{
			name: "set replicas are kept",
			instance: sizedInstance(
				corev1alpha1.ComponentSpec{Replicas: new(int32(5))},
				corev1alpha1.ComponentSpec{Replicas: new(int32(0))},
			),
			wantEng:  5,
			wantProx: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			engine, ok := componentReplicas(tt.instance, common.ComponentEngine)
			require.True(t, ok)
			assert.Equal(t, tt.wantEng, engine)
			proxy, ok := componentReplicas(tt.instance, common.ComponentProxy)
			require.True(t, ok)
			assert.Equal(t, tt.wantProx, proxy)
		})
	}

	t.Run("a missing component has no replicas", func(t *testing.T) {
		t.Parallel()
		in := &corev1alpha1.Instance{}
		_, ok := componentReplicas(in, common.ComponentEngine)
		assert.False(t, ok)
	})
}

// TestApplyEngineSizing pins what the PostgreSQL instance set gets from the
// engine component. resources is defaultable as a whole: absent gets the
// default, {} means no limits. storage is defaulted per field: {} gets the
// default size.
func TestApplyEngineSizing(t *testing.T) {
	t.Parallel()

	gaResources := corev1.ResourceRequirements{
		Limits:   cpuMemory("1", "2Gi"),
		Requests: cpuMemory("1", "2Gi"),
	}
	tests := []struct {
		name          string
		engine        corev1alpha1.ComponentSpec
		wantReplicas  int32
		wantResources corev1.ResourceRequirements
		wantStorage   string
		wantClass     *string
	}{
		{
			name:          "nothing set gets the GA values",
			wantReplicas:  2,
			wantResources: gaResources,
			wantStorage:   "25Gi",
		},
		{
			name:          "resources {} means no limits",
			engine:        corev1alpha1.ComponentSpec{Resources: &corev1.ResourceRequirements{}},
			wantReplicas:  2,
			wantResources: corev1.ResourceRequirements{},
			wantStorage:   "25Gi",
		},
		{
			name: "set resources replace the default as a whole",
			engine: corev1alpha1.ComponentSpec{Resources: &corev1.ResourceRequirements{
				Limits: cpuMemory("", "4Gi"),
			}},
			wantReplicas: 2,
			wantResources: corev1.ResourceRequirements{
				Limits:   cpuMemory("", "4Gi"),
				Requests: cpuMemory("", "4Gi"),
			},
			wantStorage: "25Gi",
		},
		{
			name: "set requests are kept",
			engine: corev1alpha1.ComponentSpec{Resources: &corev1.ResourceRequirements{
				Limits:   cpuMemory("2", "4Gi"),
				Requests: cpuMemory("500m", ""),
			}},
			wantReplicas: 2,
			wantResources: corev1.ResourceRequirements{
				Limits:   cpuMemory("2", "4Gi"),
				Requests: cpuMemory("500m", "4Gi"),
			},
			wantStorage: "25Gi",
		},
		{
			name:          "storage {} gets the default size",
			engine:        corev1alpha1.ComponentSpec{Storage: &corev1alpha1.Storage{}},
			wantReplicas:  2,
			wantResources: gaResources,
			wantStorage:   "25Gi",
		},
		{
			name: "set storage is kept",
			engine: corev1alpha1.ComponentSpec{
				Replicas: new(int32(3)),
				Storage:  &corev1alpha1.Storage{Size: resource.MustParse("10Gi"), StorageClass: new("fast")},
			},
			wantReplicas:  3,
			wantResources: gaResources,
			wantStorage:   "10Gi",
			wantClass:     new("fast"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			replicas, ok := componentReplicas(sizedInstance(tt.engine, corev1alpha1.ComponentSpec{}), common.ComponentEngine)
			require.True(t, ok)

			spec := defaultSpec()
			require.Len(t, spec.InstanceSets, 1)
			set := &spec.InstanceSets[0]
			applyEngineSizing(set, tt.engine, replicas)

			require.NotNil(t, set.Replicas)
			assert.Equal(t, tt.wantReplicas, *set.Replicas)
			assertResources(t, tt.wantResources, set.Resources)
			size := set.DataVolumeClaimSpec.Resources.Requests[corev1.ResourceStorage]
			want := resource.MustParse(tt.wantStorage)
			assert.Zero(t, want.Cmp(size), "storage: want %s, got %s", tt.wantStorage, size.String())
			assert.Equal(t, tt.wantClass, set.DataVolumeClaimSpec.StorageClassName)
		})
	}
}

// TestApplyProxySizing pins what PGBouncer gets from the proxy component.
// resources is defaultable as a whole, as for the engine.
func TestApplyProxySizing(t *testing.T) {
	t.Parallel()

	gaResources := corev1.ResourceRequirements{
		Limits:   cpuMemory("200m", "128Mi"),
		Requests: cpuMemory("200m", "128Mi"),
	}
	tests := []struct {
		name          string
		proxy         corev1alpha1.ComponentSpec
		wantReplicas  int32
		wantResources corev1.ResourceRequirements
	}{
		{
			name:          "nothing set gets the GA values",
			wantReplicas:  2,
			wantResources: gaResources,
		},
		{
			name:          "resources {} means no limits",
			proxy:         corev1alpha1.ComponentSpec{Resources: &corev1.ResourceRequirements{}},
			wantReplicas:  2,
			wantResources: corev1.ResourceRequirements{},
		},
		{
			name: "set values are kept",
			proxy: corev1alpha1.ComponentSpec{
				Replicas:  new(int32(0)),
				Resources: &corev1.ResourceRequirements{Limits: cpuMemory("1", "")},
			},
			wantReplicas: 0,
			wantResources: corev1.ResourceRequirements{
				Limits:   cpuMemory("1", ""),
				Requests: cpuMemory("1", ""),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			replicas, ok := componentReplicas(sizedInstance(corev1alpha1.ComponentSpec{}, tt.proxy), common.ComponentProxy)
			require.True(t, ok)

			spec := defaultSpec()
			require.NotNil(t, spec.Proxy)
			require.NotNil(t, spec.Proxy.PGBouncer)
			applyProxySizing(spec.Proxy.PGBouncer, tt.proxy, replicas)

			require.NotNil(t, spec.Proxy.PGBouncer.Replicas)
			assert.Equal(t, tt.wantReplicas, *spec.Proxy.PGBouncer.Replicas)
			assertResources(t, tt.wantResources, spec.Proxy.PGBouncer.Resources)
		})
	}
}
