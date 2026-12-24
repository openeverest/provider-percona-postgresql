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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
)

func TestDefaultRequestsToLimits(t *testing.T) {
	t.Parallel()

	cpu := func(v string) resource.Quantity { return resource.MustParse(v) }

	t.Run("new cluster defaults requests to limits", func(t *testing.T) {
		t.Parallel()
		res := &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceCPU: cpu("1")},
		}

		defaultRequestsToLimits(res, nil, false)

		assert.Equal(t, cpu("1"), res.Requests[corev1.ResourceCPU])
	})

	t.Run("adopted cluster with limits only keeps requests unset", func(t *testing.T) {
		t.Parallel()
		// Mirrors an OpenEverest v1-created cluster: limits only, no
		// requests, and the Instance's own spec carries the same limits.
		res := &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceCPU: cpu("1")},
		}

		defaultRequestsToLimits(res, nil, true)

		_, ok := res.Requests[corev1.ResourceCPU]
		assert.False(t, ok, "defaulting a request on an already-existing cluster would roll every pod for a no-op change")
	})

	t.Run("existing cluster request is preserved even if it differs from the limit", func(t *testing.T) {
		t.Parallel()
		res := &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceCPU: cpu("2")},
		}
		existing := corev1.ResourceList{corev1.ResourceCPU: cpu("1")}

		defaultRequestsToLimits(res, existing, true)

		assert.Equal(t, cpu("1"), res.Requests[corev1.ResourceCPU])
	})

	t.Run("explicit request from the Instance spec is never overridden", func(t *testing.T) {
		t.Parallel()
		res := &corev1.ResourceRequirements{
			Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu("2")},
			Requests: corev1.ResourceList{corev1.ResourceCPU: cpu("1")},
		}
		existing := corev1.ResourceList{corev1.ResourceCPU: cpu("2")}

		defaultRequestsToLimits(res, existing, true)

		assert.Equal(t, cpu("1"), res.Requests[corev1.ResourceCPU])
	})

	t.Run("no limits is a no-op", func(t *testing.T) {
		t.Parallel()
		res := &corev1.ResourceRequirements{}

		defaultRequestsToLimits(res, nil, true)

		assert.Empty(t, res.Requests)
	})
}

func TestExistingInstanceSetRequests(t *testing.T) {
	t.Parallel()

	assert.Nil(t, existingInstanceSetRequests(&pgv2.PerconaPGCluster{}), "no instance sets yet: nothing to preserve")

	cpu := resource.MustParse("500m")
	live := &pgv2.PerconaPGCluster{Spec: pgv2.PerconaPGClusterSpec{
		InstanceSets: pgv2.PGInstanceSets{{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu},
			},
		}},
	}}
	assert.Equal(t, corev1.ResourceList{corev1.ResourceCPU: cpu}, existingInstanceSetRequests(live))
}

func TestExistingPGBouncerRequests(t *testing.T) {
	t.Parallel()

	assert.Nil(t, existingPGBouncerRequests(&pgv2.PerconaPGCluster{}), "no proxy configured yet: nothing to preserve")

	cpu := resource.MustParse("250m")
	live := &pgv2.PerconaPGCluster{Spec: pgv2.PerconaPGClusterSpec{
		Proxy: &pgv2.PGProxySpec{PGBouncer: &pgv2.PGBouncerSpec{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu},
			},
		}},
	}}
	assert.Equal(t, corev1.ResourceList{corev1.ResourceCPU: cpu}, existingPGBouncerRequests(live))
}

