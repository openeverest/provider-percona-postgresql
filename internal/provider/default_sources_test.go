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
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"

	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

const (
	clusterTopologyPath = "../../definition/topologies/cluster/topology.yaml"
	chartValuesPath     = "../../charts/provider-percona-postgresql/values.yaml"
)

// shapeDefaults returns the shape the Go fallbacks give an Instance, by
// Instance path. Capacity has no Go default.
func shapeDefaults() map[string]string {
	return map[string]string{
		"spec.components." + common.ComponentEngine + ".replicas": fmt.Sprint(defaultEngineReplicas),
		"spec.components." + common.ComponentProxy + ".replicas":  fmt.Sprint(defaultProxyReplicas),
	}
}

// isCapacity reports whether an Instance path is capacity: resources or
// storage.
func isCapacity(path string) bool {
	return strings.Contains(path, ".resources.") || strings.Contains(path, ".storage.")
}

// filterPaths keeps the component paths for which keep is true.
func filterPaths(in map[string]string, keep func(string) bool) map[string]string {
	out := map[string]string{}
	for path, value := range in {
		if strings.HasPrefix(path, "spec.components.") && keep(path) {
			out[path] = value
		}
	}
	return out
}

// flatten adds the leaves of value to out, keyed by their dotted path.
func flatten(prefix string, value any, out map[string]string) {
	if m, ok := value.(map[string]any); ok {
		for k, v := range m {
			flatten(prefix+"."+k, v, out)
		}
		return
	}
	out[prefix] = fmt.Sprint(value)
}

// uiDefaults collects every uiSchema field with a defaultValue, by path. A
// badgeToApi badge is the unit the UI appends before it submits the value.
func uiDefaults(node any, out map[string]string) {
	switch n := node.(type) {
	case map[string]any:
		if path, ok := n["path"].(string); ok {
			if params, ok := n["fieldParams"].(map[string]any); ok {
				if value, ok := params["defaultValue"]; ok {
					v := fmt.Sprint(value)
					if badge, ok := params["badge"].(string); ok && params["badgeToApi"] == true {
						v += badge
					}
					out[path] = v
				}
			}
		}
		for _, child := range n {
			uiDefaults(child, out)
		}
	case []any:
		for _, child := range n {
			uiDefaults(child, out)
		}
	}
}

// uiRequired collects every uiSchema field with a path that the form marks
// required, in any mode.
func uiRequired(node any, out map[string]bool) {
	switch n := node.(type) {
	case map[string]any:
		if path, ok := n["path"].(string); ok {
			if validation, ok := n["validation"].(map[string]any); ok {
				rules := []any{validation}
				if modes, ok := validation["modes"].(map[string]any); ok {
					for _, mode := range modes {
						rules = append(rules, mode)
					}
				}
				for _, rule := range rules {
					if r, ok := rule.(map[string]any); ok && r["required"] == true {
						out[path] = true
					}
				}
			}
		}
		for _, child := range n {
			uiRequired(child, out)
		}
	case []any:
		for _, child := range n {
			uiRequired(child, out)
		}
	}
}

// assertSameDefaults compares two sets of defaults by path, and by quantity
// so that "1" and "1000m" are equal.
func assertSameDefaults(t *testing.T, source string, want, got map[string]string) {
	t.Helper()
	assert.Equal(t, slices.Sorted(maps.Keys(want)), slices.Sorted(maps.Keys(got)), "%s: fields with a default", source)
	for path, w := range want {
		g, ok := got[path]
		if !ok {
			continue
		}
		wq, werr := resource.ParseQuantity(w)
		gq, gerr := resource.ParseQuantity(g)
		if werr == nil && gerr == nil {
			assert.Zero(t, wq.Cmp(gq), "%s: %s is %s, want %s", source, path, g, w)
		} else {
			assert.Equal(t, w, g, "%s: %s", source, path)
		}
	}
}

// TestDefaultSourcesAgree checks one value per field (spec 015). The shape
// (replicas) is the same in the Go fallbacks, the defaults: blocks, the
// uiSchema and the default preset. Capacity has no server default: the Go
// fallbacks and the defaults: blocks carry none, and the uiSchema pre-fills
// exactly the default preset's sizing. Sizing is limits only: a request left
// unset gets its limit, so a request pre-fill could only end up above a
// lowered limit. The uiSchema requires no resources field.
func TestDefaultSourcesAgree(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(clusterTopologyPath)
	require.NoError(t, err)
	var topology struct {
		Config struct {
			Components map[string]struct {
				Defaults map[string]any `json:"defaults"`
			} `json:"components"`
		} `json:"config"`
		UI any `json:"ui"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &topology))

	raw, err = os.ReadFile(chartValuesPath)
	require.NoError(t, err)
	var values struct {
		Presets []struct {
			Name    string         `json:"name"`
			Enabled bool           `json:"enabled"`
			Default bool           `json:"default"`
			Spec    map[string]any `json:"spec"`
		} `json:"presets"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &values))
	preset := map[string]string{}
	var defaultPresets []string
	for _, p := range values.Presets {
		if p.Enabled && p.Default {
			defaultPresets = append(defaultPresets, p.Name)
			flatten("spec", p.Spec, preset)
		}
	}
	require.Len(t, defaultPresets, 1, "the chart must ship one default preset for the cluster topology")
	require.Equal(t, "cluster", preset["spec.topology.type"], "default preset %s names the cluster topology", defaultPresets[0])

	// defaultSpec carries no capacity of its own.
	spec := defaultSpec()
	require.Len(t, spec.InstanceSets, 1)
	assert.Empty(t, spec.InstanceSets[0].Resources.Limits)
	assert.Empty(t, spec.InstanceSets[0].Resources.Requests)
	assert.Empty(t, spec.InstanceSets[0].DataVolumeClaimSpec.Resources.Requests)
	require.NotNil(t, spec.Proxy)
	require.NotNil(t, spec.Proxy.PGBouncer)
	assert.Empty(t, spec.Proxy.PGBouncer.Resources.Limits)
	assert.Empty(t, spec.Proxy.PGBouncer.Resources.Requests)

	declared := map[string]string{}
	for name, comp := range topology.Config.Components {
		flatten("spec.components."+name, comp.Defaults, declared)
	}
	assertSameDefaults(t, "defaults: blocks", shapeDefaults(), declared)

	ui := map[string]string{}
	uiDefaults(topology.UI, ui)
	isReplicas := func(path string) bool { return strings.HasSuffix(path, ".replicas") }
	assertSameDefaults(t, "uiSchema shape", shapeDefaults(), filterPaths(ui, isReplicas))
	assertSameDefaults(t, "default preset shape", shapeDefaults(), filterPaths(preset, isReplicas))
	assertSameDefaults(t, "uiSchema sizing", filterPaths(preset, isCapacity), filterPaths(ui, isCapacity))

	for _, source := range []map[string]string{preset, ui} {
		for path := range source {
			assert.NotContains(t, path, ".resources.requests.", "a request default: %s", path)
		}
	}

	// Absent resources mean no limits, so the form requires none of their
	// fields: a required one would keep it from editing such an Instance.
	required := map[string]bool{}
	uiRequired(topology.UI, required)
	require.NotEmpty(t, required)
	for path := range required {
		assert.NotContains(t, path, ".resources.", "%s may be absent, so the form must not require it", path)
	}
}
