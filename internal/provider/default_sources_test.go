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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"

	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

const clusterTopologyPath = "../../definition/topologies/cluster/topology.yaml"

// sizingFields are the Instance fields whose defaults the Go fallbacks, the
// defaults: blocks and the uiSchema each carry.
var sizingFields = []string{"replicas", "resources", "storage"}

// goDefaults returns the defaults the Go fallbacks apply, by Instance path.
func goDefaults(t *testing.T) map[string]string {
	t.Helper()
	spec := defaultSpec()
	require.Len(t, spec.InstanceSets, 1)
	set := spec.InstanceSets[0]
	require.NotNil(t, spec.Proxy)
	require.NotNil(t, spec.Proxy.PGBouncer)
	bouncer := spec.Proxy.PGBouncer

	engine := "spec.components." + common.ComponentEngine
	proxy := "spec.components." + common.ComponentProxy
	quantity := func(list corev1.ResourceList, name corev1.ResourceName) string {
		q, ok := list[name]
		require.True(t, ok, "defaultSpec sets no %s", name)
		return q.String()
	}
	return map[string]string{
		engine + ".replicas":               fmt.Sprint(defaultEngineReplicas),
		engine + ".resources.limits.cpu":    quantity(set.Resources.Limits, corev1.ResourceCPU),
		engine + ".resources.limits.memory": quantity(set.Resources.Limits, corev1.ResourceMemory),
		engine + ".storage.size":            quantity(set.DataVolumeClaimSpec.Resources.Requests, corev1.ResourceStorage),
		proxy + ".replicas":                fmt.Sprint(defaultProxyReplicas),
		proxy + ".resources.limits.cpu":     quantity(bouncer.Resources.Limits, corev1.ResourceCPU),
		proxy + ".resources.limits.memory":  quantity(bouncer.Resources.Limits, corev1.ResourceMemory),
	}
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

// onlySizing keeps the paths of sizingFields.
func onlySizing(in map[string]string) map[string]string {
	out := map[string]string{}
	for path, value := range in {
		for _, name := range []string{common.ComponentEngine, common.ComponentProxy} {
			for _, f := range sizingFields {
				if strings.HasPrefix(path, "spec.components."+name+"."+f) {
					out[path] = value
				}
			}
		}
	}
	return out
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
			assert.Zero(t, wq.Cmp(gq), "%s: %s is %s, Go has %s", source, path, g, w)
		} else {
			assert.Equal(t, w, g, "%s: %s", source, path)
		}
	}
}

// TestDefaultSourcesAgree checks that the Go fallbacks, the defaults: blocks
// and the uiSchema defaultValues carry one value per field (spec 015), and
// that resource defaults are limits only: a request left unset follows its
// limit, so a default request could only end up above a lowered limit.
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

	want := goDefaults(t)

	declared := map[string]string{}
	for name, comp := range topology.Config.Components {
		flatten("spec.components."+name, comp.Defaults, declared)
	}
	assertSameDefaults(t, "defaults: blocks", want, declared)

	ui := map[string]string{}
	uiDefaults(topology.UI, ui)
	assertSameDefaults(t, "uiSchema", want, onlySizing(ui))

	for _, source := range []map[string]string{declared, ui} {
		for path := range source {
			assert.NotContains(t, path, ".resources.requests.", "a request default: %s", path)
		}
	}
}
