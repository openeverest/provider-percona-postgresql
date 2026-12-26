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

// Package chart tests what the provider's Helm chart renders. It renders the
// chart with Helm's template engine, without its pg-operator dependency, so
// it needs neither the helm binary nor a cluster.
package chart

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"sigs.k8s.io/yaml"
)

const chartDir = "../../charts/provider-percona-postgresql"

// render renders the chart with values over its defaults and returns every
// object it renders, by kind and metadata.name.
func render(t *testing.T, values map[string]any) (map[string][]byte, error) {
	t.Helper()
	chrt, err := loader.LoadDir(chartDir)
	require.NoError(t, err)
	chrt.Metadata.Dependencies = nil

	vals, err := chartutil.ToRenderValues(chrt, values,
		chartutil.ReleaseOptions{Name: "test", Namespace: "openeverest", IsInstall: true},
		chartutil.DefaultCapabilities)
	require.NoError(t, err)

	files, err := engine.Render(chrt, vals)
	if err != nil {
		return nil, err
	}
	objects := map[string][]byte{}
	for name, content := range files {
		if !strings.HasSuffix(name, ".yaml") {
			continue
		}
		for doc := range strings.SplitSeq(content, "\n---") {
			var meta struct {
				Kind     string `json:"kind"`
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			}
			require.NoError(t, yaml.Unmarshal([]byte(doc), &meta), "decoding %s", name)
			if meta.Kind != "" {
				objects[meta.Kind+"/"+meta.Metadata.Name] = []byte(doc)
			}
		}
	}
	return objects, nil
}

// providerTopologies is the part of the Provider spec these tests read. It
// is declared here rather than taken from the core API types, which have no
// defaultPreset before openeverest/openeverest#4094.
type providerTopologies struct {
	Spec struct {
		Topologies map[string]struct {
			DefaultPreset string `json:"defaultPreset"`
		} `json:"topologies"`
	} `json:"spec"`
}

// renderedProvider returns the topologies of the Provider the chart renders.
func renderedProvider(t *testing.T, objects map[string][]byte) providerTopologies {
	t.Helper()
	doc, ok := objects["Provider/provider-percona-postgresql"]
	require.True(t, ok, "the chart renders no Provider")
	var provider providerTopologies
	require.NoError(t, yaml.Unmarshal(doc, &provider))
	return provider
}

// preset is an entry of the chart's presets value.
func preset(name string, enabled, isDefault bool, topology string) map[string]any {
	spec := map[string]any{"providerRef": map[string]any{"name": "provider-percona-postgresql"}}
	if topology != "" {
		spec["topology"] = map[string]any{"type": topology}
	}
	return map[string]any{"name": name, "enabled": enabled, "default": isDefault, "spec": spec}
}

// TestProviderNamesTheDefaultPreset pins that the Provider names each
// topology's default preset in spec.topologies.<topology>.defaultPreset, as
// the metadata.name of the ClusterInstancePreset the chart renders, and that
// the default follows default: true in the values.
func TestProviderNamesTheDefaultPreset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		presets []any
		// want is the cluster topology's defaultPreset, "" for none.
		want string
	}{
		{
			name: "the chart's default values",
			want: "pg-small",
		},
		{
			name: "default: true moved to another preset",
			presets: []any{
				preset("small", true, false, "cluster"),
				preset("large", true, true, "cluster"),
			},
			want: "pg-large",
		},
		{
			name:    "no preset is the default",
			presets: []any{preset("small", true, false, "cluster")},
		},
		{
			name:    "the default preset is disabled",
			presets: []any{preset("small", false, true, "cluster")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			values := map[string]any{}
			if tt.presets != nil {
				values["presets"] = tt.presets
			}
			objects, err := render(t, values)
			require.NoError(t, err)

			provider := renderedProvider(t, objects)
			require.Contains(t, provider.Spec.Topologies, "cluster")
			assert.Equal(t, tt.want, provider.Spec.Topologies["cluster"].DefaultPreset)
			if tt.want != "" {
				assert.Contains(t, objects, "ClusterInstancePreset/"+tt.want,
					"the default preset names no ClusterInstancePreset the chart renders")
			}
		})
	}
}

// TestDefaultPresetRules pins the values the chart refuses to render.
func TestDefaultPresetRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		presets []any
		err     string
	}{
		{
			name: "two default presets for one topology",
			presets: []any{
				preset("small", true, true, "cluster"),
				preset("large", true, true, "cluster"),
			},
			err: "presets small and large are both the default for topology cluster",
		},
		{
			name:    "a default preset without a topology",
			presets: []any{preset("small", true, true, "")},
			err:     "preset small is a default preset but sets no spec.topology.type",
		},
		{
			name:    "a default preset for a topology the provider does not declare",
			presets: []any{preset("small", true, true, "sharded")},
			err:     "preset pg-small is the default for topology sharded, which the provider does not declare",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := render(t, map[string]any{"presets": tt.presets})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.err)
		})
	}
}
