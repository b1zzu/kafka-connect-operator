/*
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"os"
	"regexp"
	"slices"
	"testing"

	"sigs.k8s.io/yaml"
)

// TestReservedKeysMatchCRDValidation guards against the reserved-key lists in
// this package (reservedEnvNames, reservedConfigKeys, reservedPodLabelKeys,
// reservedPodAnnotationKeys) drifting away from the CEL validations generated
// into the CRD from the matching markers in api/v1alpha1/cluster_types.go.
// The CEL rule and the Go list cannot share a literal constant, so this test
// is what keeps them in sync instead.
func TestReservedKeysMatchCRDValidation(t *testing.T) {
	raw, err := os.ReadFile("../../config/crd/bases/kafka-connect.b1zzu.net_clusters.yaml")
	if err != nil {
		t.Fatalf("failed to read CRD: %v", err)
	}

	var crd struct {
		Spec struct {
			Versions []struct {
				Schema struct {
					OpenAPIV3Schema struct {
						Properties struct {
							Spec struct {
								Properties map[string]struct {
									XKubernetesValidations []struct {
										Rule string `json:"rule"`
									} `json:"x-kubernetes-validations"`
									Items struct {
										XKubernetesValidations []struct {
											Rule string `json:"rule"`
										} `json:"x-kubernetes-validations"`
									} `json:"items"`
								} `json:"properties"`
							} `json:"spec"`
						} `json:"properties"`
					} `json:"openAPIV3Schema"`
				} `json:"schema"`
			} `json:"versions"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("failed to parse CRD: %v", err)
	}

	properties := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties.Spec.Properties

	fieldRule := func(field string) string {
		t.Helper()
		prop, ok := properties[field]
		if !ok {
			t.Fatalf("spec.%s not found in CRD", field)
		}
		switch {
		case len(prop.XKubernetesValidations) == 1:
			return prop.XKubernetesValidations[0].Rule
		case len(prop.Items.XKubernetesValidations) == 1:
			return prop.Items.XKubernetesValidations[0].Rule
		default:
			t.Fatalf("spec.%s does not have exactly one x-kubernetes-validations rule", field)
			return ""
		}
	}

	quoted := regexp.MustCompile(`'([^']*)'`)
	keysInRule := func(rule string, exclude ...string) []string {
		var keys []string
		for _, m := range quoted.FindAllStringSubmatch(rule, -1) {
			if !slices.Contains(exclude, m[1]) {
				keys = append(keys, m[1])
			}
		}
		slices.Sort(keys)
		return keys
	}

	assertMatch := func(field string, reserved []string, exclude ...string) {
		t.Helper()
		want := slices.Clone(reserved)
		slices.Sort(want)
		got := keysInRule(fieldRule(field), exclude...)
		if !slices.Equal(want, got) {
			t.Errorf("spec.%s: reserved keys %v do not match the CRD CEL validation keys %v", field, want, got)
		}
	}

	assertMatch("config", reservedConfigKeys, "config.providers", "config.providers.")
	assertMatch("env", reservedEnvNames)
	assertMatch("podLabels", reservedPodLabelKeys)
	assertMatch("podAnnotations", reservedPodAnnotationKeys)
}
