package api

import (
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	rbacv1 "k8s.io/api/rbac/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// shippedRolesChartTemplateFile is the generated chart template of the
// shipped roles in the repository, next to k8s/crds.yaml, the other file the
// chart of longhorn/longhorn copies.
const shippedRolesChartTemplateFile = "k8s/rest-api-roles.yaml"

func TestAuthShippedRolesChartTemplateIsUpToDate(t *testing.T) {
	generated := shippedRolesChartTemplate()

	if os.Getenv(permissionDocumentUpdateEnv) != "" {
		require.NoError(t, os.WriteFile("../"+shippedRolesChartTemplateFile, []byte(generated), 0o644))
		return
	}

	committed, err := os.ReadFile("../" + shippedRolesChartTemplateFile)
	require.NoError(t, err)
	assert.Equal(t, string(committed), generated,
		"%v is out of date with shippedRoles; regenerate it with %v=1 go test ./api -run %v",
		shippedRolesChartTemplateFile, permissionDocumentUpdateEnv, t.Name())
}

// decodeClusterRoles reads every document of a manifest as a ClusterRole.
func decodeClusterRoles(t *testing.T, manifest string) []rbacv1.ClusterRole {
	t.Helper()

	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	var roles []rbacv1.ClusterRole
	for {
		var role rbacv1.ClusterRole
		err := decoder.Decode(&role)
		if errors.Is(err, io.EOF) {
			return roles
		}
		require.NoError(t, err)
		roles = append(roles, role)
	}
}

func TestAuthShippedRolesChartTemplateHoldsTheRoles(t *testing.T) {
	template := shippedRolesChartTemplate()
	// What Helm renders for the labels line, with a fixed label.
	manifest := strings.ReplaceAll(template, chartLabelsLine, "  labels:\n    app: longhorn")
	roles := decodeClusterRoles(t, manifest)
	require.Len(t, roles, len(shippedRoles))

	for i, role := range shippedRoles {
		t.Run(role.name, func(t *testing.T) {
			decoded := roles[i]
			assert.Equal(t, "rbac.authorization.k8s.io/v1", decoded.APIVersion)
			assert.Equal(t, "ClusterRole", decoded.Kind)
			assert.Equal(t, role.name, decoded.Name)
			assert.Equal(t, map[string]string{"app": "longhorn"}, decoded.Labels, "the labels are the chart's")
			assert.Empty(t, decoded.AggregationRule)

			require.Len(t, decoded.Rules, len(role.rules))
			for j, rule := range role.rules {
				assert.Equal(t, rbacv1.PolicyRule{
					APIGroups: []string{rule.group},
					Resources: rule.resources,
					Verbs:     rule.verbs,
				}, decoded.Rules[j])
			}
		})
	}
}

func TestAuthShippedRolesChartTemplateCarriesTheNotes(t *testing.T) {
	template := shippedRolesChartTemplate()

	for _, role := range shippedRoles {
		t.Run(role.name, func(t *testing.T) {
			_, document, found := strings.Cut(template, "\n# "+role.name+"\n")
			require.True(t, found, "a comment names the role")
			document, _, _ = strings.Cut(document, "\napiVersion: ")
			document += "\n"
			for line := range strings.Lines(strings.TrimSpace(role.notes)) {
				line = strings.TrimRight(line, "\n")
				if line == "" {
					assert.Contains(t, document, "\n#\n")
					continue
				}
				assert.Contains(t, document, "\n# "+line+"\n")
			}
		})
	}
}

func TestAuthShippedRolesChartTemplateUsesHelmOnlyForLabels(t *testing.T) {
	template := shippedRolesChartTemplate()

	var helmLines []string
	for line := range strings.Lines(template) {
		if strings.Contains(line, "{{") || strings.Contains(line, "}}") {
			helmLines = append(helmLines, strings.TrimRight(line, "\n"))
		}
	}
	require.Len(t, helmLines, len(shippedRoles), "one labels line per role, and no other Helm action")
	for _, line := range helmLines {
		assert.Equal(t, chartLabelsLine, line)
	}
	assert.True(t, strings.HasPrefix(template, "# "), "the template opens with its header")
	assert.Contains(t, template, "Do not edit")
}

func TestAuthPermissionDocumentStatesTheRiskOfTheUIBinding(t *testing.T) {
	document := testRegistry(t).permissionDocument()
	_, section, found := strings.Cut(document, "\n### Longhorn UI\n")
	require.True(t, found)
	section, _, _ = strings.Cut(section, "\n## ")
	section = strings.Join(strings.Fields(section), " ")

	for _, statement := range []string{
		"binds the ServiceAccount of the Longhorn UI to `longhorn-edit` with a ClusterRoleBinding",
		"administration-equivalent",
		"reading every Secret of the cluster",
		"everyone who can reach the UI acts with this role",
	} {
		assert.Contains(t, section, statement)
	}
}
