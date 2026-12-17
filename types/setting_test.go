package types

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func engineMap(t *testing.T, value string) map[longhorn.DataEngineType]string {
	t.Helper()
	result := map[longhorn.DataEngineType]string{}
	require.NoError(t, json.Unmarshal([]byte(value), &result))
	return result
}

func TestMergeNodeGroupOverrideDataEngineSpecific(t *testing.T) {
	// Values arrive normalized (per-engine maps); a partial override keeps the other engines.
	merged, err := MergeNodeGroupOverride(`{"v1":"12","v2":"12"}`, `{"v2":"5"}`)
	require.NoError(t, err)
	assert.Equal(t, map[longhorn.DataEngineType]string{"v1": "12", "v2": "5"}, engineMap(t, merged))

	// An engine the setting does not support fails the effective value's validation.
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameDataEngineCPUMask), `{"v2":"0x3"}`, map[string]string{"g": `{"v1":"0x1"}`})
	require.Error(t, err)
}

func TestMergeNodeGroupOverrideJSONObjectAndPlain(t *testing.T) {
	// Two JSON objects merge as a JSON merge patch: deep, and null removes a key.
	merged, err := MergeNodeGroupOverride(
		`{"a":{"x":1,"y":2},"b":{"z":3}}`,
		`{"a":{"x":9},"b":null}`)
	require.NoError(t, err)
	result := map[string]map[string]int{}
	require.NoError(t, json.Unmarshal([]byte(merged), &result))
	assert.Equal(t, map[string]map[string]int{"a": {"x": 9, "y": 2}}, result)

	// A plain string override replaces the global value.
	merged, err = MergeNodeGroupOverride("global", "override")
	require.NoError(t, err)
	assert.Equal(t, "override", merged)

	// A JSON override over an empty global value is the override itself.
	merged, err = MergeNodeGroupOverride("", `{"a":{"x":1}}`)
	require.NoError(t, err)
	assert.Equal(t, `{"a":{"x":1}}`, merged)
}

func TestGetSettingValueForNodeGroup(t *testing.T) {
	overrides := map[string]string{"compute": `{"v2":"0x1"}`, "storage": `{"v2":"0xf"}`}

	for group, expected := range map[string]string{"": "0x3", "unknown": "0x3", "compute": "0x1", "storage": "0xf"} {
		value, err := GetSettingValueForNodeGroup(`{"v2":"0x3"}`, overrides, group)
		require.NoError(t, err, group)
		assert.Equal(t, expected, engineMap(t, value)["v2"], group)
	}
}

func TestValidateSettingNodeGroupOverrides(t *testing.T) {
	// No overrides is always fine.
	_, err := ValidateSettingNodeGroupOverrides(string(SettingNameBackupTarget), "", nil)
	require.NoError(t, err)

	// Overrides on a setting that is not node specific are rejected.
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameReplicaSoftAntiAffinity), "true", map[string]string{"compute": "false"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not node specific")

	// A valid override of a node specific setting passes.
	merged, err := ValidateSettingNodeGroupOverrides(string(SettingNameGuaranteedInstanceManagerCPU), `{"v1":"12","v2":"12"}`, map[string]string{"compute": `{"v2":"5"}`})
	require.NoError(t, err)
	assert.Equal(t, map[longhorn.DataEngineType]string{"v1": "12", "v2": "5"}, engineMap(t, merged["compute"]))

	// The merged effective value is validated with the setting's own rules (range 0-40).
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameGuaranteedInstanceManagerCPU), `{"v1":"12","v2":"12"}`, map[string]string{"compute": `{"v2":"90"}`})
	require.Error(t, err)

	// Group names must be valid label values.
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameGuaranteedInstanceManagerCPU), `{"v1":"12","v2":"12"}`, map[string]string{"bad group!": `{"v2":"5"}`})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "label value")
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameGuaranteedInstanceManagerCPU), `{"v1":"12","v2":"12"}`, map[string]string{"": `{"v2":"5"}`})
	require.Error(t, err)

	// A CPU mask override is validated as a CPU mask.
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameDataEngineCPUMask), `{"v2":"0x3"}`, map[string]string{"storage": `{"v2":"0-3"}`})
	require.NoError(t, err)
	_, err = ValidateSettingNodeGroupOverrides(string(SettingNameDataEngineCPUMask), `{"v2":"0x3"}`, map[string]string{"storage": `{"v2":"abc"}`})
	require.Error(t, err)
}

func TestParseCustomizedDefaultSettingEntry(t *testing.T) {
	// Plain entries, including per data engine maps, carry no overrides.
	for _, raw := range []string{"true", "12", `{"v1":"12","v2":"12"}`, ""} {
		value, overrides, err := parseCustomizedDefaultSettingEntry(raw)
		require.NoError(t, err, raw)
		assert.Nil(t, overrides, raw)
		assert.Equal(t, raw, value, raw)
	}

	// The nested form as the Helm chart renders it.
	value, overrides, err := parseCustomizedDefaultSettingEntry(`{"nodeGroupOverrides":{"compute":{"v2":"0x1"},"storage":"0xf"},"value":{"v2":"0x3"}}`)
	require.NoError(t, err)
	assert.Equal(t, `{"v2":"0x3"}`, value)
	assert.Equal(t, map[string]string{"compute": `{"v2":"0x1"}`, "storage": "0xf"}, overrides)

	// Numbers and booleans are rendered as their literals.
	value, overrides, err = parseCustomizedDefaultSettingEntry(`{"value": 12, "nodeGroupOverrides": {"compute": 5, "storage": true}}`)
	require.NoError(t, err)
	assert.Equal(t, "12", value)
	assert.Equal(t, map[string]string{"compute": "5", "storage": "true"}, overrides)

	// A nested entry with an empty overrides map clears the overrides.
	value, overrides, err = parseCustomizedDefaultSettingEntry(`{"value":"x","nodeGroupOverrides":{}}`)
	require.NoError(t, err)
	assert.Equal(t, "x", value)
	assert.NotNil(t, overrides)
	assert.Empty(t, overrides)

	// Unknown keys next to the nested keys are an error.
	_, _, err = parseCustomizedDefaultSettingEntry(`{"value":"x","other":1}`)
	require.Error(t, err)
}

func TestGetCustomizedDefaultSettingsWithNodeGroupOverrides(t *testing.T) {
	cm := &corev1.ConfigMap{Data: map[string]string{DefaultSettingYAMLFileName: `
data-engine-cpu-mask: '{"nodeGroupOverrides":{"compute":{"v2":"0x1"}},"value":{"v2":"0x3"}}'
guaranteed-instance-manager-cpu: '{"value":10,"nodeGroupOverrides":{"storage":20}}'
data-engine-memory-size: '{"value":{"v2":4096},"nodeGroupOverrides":{"storage":{"v2":8192}}}'
data-engine-spdk-startup-options: '{"nodeGroupOverrides":{"storage":{"iobuf_set_options":{"small_pool_count":32768}}}}'
replica-soft-anti-affinity: "true"
`}}

	values, overrides, err := GetCustomizedDefaultSettings(cm)
	require.NoError(t, err)
	assert.Equal(t, `{"v2":"0x3"}`, values[string(SettingNameDataEngineCPUMask)])
	assert.Equal(t, "10", values[string(SettingNameGuaranteedInstanceManagerCPU)])
	assert.Equal(t, "true", values[string(SettingNameReplicaSoftAntiAffinity)])
	assert.Equal(t, map[string]string{"compute": `{"v2":"0x1"}`}, overrides[string(SettingNameDataEngineCPUMask)])
	assert.Equal(t, map[string]string{"storage": "20"}, overrides[string(SettingNameGuaranteedInstanceManagerCPU)])
	// Scalar members of a per data engine map emitted as JSON numbers read as strings.
	assert.Equal(t, `{"v2":"4096"}`, values[string(SettingNameDataEngineMemorySize)])
	assert.Equal(t, map[string]string{"storage": `{"v2":"8192"}`}, overrides[string(SettingNameDataEngineMemorySize)])
	// A nested entry without a value keeps its overrides for a setting whose default is empty.
	assert.Equal(t, "", values[string(SettingNameDataEngineSPDKStartupOptions)])
	assert.Equal(t, map[string]string{"storage": `{"iobuf_set_options":{"small_pool_count":32768}}`}, overrides[string(SettingNameDataEngineSPDKStartupOptions)])
	_, plainHasOverrides := overrides[string(SettingNameReplicaSoftAntiAffinity)]
	assert.False(t, plainHasOverrides)
}

func TestUnmarshalNodeComponentResourceRequirements(t *testing.T) {
	// Empty is an empty map.
	requirements, err := UnmarshalNodeComponentResourceRequirements("")
	require.NoError(t, err)
	assert.Empty(t, requirements)

	requirements, err = UnmarshalNodeComponentResourceRequirements(`{
		"instance-manager-v2": {"requests": {"cpu": "2", "memory": "2Gi"}, "limits": {"cpu": "2", "memory": "4Gi"}},
		"share-manager": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"memory": "256Mi"}}
	}`)
	require.NoError(t, err)
	require.Len(t, requirements, 2)
	assert.Equal(t, "2", requirements[NodeComponentInstanceManagerV2].Requests.Cpu().String())
	assert.Equal(t, "4Gi", requirements[NodeComponentInstanceManagerV2].Limits.Memory().String())
	assert.Nil(t, requirements[NodeComponentInstanceManagerV1])

	// JSON null is not an object, and trailing tokens are rejected.
	_, err = UnmarshalNodeComponentResourceRequirements(`null`)
	require.Error(t, err)
	_, err = UnmarshalNodeComponentResourceRequirements(`{}{}`)
	require.Error(t, err)

	// Unknown component.
	_, err = UnmarshalNodeComponentResourceRequirements(`{"csi-attacher": {"requests": {"cpu": "1"}}}`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown component")

	// Unknown field inside the requirements.
	_, err = UnmarshalNodeComponentResourceRequirements(`{"share-manager": {"request": {"cpu": "1"}}}`)
	require.Error(t, err)

	// Bad quantity.
	_, err = UnmarshalNodeComponentResourceRequirements(`{"share-manager": {"requests": {"cpu": "two"}}}`)
	require.Error(t, err)

	// Request above limit.
	_, err = UnmarshalNodeComponentResourceRequirements(`{"share-manager": {"requests": {"cpu": "2"}, "limits": {"cpu": "1"}}}`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds its limit")

	// The setting validator uses the same parser.
	require.NoError(t, ValidateSetting(string(SettingNameSystemManagedNodeComponentsResourceRequirements), `{"backing-image-manager": {"requests": {"cpu": "50m"}}}`))
	require.Error(t, ValidateSetting(string(SettingNameSystemManagedNodeComponentsResourceRequirements), `{"nope": {}}`))

	// A node group override merges per component.
	definition, ok := GetSettingDefinition(SettingNameSystemManagedNodeComponentsResourceRequirements)
	require.True(t, ok)
	assert.True(t, definition.NodeSpecific)
	merged, err := MergeNodeGroupOverride(
		`{"instance-manager-v2": {"requests": {"cpu": "2"}}, "share-manager": {"requests": {"cpu": "50m"}}}`,
		`{"instance-manager-v2": {"requests": {"cpu": "4", "memory": "1Gi"}}}`)
	require.NoError(t, err)
	mergedRequirements, err := UnmarshalNodeComponentResourceRequirements(merged)
	require.NoError(t, err)
	assert.Equal(t, "4", mergedRequirements[NodeComponentInstanceManagerV2].Requests.Cpu().String())
	assert.Equal(t, "1Gi", mergedRequirements[NodeComponentInstanceManagerV2].Requests.Memory().String())
	assert.Equal(t, "50m", mergedRequirements[NodeComponentShareManager].Requests.Cpu().String())

	// Null removes keys even when the global value is empty.
	merged, err = MergeNodeGroupOverride("", `{"instance-manager-v2": {"requests": {"cpu": "2", "memory": null}}}`)
	require.NoError(t, err)
	mergedRequirements, err = UnmarshalNodeComponentResourceRequirements(merged)
	require.NoError(t, err)
	assert.Equal(t, "2", mergedRequirements[NodeComponentInstanceManagerV2].Requests.Cpu().String())
	_, hasMemory := mergedRequirements[NodeComponentInstanceManagerV2].Requests[corev1.ResourceMemory]
	assert.False(t, hasMemory)

	assert.Equal(t, NodeComponentInstanceManagerV1, NodeComponentInstanceManagerKey(longhorn.DataEngineTypeV1))
	assert.Equal(t, NodeComponentInstanceManagerV2, NodeComponentInstanceManagerKey(longhorn.DataEngineTypeV2))

	var zero *corev1.ResourceRequirements
	require.NoError(t, validateResourceRequirements(zero))
}

func TestUnmarshalSPDKStartupOptions(t *testing.T) {
	options, err := UnmarshalSPDKStartupOptions("")
	require.NoError(t, err)
	assert.Empty(t, options)

	// Any method and parameter is accepted; spdk_tgt is the judge.
	options, err = UnmarshalSPDKStartupOptions(`{
		"iobuf_set_options": {"small_pool_count": 16384, "enable_numa": true},
		"nvmf_set_crdt": {"crdt1": 1},
		"not_a_method": {"whatever": "x"}
	}`)
	require.NoError(t, err)
	assert.Equal(t, float64(16384), options["iobuf_set_options"]["small_pool_count"])
	assert.Equal(t, "x", options["not_a_method"]["whatever"])

	// A null parameter is dropped rather than passed to spdk_tgt.
	options, err = UnmarshalSPDKStartupOptions(`{"iobuf_set_options": {"small_pool_count": null, "large_pool_count": 1}}`)
	require.NoError(t, err)
	assert.Equal(t, map[string]interface{}{"large_pool_count": float64(1)}, options["iobuf_set_options"])

	// Only the shape is checked: an object of method name to parameter object.
	for name, value := range map[string]string{
		"not an object":        `[1,2]`,
		"params not an object": `{"iobuf_set_options": 1}`,
		"not json":             `iobuf`,
		"null":                 `null`,
		"null with spaces":     `  null  `,
	} {
		_, err := UnmarshalSPDKStartupOptions(value)
		require.Error(t, err, name)
		require.Error(t, ValidateSetting(string(SettingNameDataEngineSPDKStartupOptions), value), name)
	}
	require.NoError(t, ValidateSetting(string(SettingNameDataEngineSPDKStartupOptions), `{"bdev_nvme_set_options": {"timeout_us": 1}}`))
	require.NoError(t, ValidateSetting(string(SettingNameDataEngineSPDKStartupOptions), ""))
}

func TestRenderSPDKStartupConfig(t *testing.T) {
	rendered, err := RenderSPDKStartupConfig(SPDKStartupOptions{})
	require.NoError(t, err)
	assert.Equal(t, "", rendered)

	// Empty methods are dropped too.
	rendered, err = RenderSPDKStartupConfig(SPDKStartupOptions{"bdev_set_options": {}})
	require.NoError(t, err)
	assert.Equal(t, "", rendered)

	options, err := UnmarshalSPDKStartupOptions(`{"iobuf_set_options": {"small_pool_count": 32768}, "bdev_nvme_set_options": {"timeout_us": 1}, "bdev_set_options": {"bdev_io_pool_size": 65536}}`)
	require.NoError(t, err)
	rendered, err = RenderSPDKStartupConfig(options)
	require.NoError(t, err)

	var config struct {
		Subsystems []struct {
			Subsystem string `json:"subsystem"`
			Config    []struct {
				Method string                 `json:"method"`
				Params map[string]interface{} `json:"params"`
			} `json:"config"`
		} `json:"subsystems"`
	}
	require.NoError(t, json.Unmarshal([]byte(rendered), &config))
	require.Len(t, config.Subsystems, 3)
	// Methods are sorted; the subsystem is the method name prefix.
	assert.Equal(t, "bdev", config.Subsystems[0].Subsystem)
	assert.Equal(t, "bdev_nvme_set_options", config.Subsystems[0].Config[0].Method)
	assert.Equal(t, "bdev", config.Subsystems[1].Subsystem)
	assert.Equal(t, "bdev_set_options", config.Subsystems[1].Config[0].Method)
	assert.Equal(t, float64(65536), config.Subsystems[1].Config[0].Params["bdev_io_pool_size"])
	assert.Equal(t, "iobuf", config.Subsystems[2].Subsystem)
	assert.Equal(t, float64(32768), config.Subsystems[2].Config[0].Params["small_pool_count"])

	// Rendering is deterministic.
	again, err := RenderSPDKStartupConfig(options)
	require.NoError(t, err)
	assert.Equal(t, rendered, again)

	// A node group override is a merge patch: one parameter can be changed, the rest is kept.
	definition, ok := GetSettingDefinition(SettingNameDataEngineSPDKStartupOptions)
	require.True(t, ok)
	assert.True(t, definition.NodeSpecific)
	merged, err := MergeNodeGroupOverride(
		`{"iobuf_set_options": {"small_pool_count": 8192, "large_pool_count": 1024}, "bdev_set_options": {"bdev_io_pool_size": 65536}}`,
		`{"iobuf_set_options": {"small_pool_count": 32768}, "bdev_set_options": null}`)
	require.NoError(t, err)
	mergedOptions, err := UnmarshalSPDKStartupOptions(merged)
	require.NoError(t, err)
	assert.Equal(t, float64(32768), mergedOptions["iobuf_set_options"]["small_pool_count"])
	assert.Equal(t, float64(1024), mergedOptions["iobuf_set_options"]["large_pool_count"])
	_, bdevKept := mergedOptions["bdev_set_options"]
	assert.False(t, bdevKept, "null removes the method")
}
