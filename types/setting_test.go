package types

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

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

}
