package types

import (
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
