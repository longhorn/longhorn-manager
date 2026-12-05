package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
)

func TestAddLonghornAPITokenToPodSpec(t *testing.T) {
	podSpec := &corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "sidecar"},
			{
				Name:         "client",
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			},
		},
		Volumes: []corev1.Volume{{Name: "data"}},
	}

	AddLonghornAPITokenToPodSpec(podSpec, "client")

	require.Len(t, podSpec.Volumes, 2)
	assert.Equal(t, "data", podSpec.Volumes[0].Name)
	volume := podSpec.Volumes[1]
	require.NotNil(t, volume.Projected)
	require.Len(t, volume.Projected.Sources, 1)
	token := volume.Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, token)
	// The audience the REST API of longhorn-manager accepts besides the
	// default audience of the cluster.
	assert.Equal(t, "longhorn-manager", token.Audience)
	require.NotNil(t, token.ExpirationSeconds)
	// The kubelet refuses a token that lives shorter than ten minutes.
	assert.GreaterOrEqual(t, *token.ExpirationSeconds, int64(600))

	assert.Empty(t, podSpec.Containers[0].VolumeMounts, "only the named container gets the token")
	mounts := podSpec.Containers[1].VolumeMounts
	require.Len(t, mounts, 2)
	assert.Equal(t, "data", mounts[0].Name)
	assert.Equal(t, volume.Name, mounts[1].Name)
	assert.True(t, mounts[1].ReadOnly)
	assert.Equal(t, "/var/run/secrets/longhorn.io/api/token", mounts[1].MountPath+"/"+token.Path)
	assert.Equal(t, "/var/run/secrets/longhorn.io/api/token", LonghornAPITokenFile)
}
