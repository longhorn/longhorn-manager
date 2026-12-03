package csi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// The CSI plugin calls the REST API, so its container must mount a token for
// that API. The sidecar containers of the pod do not call it.
func TestPluginDeploymentMountsLonghornAPIToken(t *testing.T) {
	plugin := NewPluginDeployment("longhorn-system", "longhorn-service-account",
		"registrar-image", "liveness-image", "manager-image", "http://longhorn-backend:9500/v1", "/var/lib/kubelet",
		nil, "", "", "", corev1.PullIfNotPresent, nil, &longhorn.Setting{}, nil, false)
	podSpec := plugin.daemonSet.Spec.Template.Spec

	var tokenVolumes []string
	for _, volume := range podSpec.Volumes {
		if volume.Projected == nil {
			continue
		}
		for _, source := range volume.Projected.Sources {
			if source.ServiceAccountToken != nil && source.ServiceAccountToken.Audience == types.LonghornAPIAudience {
				tokenVolumes = append(tokenVolumes, volume.Name)
			}
		}
	}
	require.Len(t, tokenVolumes, 1)

	mountedBy := []string{}
	for _, container := range podSpec.Containers {
		for _, mount := range container.VolumeMounts {
			if mount.Name == tokenVolumes[0] {
				mountedBy = append(mountedBy, container.Name)
			}
		}
	}
	assert.Equal(t, []string{types.CSIPluginName}, mountedBy)
}
