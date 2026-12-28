package v1131to1132

import (
	"testing"

	"github.com/stretchr/testify/require"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// Clearing spec.engineNodeID must never move a running engine.
func TestUpgradeVolumeEngineNodeID(t *testing.T) {
	for _, tc := range []struct {
		name                string
		nodeID              string
		engineNodeID        string
		currentEngineNodeID string
		wantEngineNodeID    string
	}{
		{name: "detached", engineNodeID: "node-1"},
		{name: "detaching", engineNodeID: "node-1", currentEngineNodeID: "node-1", wantEngineNodeID: "node-1"},
		{name: "attaching", nodeID: "node-1", engineNodeID: "node-1"},
		{name: "engine on volume node", nodeID: "node-1", engineNodeID: "node-1", currentEngineNodeID: "node-1"},
		{name: "engine on another node", nodeID: "node-2", engineNodeID: "node-1", currentEngineNodeID: "node-1", wantEngineNodeID: "node-1"},
		{name: "switchover in progress", nodeID: "node-1", engineNodeID: "node-1", currentEngineNodeID: "node-2", wantEngineNodeID: "node-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: "vol", Namespace: "longhorn-system"},
				Spec:       longhorn.VolumeSpec{NodeID: tc.nodeID, EngineNodeID: tc.engineNodeID},
				Status:     longhorn.VolumeStatus{CurrentEngineNodeID: tc.currentEngineNodeID},
			}
			resourceMaps := map[string]any{types.LonghornKindVolume: map[string]*longhorn.Volume{volume.Name: volume}}

			require.NoError(t, upgradeVolumeEngineNodeID("longhorn-system", nil, resourceMaps))
			require.Equal(t, tc.wantEngineNodeID, volume.Spec.EngineNodeID)
		})
	}
}
