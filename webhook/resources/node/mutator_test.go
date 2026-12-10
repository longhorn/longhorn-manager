package node

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// The provisioningMode field is omitempty, so an unset mode has no key in the
// stored object: the stamp must be an "add" op, a "replace" would be rejected
// when the API server applies the patch.
func TestMutateStampsLVMDiskProvisioningModeWithAddOp(t *testing.T) {
	node := &longhorn.Node{
		Spec: longhorn.NodeSpec{
			Disks: map[string]longhorn.DiskSpec{
				"disk-lvm": {
					Path: "/dev/sdb",
					Type: longhorn.DiskTypeLVM,
					Tags: []string{},
				},
				"disk-fs": {
					Path: "/var/lib/longhorn",
					Type: longhorn.DiskTypeFilesystem,
					Tags: []string{},
				},
			},
		},
	}

	patchOps, err := mutate(node)
	require.NoError(t, err)

	var modeOps []string
	for _, op := range patchOps {
		if strings.Contains(op, "provisioningMode") {
			modeOps = append(modeOps, op)
		}
	}
	require.Len(t, modeOps, 1, "only the lvm disk gets a provisioning mode")
	require.Contains(t, modeOps[0], `"op": "add"`)
	require.Contains(t, modeOps[0], "disk-lvm")
	require.Contains(t, modeOps[0], `"thick"`)
}
