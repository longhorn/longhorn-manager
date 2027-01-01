package node

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// The provisioningMode field is omitempty, so an unset mode has no key in the
// stored object: the stamp must be an "add" op, a "replace" would be rejected
// when the API server applies the patch.
func TestDiskPatchPath(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{name: "default", want: `"/spec/disks/default/tags"`},
		{name: "a/b", want: `"/spec/disks/a~1b/tags"`},
		{name: "a~b", want: `"/spec/disks/a~0b/tags"`},
		{name: "a~1b", want: `"/spec/disks/a~01b/tags"`},
		{name: `a"b`, want: `"/spec/disks/a\"b/tags"`},
		{name: `a\b`, want: `"/spec/disks/a\\b/tags"`},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, diskPatchPath(tt.name, "tags"))
	}
}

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

	patchOps, err := mutate(nil, node)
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

func TestNodeMutatorUpdateProvisioningMode(t *testing.T) {
	lvmDisk := func(mode longhorn.ProvisioningMode) longhorn.DiskSpec {
		return longhorn.DiskSpec{Path: "/dev/sdb", Type: longhorn.DiskTypeLVM, Tags: []string{}, ProvisioningMode: mode}
	}
	blockDisk := longhorn.DiskSpec{Path: "/dev/sdb", Type: longhorn.DiskTypeBlock, Tags: []string{}}

	testCases := []struct {
		name         string
		oldDisks     map[string]longhorn.DiskSpec
		newDisk      longhorn.DiskSpec
		expectedMode longhorn.ProvisioningMode // empty when the mode is left as requested
	}{
		{
			name:         "existing thin disk keeps its mode when the request omits it",
			oldDisks:     map[string]longhorn.DiskSpec{"disk-1": lvmDisk(longhorn.ProvisioningModeThin)},
			newDisk:      lvmDisk(""),
			expectedMode: longhorn.ProvisioningModeThin,
		},
		{
			name:         "existing thick disk keeps its mode when the request omits it",
			oldDisks:     map[string]longhorn.DiskSpec{"disk-1": lvmDisk(longhorn.ProvisioningModeThick)},
			newDisk:      lvmDisk(""),
			expectedMode: longhorn.ProvisioningModeThick,
		},
		{
			name:     "explicit mode change is left for the validator to reject",
			oldDisks: map[string]longhorn.DiskSpec{"disk-1": lvmDisk(longhorn.ProvisioningModeThin)},
			newDisk:  lvmDisk(longhorn.ProvisioningModeThick),
		},
		{
			name:         "disk added next to a thin disk defaults to thick",
			oldDisks:     map[string]longhorn.DiskSpec{"disk-2": lvmDisk(longhorn.ProvisioningModeThin)},
			newDisk:      lvmDisk(""),
			expectedMode: longhorn.ProvisioningModeThick,
		},
		{
			name:         "existing disk without a mode defaults to thick",
			oldDisks:     map[string]longhorn.DiskSpec{"disk-1": lvmDisk("")},
			newDisk:      lvmDisk(""),
			expectedMode: longhorn.ProvisioningModeThick,
		},
		{
			name:     "block disk gets no mode",
			oldDisks: map[string]longhorn.DiskSpec{"disk-1": blockDisk},
			newDisk:  blockDisk,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			oldNode := &longhorn.Node{Spec: longhorn.NodeSpec{Disks: tc.oldDisks}}
			newNode := &longhorn.Node{Spec: longhorn.NodeSpec{Disks: map[string]longhorn.DiskSpec{"disk-1": tc.newDisk}}}

			patchOps, err := (&nodeMutator{}).Update(nil, oldNode, newNode)
			require.NoError(t, err)

			var modeOps []string
			for _, op := range patchOps {
				if strings.Contains(op, "provisioningMode") {
					modeOps = append(modeOps, op)
				}
			}
			if tc.expectedMode == "" {
				require.Empty(t, modeOps)
				return
			}
			require.Equal(t, []string{fmt.Sprintf(`{"op": "add", "path": "/spec/disks/disk-1/provisioningMode", "value": "%s"}`, tc.expectedMode)}, modeOps)
		})
	}
}
