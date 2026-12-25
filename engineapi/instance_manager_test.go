package engineapi

import (
	"testing"

	"github.com/stretchr/testify/require"

	iscsidevtypes "github.com/longhorn/go-iscsi-helper/types"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const testEngineImage = "longhornio/longhorn-engine:test"

// engineIPFamilyArgsTestCases are the rows of the V1 engine creation argument test.
var engineIPFamilyArgsTestCases = []struct {
	name          string
	cliAPIVersion int
	family        string
	expectFlags   []string
	expectError   string
}{
	{name: "CLI API 12 without family", cliAPIVersion: 12, family: ""},
	{
		name: "CLI API 12 with ipv4", cliAPIVersion: 12, family: types.DataEngineIPFamilyIPv4,
		expectError: "data-plane-ip-family=ipv4 requires engine CLI API version 13 or later, but engine image " + testEngineImage + " reports CLI API version 12; upgrade the engine image, or detach all volumes and set data-plane-ip-family to default",
	},
	{
		name: "CLI API 12 with ipv6", cliAPIVersion: 12, family: types.DataEngineIPFamilyIPv6,
		expectError: "data-plane-ip-family=ipv6 requires engine CLI API version 13 or later, but engine image " + testEngineImage + " reports CLI API version 12; upgrade the engine image, or detach all volumes and set data-plane-ip-family to default",
	},
	{name: "CLI API 13 without family", cliAPIVersion: 13, family: ""},
	{name: "CLI API 13 with ipv4", cliAPIVersion: 13, family: types.DataEngineIPFamilyIPv4, expectFlags: []string{"--ip-family", "ipv4"}},
	{name: "CLI API 13 with ipv6", cliAPIVersion: 13, family: types.DataEngineIPFamilyIPv6, expectFlags: []string{"--ip-family", "ipv6"}},
	{name: "CLI API 14 with ipv6", cliAPIVersion: 14, family: types.DataEngineIPFamilyIPv6, expectFlags: []string{"--ip-family", "ipv6"}},
}

func newIPFamilyTestEngine() *longhorn.Engine {
	engine := &longhorn.Engine{}
	engine.Name = "test-engine"
	engine.Spec.DataEngine = longhorn.DataEngineTypeV1
	engine.Spec.Image = testEngineImage
	engine.Spec.VolumeName = "test-volume"
	engine.Spec.VolumeSize = 1 << 30
	engine.Status.CurrentSize = engine.Spec.VolumeSize
	engine.Status.CurrentReplicaAddressMap = map[string]string{"replica": "[2001:db8::20]:10000"}
	engine.Spec.UpgradedReplicaAddressMap = engine.Status.CurrentReplicaAddressMap
	return engine
}

func TestGetBinaryAndArgsForEngineProcessCreation(t *testing.T) {
	for _, tc := range engineIPFamilyArgsTestCases {
		t.Run(tc.name, func(t *testing.T) {
			binary, args, err := getBinaryAndArgsForEngineProcessCreation(newIPFamilyTestEngine(), iscsidevtypes.FrontendTGTBlockDev, 0, 0, "", tc.cliAPIVersion, false, tc.family)
			if tc.expectError != "" {
				require.EqualError(t, err, tc.expectError)
				require.Empty(t, binary)
				require.Empty(t, args)
				return
			}
			require.NoError(t, err)
			require.Contains(t, args, "tcp://[2001:db8::20]:10000")
			if tc.expectFlags == nil {
				require.NotContains(t, args, "--ip-family")
				return
			}
			require.Equal(t, tc.expectFlags, args[len(args)-2:])
		})
	}
}

func TestGetBinaryAndArgsForEngineProcessUpgrade(t *testing.T) {
	upgrade := func(cliAPIVersion int) (string, []string, error) {
		return getBinaryAndArgsForEngineProcessUpgrade(&EngineInstanceUpgradeRequest{
			Engine: newIPFamilyTestEngine(), EngineCLIAPIVersion: cliAPIVersion, IPFamily: types.DataEngineIPFamilyIPv6,
			VolumeFrontend: longhorn.VolumeFrontendBlockDev,
		})
	}

	binary, args, err := upgrade(MinCLIAPIVersionForIPFamily)
	require.NoError(t, err)
	require.Equal(t, "/engine-binaries/longhornio-longhorn-engine-test/longhorn", binary)
	require.Contains(t, args, "--upgrade")
	require.Contains(t, args, "tcp://[2001:db8::20]:10000")
	require.Equal(t, []string{"--ip-family", "ipv6"}, args[len(args)-2:])

	_, _, err = upgrade(MinCLIAPIVersionForIPFamily - 1)
	require.ErrorContains(t, err, "requires engine CLI API version 13 or later")
}
