package engineapi

import (
	"testing"

	"github.com/stretchr/testify/require"

	commonnet "github.com/longhorn/go-common-libs/net"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const testEngineImage = "longhornio/longhorn-engine:test"

// engineIPFamilyArgsTestCases are the rows of the V1 engine creation and
// upgrade argument tests.
var engineIPFamilyArgsTestCases = []struct {
	name          string
	cliAPIVersion int
	family        commonnet.IPFamily
	expectFlags   []string
	expectError   string
}{
	{name: "CLI API 12 without family", cliAPIVersion: 12, family: commonnet.IPFamilyUnspecified},
	{name: "CLI API 12 with default", cliAPIVersion: 12, family: "default"},
	{
		name: "CLI API 12 with ipv4", cliAPIVersion: 12, family: commonnet.IPFamilyIPv4,
		expectError: "preferred-data-engine-ip-family=ipv4 requires engine CLI API version 13 or later, but engine image " + testEngineImage + " reports CLI API version 12; upgrade the engine image or set preferred-data-engine-ip-family to default",
	},
	{
		name: "CLI API 12 with ipv6", cliAPIVersion: 12, family: commonnet.IPFamilyIPv6,
		expectError: "preferred-data-engine-ip-family=ipv6 requires engine CLI API version 13 or later, but engine image " + testEngineImage + " reports CLI API version 12; upgrade the engine image or set preferred-data-engine-ip-family to default",
	},
	{name: "CLI API 13 without family", cliAPIVersion: 13, family: commonnet.IPFamilyUnspecified},
	{name: "CLI API 13 with default", cliAPIVersion: 13, family: "default"},
	{name: "CLI API 13 with ipv4", cliAPIVersion: 13, family: commonnet.IPFamilyIPv4, expectFlags: []string{"--ip-family", "ipv4"}},
	{name: "CLI API 13 with ipv6", cliAPIVersion: 13, family: commonnet.IPFamilyIPv6, expectFlags: []string{"--ip-family", "ipv6"}},
	{name: "CLI API 13 with padded ipv6", cliAPIVersion: 13, family: " ipv6 ", expectFlags: []string{"--ip-family", "ipv6"}},
	{name: "CLI API 14 with ipv6", cliAPIVersion: 14, family: commonnet.IPFamilyIPv6, expectFlags: []string{"--ip-family", "ipv6"}},
	{name: "CLI API 13 with invalid family", cliAPIVersion: 13, family: "invalid", expectError: `invalid preferred-data-engine-ip-family value "invalid"`},
}

func newIPFamilyTestEngine(dataEngine longhorn.DataEngineType) *longhorn.Engine {
	engine := &longhorn.Engine{}
	engine.Name = "test-engine"
	engine.Spec.DataEngine = dataEngine
	engine.Spec.Image = testEngineImage
	engine.Spec.VolumeName = "test-volume"
	engine.Spec.VolumeSize = 1 << 30
	engine.Status.CurrentSize = engine.Spec.VolumeSize
	engine.Status.CurrentReplicaAddressMap = map[string]string{"replica": "[2001:db8::20]:10000"}
	engine.Spec.UpgradedReplicaAddressMap = engine.Status.CurrentReplicaAddressMap
	return engine
}

func TestGetBinaryAndArgsForEngineInstanceCreation(t *testing.T) {
	for _, tc := range engineIPFamilyArgsTestCases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newIPFamilyTestEngine(longhorn.DataEngineTypeV1)
			binary, args, err := getBinaryAndArgsForEngineInstanceCreation(&EngineInstanceCreateRequest{
				Engine: engine, EngineCLIAPIVersion: tc.cliAPIVersion, IPFamily: tc.family,
			}, "tgt-blockdev")
			if tc.expectError != "" {
				require.EqualError(t, err, tc.expectError)
				require.Empty(t, binary)
				require.Empty(t, args)
				return
			}
			require.NoError(t, err)
			_, baseArgs, err := getBinaryAndArgsForEngineProcessCreation(engine, "tgt-blockdev", 0, 0, "", tc.cliAPIVersion, false)
			require.NoError(t, err)
			require.Contains(t, args, "tcp://[2001:db8::20]:10000")
			require.Equal(t, append(baseArgs, tc.expectFlags...), args)
		})
	}
	t.Run("V2 engine with ipv6 has no arguments", func(t *testing.T) {
		binary, args, err := getBinaryAndArgsForEngineInstanceCreation(&EngineInstanceCreateRequest{
			Engine: newIPFamilyTestEngine(longhorn.DataEngineTypeV2), EngineCLIAPIVersion: 13, IPFamily: commonnet.IPFamilyIPv6,
		}, "")
		require.NoError(t, err)
		require.Empty(t, binary)
		require.Empty(t, args)
	})
}

func TestGetBinaryAndArgsForEngineProcessUpgrade(t *testing.T) {
	for _, tc := range engineIPFamilyArgsTestCases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newIPFamilyTestEngine(longhorn.DataEngineTypeV1)
			binary, args, err := getBinaryAndArgsForEngineProcessUpgrade(&EngineInstanceUpgradeRequest{
				Engine: engine, EngineCLIAPIVersion: tc.cliAPIVersion, IPFamily: tc.family,
				VolumeFrontend: longhorn.VolumeFrontendBlockDev,
			})
			if tc.expectError != "" {
				require.EqualError(t, err, tc.expectError)
				require.Empty(t, binary)
				require.Empty(t, args)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "/engine-binaries/longhornio-longhorn-engine-test/longhorn", binary)
			require.Contains(t, args, "--upgrade")
			require.Contains(t, args, "tcp://[2001:db8::20]:10000")
			if tc.expectFlags == nil {
				require.NotContains(t, args, "--ip-family")
			} else {
				require.Equal(t, tc.expectFlags, args[len(args)-2:])
			}
		})
	}
}

func TestEngineInstanceCreate(t *testing.T) {
	// The client has no gRPC connection: a request that is not rejected
	// before the RPC panics.
	client := &InstanceManagerClient{apiMinVersion: 1, apiVersion: CurrentInstanceManagerAPIVersion}
	for _, tc := range []struct {
		name        string
		family      commonnet.IPFamily
		expectError string
	}{
		{name: "ipv4 with CLI API 12 is rejected", family: commonnet.IPFamilyIPv4, expectError: "requires engine CLI API version 13 or later"},
		{name: "ipv6 with CLI API 12 is rejected", family: commonnet.IPFamilyIPv6, expectError: "requires engine CLI API version 13 or later"},
		{name: "invalid family is rejected", family: "invalid", expectError: `invalid preferred-data-engine-ip-family value "invalid"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.EngineInstanceCreate(&EngineInstanceCreateRequest{
				Engine: newIPFamilyTestEngine(longhorn.DataEngineTypeV1), EngineCLIAPIVersion: 12, IPFamily: tc.family,
			})
			require.ErrorContains(t, err, tc.expectError)
		})
	}
}

func TestEngineInstanceUpgrade(t *testing.T) {
	// The client has no gRPC connection: a request that is not rejected
	// before the RPC panics.
	client := &InstanceManagerClient{apiMinVersion: 1, apiVersion: CurrentInstanceManagerAPIVersion}
	for _, tc := range []struct {
		name        string
		family      commonnet.IPFamily
		expectError string
	}{
		{name: "ipv4 with CLI API 12 is rejected", family: commonnet.IPFamilyIPv4, expectError: "requires engine CLI API version 13 or later"},
		{name: "ipv6 with CLI API 12 is rejected", family: commonnet.IPFamilyIPv6, expectError: "requires engine CLI API version 13 or later"},
		{name: "invalid family is rejected", family: "invalid", expectError: `invalid preferred-data-engine-ip-family value "invalid"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.EngineInstanceUpgrade(&EngineInstanceUpgradeRequest{
				Engine: newIPFamilyTestEngine(longhorn.DataEngineTypeV1), EngineCLIAPIVersion: 12, IPFamily: tc.family,
				VolumeFrontend: longhorn.VolumeFrontendBlockDev,
			})
			require.ErrorContains(t, err, tc.expectError)
		})
	}
}
