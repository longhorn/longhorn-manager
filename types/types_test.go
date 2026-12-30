package types

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	TestErrErrorFmt  = "Unexpected error for test case: %s: %v"
	TestErrResultFmt = "Unexpected result for test case: %s"
)

func Test(t *testing.T) { TestingT(t) }

type TestSuite struct {
}

var _ = Suite(&TestSuite{})

func TestDataEnginePredicates(t *testing.T) {
	tests := []struct {
		name    string
		engine  longhorn.DataEngineType
		isV1    bool
		isV2    bool
		isLocal bool
	}{
		{name: "v1", engine: longhorn.DataEngineTypeV1, isV1: true},
		{name: "v2", engine: longhorn.DataEngineTypeV2, isV2: true},
		{name: "local", engine: longhorn.DataEngineTypeLocal, isLocal: true},
		// An unset data engine is treated as v1 for objects created before the field existed.
		{name: "empty", engine: "", isV1: true},
		{name: "unknown", engine: "unknown"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := IsDataEngineV1(test.engine); got != test.isV1 {
				t.Fatalf("IsDataEngineV1(%q) = %v, want %v", test.engine, got, test.isV1)
			}
			if got := IsDataEngineV2(test.engine); got != test.isV2 {
				t.Fatalf("IsDataEngineV2(%q) = %v, want %v", test.engine, got, test.isV2)
			}
			if got := IsDataEngineLocal(test.engine); got != test.isLocal {
				t.Fatalf("IsDataEngineLocal(%q) = %v, want %v", test.engine, got, test.isLocal)
			}
		})
	}
}

func TestLocalDataEngineSettings(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameLocalDataEngine)
	if !ok {
		t.Fatal("local data engine setting definition is missing")
	}
	if definition.Type != SettingTypeBool || definition.Default != "false" {
		t.Fatalf("unexpected local data engine setting definition: %#v", definition)
	}

	tests := []struct {
		name     SettingName
		expected string
	}{
		{name: SettingNameDefaultReplicaCount, expected: "1"},
		{name: SettingNameGuaranteedInstanceManagerCPU, expected: "1"},
	}
	for _, test := range tests {
		definition, ok := GetSettingDefinition(test.name)
		if !ok {
			t.Fatalf("setting definition %v is missing", test.name)
		}
		defaults := map[string]string{}
		if err := json.Unmarshal([]byte(definition.Default), &defaults); err != nil {
			t.Fatalf("failed to parse %v defaults: %v", test.name, err)
		}
		if got := defaults[string(longhorn.DataEngineTypeLocal)]; got != test.expected {
			t.Fatalf("%v local default = %q, want %q", test.name, got, test.expected)
		}
	}
}

func (s *TestSuite) SetUpTest(c *C) {
	logrus.SetLevel(logrus.DebugLevel)
}

func (s *TestSuite) TestIsInstanceManagerUpgradeAuthorizedByControl(c *C) {
	imu := &longhorn.InstanceManagerUpgrade{
		ObjectMeta: metav1.ObjectMeta{Name: "imu"},
		Spec:       longhorn.InstanceManagerUpgradeSpec{NodeID: "node-a"},
	}
	control := &longhorn.InstanceManagerUpgradeControl{
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			CurrentNode: "node-a",
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				"node-a": {State: longhorn.NodeUpgradeStateInProgress, IMUName: imu.Name},
			},
		},
	}
	c.Assert(IsInstanceManagerUpgradeAuthorizedByControl(imu, control), Equals, true)

	control = control.DeepCopy()
	control.Status.Nodes["node-a"] = longhorn.NodeUpgradeInfo{State: longhorn.NodeUpgradeStatePending, IMUName: imu.Name}
	c.Assert(IsInstanceManagerUpgradeAuthorizedByControl(imu, control), Equals, false)
	c.Assert(IsInstanceManagerUpgradeAuthorizedByControl(imu, nil), Equals, false)
}

func (s *TestSuite) TestParseToleration(c *C) {
	type testCase struct {
		input string

		expectedToleration []corev1.Toleration
		expectError        bool
	}
	testCases := map[string]testCase{
		"valid empty setting": {
			input:              "",
			expectedToleration: []corev1.Toleration{},
			expectError:        false,
		},
		"valid key:NoSchedule": {
			input: "key:NoSchedule",
			expectedToleration: []corev1.Toleration{
				{
					Key:      "key",
					Value:    "",
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoSchedule,
				},
			},
			expectError: false,
		},
		"valid key=value:NoExecute": {
			input: "key=value:NoExecute",
			expectedToleration: []corev1.Toleration{
				{
					Key:      "key",
					Value:    "value",
					Operator: corev1.TolerationOpEqual,
					Effect:   corev1.TaintEffectNoExecute,
				},
			},
			expectError: false,
		},
		"valid key=value:PreferNoSchedule": {
			input: "key=value:PreferNoSchedule",
			expectedToleration: []corev1.Toleration{
				{
					Key:      "key",
					Value:    "value",
					Operator: corev1.TolerationOpEqual,
					Effect:   corev1.TaintEffectPreferNoSchedule,
				},
			},
			expectError: false,
		},
		"valid key0:NoSchedule;key1=value:NoExecute": {
			input: "key0:NoSchedule;key1=value:NoExecute",
			expectedToleration: []corev1.Toleration{
				{
					Key:      "key0",
					Value:    "",
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoSchedule,
				},
				{
					Key:      "key1",
					Value:    "value",
					Operator: corev1.TolerationOpEqual,
					Effect:   corev1.TaintEffectNoExecute,
				},
			},
			expectError: false,
		},
		"invalid key:InvalidEffect": {
			input:              "key:InvalidEffect",
			expectedToleration: nil,
			expectError:        true,
		},
		"invalid key=value=NoSchedule": {
			input:              "key=value=NoSchedule",
			expectedToleration: nil,
			expectError:        true,
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v\n", testName)

		toleration, err := UnmarshalTolerations(testCase.input)
		if !testCase.expectError {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, testName, err))
		} else {
			c.Assert(err, NotNil)
		}

		c.Assert(reflect.DeepEqual(toleration, testCase.expectedToleration), Equals, true, Commentf(TestErrResultFmt, testName))
	}
}

func (s *TestSuite) TestIsSelectorsInTags(c *C) {
	type testCase struct {
		inputTags          []string
		inputSelectors     []string
		allowEmptySelector bool

		expected bool
	}
	testCases := map[string]testCase{
		"selectors exist": {
			inputTags:          []string{"aaa", "bbb", "ccc"},
			inputSelectors:     []string{"aaa", "bbb", "ccc"},
			allowEmptySelector: true,
			expected:           true,
		},
		"selectors mis-matched": {
			inputTags:          []string{"aaa", "bbb", "ccc"},
			inputSelectors:     []string{"aaa", "b", "ccc"},
			allowEmptySelector: true,
			expected:           false,
		},
		"selectors empty and tolerate": {
			inputTags:          []string{"aaa", "bbb", "ccc"},
			inputSelectors:     []string{},
			allowEmptySelector: true,
			expected:           true,
		},
		"selectors empty and not tolerate": {
			inputTags:          []string{"aaa", "bbb", "ccc"},
			inputSelectors:     []string{},
			allowEmptySelector: false,
			expected:           false,
		},
		"tags unsorted": {
			inputTags:          []string{"bbb", "aaa", "ccc"},
			inputSelectors:     []string{"aaa", "bbb", "ccc"},
			allowEmptySelector: true,
			expected:           true,
		},
		"tags empty": {
			inputTags:          []string{},
			inputSelectors:     []string{"aaa", "bbb", "ccc"},
			allowEmptySelector: true,
			expected:           false,
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v\n", testName)

		actual := IsSelectorsInTags(testCase.inputTags, testCase.inputSelectors, testCase.allowEmptySelector)
		c.Assert(actual, Equals, testCase.expected, Commentf(TestErrResultFmt, testName))
	}
}

func (s *TestSuite) TestGenerateEngineNameForVolume(c *C) {
	type testCase struct {
		volumeName        string
		currentEngineName string

		expectedEngineName string
	}
	testCases := map[string]testCase{
		"case 1: testvol, new engine": {
			volumeName:         "testvol",
			currentEngineName:  "",
			expectedEngineName: "testvol-e-0",
		},
		"case 2: testvol, new engine from old engine version": {
			volumeName:         "testvol",
			currentEngineName:  "testvol-e-abcdefgh",
			expectedEngineName: "testvol-e-1",
		},
		"case 3: testvol, new engine from new engine version": {
			volumeName:         "testvol",
			currentEngineName:  "testvol-e-0",
			expectedEngineName: "testvol-e-1",
		},
		"case 4: testvol, newer engine from new engine version": {
			volumeName:         "testvol",
			currentEngineName:  "testvol-e-1",
			expectedEngineName: "testvol-e-2",
		},
		"case 5: test-vol, new engine": {
			volumeName:         "test-vol",
			currentEngineName:  "",
			expectedEngineName: "test-vol-e-0",
		},
		"case 6: test-vol, new engine from old engine version": {
			volumeName:         "test-vol",
			currentEngineName:  "test-vol-e-xxxxxxxx",
			expectedEngineName: "test-vol-e-1",
		},
		"case 7: test-vol, new engine from new engine version": {
			volumeName:         "test-vol",
			currentEngineName:  "test-vol-e-0",
			expectedEngineName: "test-vol-e-1",
		},
		"case 8: test-vol, newer engine from new engine version": {
			volumeName:         "test-vol",
			currentEngineName:  "test-vol-e-1",
			expectedEngineName: "test-vol-e-2",
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v\n", testName)

		actual := GenerateEngineNameForVolume(testCase.volumeName, testCase.currentEngineName)
		c.Assert(actual, Equals, testCase.expectedEngineName, Commentf(TestErrResultFmt, testName))
	}
}

func (s *TestSuite) TestGenerateEngineFrontendNameForVolume(c *C) {
	type testCase struct {
		volumeName                string
		currentEngineFrontendName string

		expectedEngineFrontendName string
	}
	testCases := map[string]testCase{
		"case 1: testvol, new engine frontend": {
			volumeName:                 "testvol",
			currentEngineFrontendName:  "",
			expectedEngineFrontendName: "testvol-ef-0",
		},
		"case 2: testvol, new engine frontend from old format": {
			volumeName:                 "testvol",
			currentEngineFrontendName:  "testvol-ef",
			expectedEngineFrontendName: "testvol-ef-1",
		},
		"case 3: testvol, next engine frontend": {
			volumeName:                 "testvol",
			currentEngineFrontendName:  "testvol-ef-0",
			expectedEngineFrontendName: "testvol-ef-1",
		},
		"case 4: test-vol, newer engine frontend": {
			volumeName:                 "test-vol",
			currentEngineFrontendName:  "test-vol-ef-1",
			expectedEngineFrontendName: "test-vol-ef-2",
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v\n", testName)

		actual := GenerateEngineFrontendNameForVolume(testCase.volumeName, testCase.currentEngineFrontendName)
		c.Assert(actual, Equals, testCase.expectedEngineFrontendName, Commentf(TestErrResultFmt, testName))
	}
}

func (s *TestSuite) TestValidateManagerURL(c *C) {
	type testCase struct {
		input       string
		expectError bool
	}
	testCases := map[string]testCase{
		"empty URL is valid (disabled)": {
			input:       "",
			expectError: false,
		},
		"valid https URL": {
			input:       "https://longhorn.example.com",
			expectError: false,
		},
		"valid http URL": {
			input:       "http://longhorn.example.com",
			expectError: false,
		},
		"valid URL with custom port": {
			input:       "https://longhorn.example.com:8443",
			expectError: false,
		},
		"valid URL with default https port": {
			input:       "https://longhorn.example.com:443",
			expectError: false,
		},
		"valid URL with default http port": {
			input:       "http://longhorn.example.com:80",
			expectError: false,
		},
		"valid IPv6 URL": {
			input:       "http://[2001:db8::1]:9500",
			expectError: false,
		},
		"valid IPv6 URL without port": {
			input:       "http://[::1]",
			expectError: false,
		},
		"invalid scheme": {
			input:       "ftp://longhorn.example.com",
			expectError: true,
		},
		"missing scheme": {
			input:       "longhorn.example.com",
			expectError: true,
		},
		"URL with path": {
			input:       "https://longhorn.example.com/api",
			expectError: true,
		},
		"URL with query": {
			input:       "https://longhorn.example.com?foo=bar",
			expectError: true,
		},
		"URL with fragment": {
			input:       "https://longhorn.example.com#section",
			expectError: true,
		},
		"URL with trailing slash": {
			input:       "https://longhorn.example.com/",
			expectError: false,
		},
		"malformed URL": {
			input:       "://invalid",
			expectError: true,
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v\n", testName)

		err := ValidateManagerURL(testCase.input)
		if !testCase.expectError {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, testName, err))
		} else {
			c.Assert(err, NotNil, Commentf("Expected error for test case: %s", testName))
		}
	}
}

func (s *TestSuite) TestCPUListToHexMask(c *C) {
	type testCase struct {
		input       string
		expected    string
		expectError bool
	}
	testCases := map[string]testCase{
		"single cpu 0": {
			input:    "0",
			expected: "0x1",
		},
		"single cpu 1": {
			input:    "1",
			expected: "0x2",
		},
		"single cpu 7": {
			input:    "7",
			expected: "0x80",
		},
		"range 0-3": {
			input:    "0-3",
			expected: "0xf",
		},
		"range 1-3": {
			input:    "1-3",
			expected: "0xe",
		},
		"comma separated": {
			input:    "1,2,3",
			expected: "0xe",
		},
		"mixed range and individual": {
			input:    "1-3,5,7",
			expected: "0xae",
		},
		"parenthesized group": {
			input:    "(0-3)",
			expected: "0xf",
		},
		"multiple parenthesized groups": {
			input:    "(1-3),(5)",
			expected: "0x2e",
		},
		"high cpu numbers": {
			input:    "32,63",
			expected: "0x8000000100000000",
		},
		"cpu beyond 64": {
			input:    "64,127",
			expected: "0x80000000000000010000000000000000",
		},
		"large range 0-127": {
			input:    "0-127",
			expected: "0xffffffffffffffffffffffffffffffff",
		},
		"empty string": {
			input:       "",
			expectError: true,
		},
		"leading comma": {
			input:       ",1",
			expectError: true,
		},
		"trailing comma": {
			input:       "1,",
			expectError: true,
		},
		"empty middle entry": {
			input:       "1,,3",
			expectError: true,
		},
		"whitespace-only middle entry": {
			input:       "1,   ,3",
			expectError: true,
		},
		"invalid format": {
			input:       "abc",
			expectError: true,
		},
		"invalid range reversed": {
			input:       "5-3",
			expectError: true,
		},
		"cpu number too high": {
			input:       "1024",
			expectError: true,
		},
	}

	for testName, testCase := range testCases {
		result, err := CPUListToHexMask(testCase.input)
		if testCase.expectError {
			c.Assert(err, NotNil, Commentf("Expected error for test case: %s", testName))
		} else {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, testName, err))
			c.Assert(result, Equals, testCase.expected, Commentf(TestErrResultFmt, testName))
		}
	}
}

func (s *TestSuite) TestNormalizeCPUMask(c *C) {
	type testCase struct {
		input       string
		expected    string
		expectError bool
	}
	testCases := map[string]testCase{
		"hex mask lowercase": {
			input:    "0xff",
			expected: "0xff",
		},
		"hex mask uppercase": {
			input:    "0xFF",
			expected: "0xFF",
		},
		"hex mask single": {
			input:    "0x1",
			expected: "0x1",
		},
		"cpu list single": {
			input:    "0",
			expected: "0x1",
		},
		"cpu list range": {
			input:    "0-3",
			expected: "0xf",
		},
		"cpu list mixed": {
			input:    "1-3,5",
			expected: "0x2e",
		},
		"cpu list beyond 64": {
			input:    "64,65",
			expected: "0x30000000000000000",
		},
		"hex mask zero": {
			input:       "0x0",
			expectError: true,
		},
		"hex mask large": {
			input:    "0xffffffffffffffffffffffffffffffff",
			expected: "0xffffffffffffffffffffffffffffffff",
		},
		"hex mask exceeds max cpu": {
			input:       "0x" + strings.Repeat("f", 257), // 1028 bits, exceeds maxCPU (1023)
			expectError: true,
		},
		"empty string": {
			input:       "",
			expectError: true,
		},
		"invalid hex": {
			input:       "0xZZ",
			expectError: true,
		},
	}

	for testName, testCase := range testCases {
		result, err := NormalizeCPUMask(testCase.input)
		if testCase.expectError {
			c.Assert(err, NotNil, Commentf("Expected error for test case: %s", testName))
		} else {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, testName, err))
			c.Assert(result, Equals, testCase.expected, Commentf(TestErrResultFmt, testName))
		}
	}
}

func (s *TestSuite) TestIsHexCPUMask(c *C) {
	type testCase struct {
		input    string
		expected bool
	}
	testCases := map[string]testCase{
		"valid 0x1":      {input: "0x1", expected: true},
		"valid 0xff":     {input: "0xff", expected: true},
		"valid 0xFF":     {input: "0xFF", expected: true},
		"valid 0X1":      {input: "0X1", expected: true},
		"just 0x":        {input: "0x", expected: false},
		"no prefix":      {input: "ff", expected: false},
		"cpu list":       {input: "1-3,5", expected: false},
		"decimal number": {input: "123", expected: false},
		"empty":          {input: "", expected: false},
		"invalid hex":    {input: "0xGG", expected: false},
	}

	for testName, testCase := range testCases {
		result := IsHexCPUMask(testCase.input)
		c.Assert(result, Equals, testCase.expected, Commentf(TestErrResultFmt, testName))
	}
}

func (s *TestSuite) TestNodeMatchesTopologyRequirement(c *C) {
	node := func(zone, region string) *longhorn.Node {
		return &longhorn.Node{Status: longhorn.NodeStatus{Zone: zone, Region: region}}
	}

	// An empty requirement leaves the volume unconstrained.
	c.Assert(NodeMatchesTopologyRequirement(node("", ""), nil), Equals, true)

	zonal := []longhorn.VolumeTopologyTerm{{Zone: "zone-1", Region: "region-1"}}
	c.Assert(NodeMatchesTopologyRequirement(node("zone-1", "region-1"), zonal), Equals, true)
	c.Assert(NodeMatchesTopologyRequirement(node("zone-2", "region-1"), zonal), Equals, false)
	c.Assert(NodeMatchesTopologyRequirement(node("", ""), zonal), Equals, false)

	// A region-only term matches every zone in the region.
	regional := []longhorn.VolumeTopologyTerm{{Region: "region-1"}}
	c.Assert(NodeMatchesTopologyRequirement(node("zone-2", "region-1"), regional), Equals, true)
	c.Assert(NodeMatchesTopologyRequirement(node("zone-2", "region-2"), regional), Equals, false)

	// A node only has to satisfy one of the terms.
	c.Assert(NodeMatchesTopologyRequirement(node("zone-2", ""), []longhorn.VolumeTopologyTerm{
		{Zone: "zone-1"}, {Zone: "zone-2"},
	}), Equals, true)
}

func (s *TestSuite) TestIsTopologyZonePinned(c *C) {
	c.Assert(IsTopologyZonePinned(nil), Equals, false)

	c.Assert(IsTopologyZonePinned([]longhorn.VolumeTopologyTerm{{Zone: "zone-1"}}), Equals, true)

	c.Assert(IsTopologyZonePinned([]longhorn.VolumeTopologyTerm{
		{Zone: "zone-1"}, {Zone: "zone-1", Region: "region-1"},
	}), Equals, true)

	// A region-only term allows any zone in the region.
	c.Assert(IsTopologyZonePinned([]longhorn.VolumeTopologyTerm{{Region: "region-1"}}), Equals, false)

	// Terms naming different zones allow spreading across those zones.
	c.Assert(IsTopologyZonePinned([]longhorn.VolumeTopologyTerm{
		{Zone: "zone-1"}, {Zone: "zone-2"},
	}), Equals, false)
}

func (s *TestSuite) TestIsBDF(c *C) {
	testCases := map[string]bool{
		"0000:00:1f.0":             true,
		"0000:00:1f":               false,
		"0000:00:1f.00":            false,
		"prefix0000:00:1f.0":       false,
		"0000:00:1f.0suffix":       false,
		"/dev/disk/by-id/scsi-foo": false,
	}

	for input, expected := range testCases {
		c.Assert(IsBDF(input), Equals, expected, Commentf(TestErrResultFmt, input))
	}
}

func (s *TestSuite) TestCreateDefaultBlockDisk(c *C) {
	testCases := map[string]string{
		"bdf":        "0000:00:1f.0",
		"disk by id": "/dev/disk/by-id/scsi-36001405b8f1e2d3c4b5a697887766554",
		// Exists on the host but is not a device; the path must not be probed.
		"non-device under /dev": "/dev/fd",
	}

	for testName, dataPath := range testCases {
		diskName, disk := CreateDefaultBlockDisk(dataPath)
		c.Assert(strings.HasPrefix(diskName, DefaultDiskPrefix), Equals, true, Commentf(TestErrResultFmt, testName))
		c.Assert(disk, DeepEquals, longhorn.DiskSpec{
			Type:            longhorn.DiskTypeBlock,
			Path:            dataPath,
			DiskDriver:      longhorn.DiskDriverAuto,
			AllowScheduling: true,
			StorageReserved: 0,
			Tags:            []string{},
		}, Commentf(TestErrResultFmt, testName))

		otherName, _ := CreateDefaultBlockDisk(dataPath)
		c.Assert(otherName, Not(Equals), diskName, Commentf("disk names must be unique: %v", testName))
	}
}

func (s *TestSuite) TestCreateDisksFromAnnotationWithBlockDiskPath(c *C) {
	testCases := map[string]string{
		"bdf":        "0000:00:1f.0",
		"disk by id": "/dev/disk/by-id/scsi-36001405b8f1e2d3c4b5a697887766554",
	}

	for testName, dataPath := range testCases {
		annotation := fmt.Sprintf(`[{"path":"%s","diskType":"block","allowScheduling":true}]`, dataPath)

		disks, err := CreateDisksFromAnnotation(annotation, 30)
		c.Assert(err, IsNil, Commentf(TestErrErrorFmt, testName, err))
		c.Assert(disks, HasLen, 1, Commentf(TestErrResultFmt, testName))

		for diskName, disk := range disks {
			c.Assert(strings.HasPrefix(diskName, DefaultDiskPrefix), Equals, true, Commentf(TestErrResultFmt, testName))
			c.Assert(disk.Type, Equals, longhorn.DiskTypeBlock, Commentf(TestErrResultFmt, testName))
			c.Assert(disk.Path, Equals, dataPath, Commentf(TestErrResultFmt, testName))
			c.Assert(disk.DiskDriver, Equals, longhorn.DiskDriverAuto, Commentf(TestErrResultFmt, testName))
			c.Assert(disk.AllowScheduling, Equals, true, Commentf(TestErrResultFmt, testName))
			c.Assert(disk.StorageReserved, Equals, int64(0), Commentf(TestErrResultFmt, testName))
		}
	}
}

func (s *TestSuite) TestCreateDisksFromAnnotationRejectsLVMDisk(c *C) {
	annotation := `[{"path":"/dev/sdb;/dev/sdc","diskType":"lvm","allowScheduling":true}]`

	_, err := CreateDisksFromAnnotation(annotation, 30)
	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "lvm disk"), Equals, true)
}

func (s *TestSuite) TestIsVolumeAffectedByInstanceManagerUpgrade(c *C) {
	newVolume := func() *longhorn.Volume {
		return &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{Name: "volume"},
			Spec:       longhorn.VolumeSpec{NodeID: "node-a", EngineNodeID: "node-a"},
			Status:     longhorn.VolumeStatus{CurrentNodeID: "node-a", CurrentEngineNodeID: "node-a"},
		}
	}
	newUpgrade := func() *longhorn.InstanceManagerUpgrade {
		return &longhorn.InstanceManagerUpgrade{Spec: longhorn.InstanceManagerUpgradeSpec{NodeID: "node-a"}}
	}

	tests := []struct {
		name      string
		volume    func(*longhorn.Volume)
		replicas  map[string]*longhorn.Replica
		frontends map[string]*longhorn.EngineFrontend
		upgrade   func(*longhorn.InstanceManagerUpgrade)
		want      bool
	}{
		{
			name: "engine relocation plan",
			upgrade: func(imu *longhorn.InstanceManagerUpgrade) {
				imu.Status.Engines = map[string]longhorn.EngineRelocation{"volume": {}}
			},
			want: true,
		},
		{
			name: "migration frontend",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID = "node-b", "node-b"
				v.Spec.NodeID, v.Spec.EngineNodeID = "node-b", "node-b"
			},
			frontends: map[string]*longhorn.EngineFrontend{
				"frontend": {Spec: longhorn.EngineFrontendSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: "node-a"}}},
			},
			want: true,
		},
		{
			name: "planned detached replica",
			upgrade: func(imu *longhorn.InstanceManagerUpgrade) {
				imu.Status.PlannedDetachedReplicas = map[string][]longhorn.PlannedDetachedReplica{"volume": nil}
			},
			want: true,
		},
		{
			name: "current migration node",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID, v.Status.CurrentMigrationNodeID = "node-b", "node-b", "node-a"
				v.Spec.NodeID, v.Spec.EngineNodeID = "node-b", "node-b"
			},
			want: true,
		},
		{
			name: "running source replica",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID = "node-b", "node-b"
				v.Spec.NodeID, v.Spec.EngineNodeID = "node-b", "node-b"
			},
			replicas: map[string]*longhorn.Replica{
				"replica": {Spec: longhorn.ReplicaSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: "node-a"}}},
			},
			want: true,
		},
		{
			name: "deleted source replica",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID = "node-b", "node-b"
				v.Spec.NodeID, v.Spec.EngineNodeID = "node-b", "node-b"
			},
			replicas: map[string]*longhorn.Replica{
				"replica": {ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &metav1.Time{}}, Spec: longhorn.ReplicaSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: "node-a"}}},
			},
			want: false,
		},
		{
			name: "unrelated upgrade",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID = "node-b", "node-b"
				v.Spec.NodeID, v.Spec.EngineNodeID = "node-b", "node-b"
			},
			want: false,
		},
		{
			name: "upgrade without source node",
			volume: func(v *longhorn.Volume) {
				v.Status.CurrentNodeID, v.Status.CurrentEngineNodeID = "", ""
				v.Spec.NodeID, v.Spec.EngineNodeID = "", ""
			},
			upgrade: func(imu *longhorn.InstanceManagerUpgrade) { imu.Spec.NodeID = "" },
			want:    false,
		},
	}

	for _, tt := range tests {
		volume := newVolume()
		if tt.volume != nil {
			tt.volume(volume)
		}
		imu := newUpgrade()
		if tt.upgrade != nil {
			tt.upgrade(imu)
		}

		c.Assert(IsVolumeAffectedByInstanceManagerUpgrade(volume, tt.replicas, tt.frontends, imu), Equals, tt.want, Commentf("test case: %s", tt.name))
	}
}

func (s *TestSuite) TestValidateIobufPoolSizeSettings(c *C) {
	type testCase struct {
		name        string
		settingName SettingName
		value       string
		expectError bool
	}

	testCases := []testCase{
		{"large pool default", SettingNameDataEngineIobufLargePoolSize, fmt.Sprintf(`{"v2":"%d"}`, DefaultIobufLargePoolSize), false},
		{"large pool minimum", SettingNameDataEngineIobufLargePoolSize, fmt.Sprintf(`{"v2":"%d"}`, BuiltinIobufLargePoolSize), false},
		{"large pool between minimum and default", SettingNameDataEngineIobufLargePoolSize, `{"v2":"4096"}`, false},
		{"large pool above default", SettingNameDataEngineIobufLargePoolSize, `{"v2":"16384"}`, false},
		{"large pool below minimum", SettingNameDataEngineIobufLargePoolSize, fmt.Sprintf(`{"v2":"%d"}`, BuiltinIobufLargePoolSize-1), true},
		{"large pool single value", SettingNameDataEngineIobufLargePoolSize, "6144", false},
		{"large pool not a number", SettingNameDataEngineIobufLargePoolSize, `{"v2":"abc"}`, true},
		{"large pool unsupported data engine", SettingNameDataEngineIobufLargePoolSize, `{"v1":"6144"}`, true},
		{"small pool default", SettingNameDataEngineIobufSmallPoolSize, fmt.Sprintf(`{"v2":"%d"}`, DefaultIobufSmallPoolSize), false},
		{"small pool above default", SettingNameDataEngineIobufSmallPoolSize, `{"v2":"16384"}`, false},
		{"small pool below minimum", SettingNameDataEngineIobufSmallPoolSize, fmt.Sprintf(`{"v2":"%d"}`, BuiltinIobufSmallPoolSize-1), true},
	}

	for _, tc := range testCases {
		err := ValidateSetting(string(tc.settingName), tc.value)
		if tc.expectError {
			c.Assert(err, NotNil, Commentf(TestErrResultFmt, tc.name))
		} else {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, tc.name, err))
		}
	}
}

func (s *TestSuite) TestIobufPoolSizeSettingDefinitions(c *C) {
	type testCase struct {
		settingName     SettingName
		expectedDefault string
		expectedMin     int
	}

	testCases := map[string]testCase{
		"large pool": {
			settingName:     SettingNameDataEngineIobufLargePoolSize,
			expectedDefault: fmt.Sprintf(`{"v2":"%d"}`, DefaultIobufLargePoolSize),
			expectedMin:     BuiltinIobufLargePoolSize,
		},
		"small pool": {
			settingName:     SettingNameDataEngineIobufSmallPoolSize,
			expectedDefault: fmt.Sprintf(`{"v2":"%d"}`, DefaultIobufSmallPoolSize),
			expectedMin:     BuiltinIobufSmallPoolSize,
		},
	}

	for name, tc := range testCases {
		definition, ok := GetSettingDefinition(tc.settingName)
		c.Assert(ok, Equals, true, Commentf(TestErrResultFmt, name))
		c.Assert(definition.Default, Equals, tc.expectedDefault, Commentf(TestErrResultFmt, name))
		c.Assert(definition.ValueIntRange[ValueIntRangeMinimum], Equals, tc.expectedMin, Commentf(TestErrResultFmt, name))
		c.Assert(definition.Category, Equals, SettingCategoryDangerZone, Commentf(TestErrResultFmt, name))
		c.Assert(definition.DataEngineSpecific, Equals, true, Commentf(TestErrResultFmt, name))
		c.Assert(ValidateSetting(string(tc.settingName), definition.Default), IsNil, Commentf(TestErrResultFmt, name))
	}

	// The default must stay above the SPDK built-in default so that new pods always carry the flag.
	c.Assert(DefaultIobufLargePoolSize > BuiltinIobufLargePoolSize, Equals, true)
}

func (s *TestSuite) TestGetCNINetworkFromAnnotation(c *C) {
	annotation := CreateCniAnnotation(CniNetwork{Name: "kube-system/rwx-net-a", Interface: EndpointNetworkInterface})

	network, err := GetCNINetworkFromAnnotation(annotation, EndpointNetworkInterface)
	c.Assert(err, IsNil)
	c.Assert(network, Equals, "kube-system/rwx-net-a")

	network, err = GetCNINetworkFromAnnotation(annotation, StorageNetworkInterface)
	c.Assert(err, IsNil)
	c.Assert(network, Equals, CniNetworkNone)

	network, err = GetCNINetworkFromAnnotation("", EndpointNetworkInterface)
	c.Assert(err, IsNil)
	c.Assert(network, Equals, CniNetworkNone)

	_, err = GetCNINetworkFromAnnotation("not-json", EndpointNetworkInterface)
	c.Assert(err, NotNil)
}

func unmarshalDefaultDataPath(c *C, value string) map[longhorn.DataEngineType]string {
	paths := map[longhorn.DataEngineType]string{}
	c.Assert(json.Unmarshal([]byte(value), &paths), IsNil, Commentf("value %q is not JSON", value))
	return paths
}

func (s *TestSuite) TestIsBlockDevicePathFormat(c *C) {
	testCases := map[string]struct {
		path     string
		expected bool
	}{
		"device path":         {path: "/dev/sdb", expected: true},
		"device path by id":   {path: "/dev/disk/by-id/nvme-1", expected: true},
		"device path doubled": {path: "/dev//sdb", expected: true},
		"BDF address":         {path: "0000:00:1e.0", expected: true},
		"escapes /dev":        {path: "/dev/../mnt", expected: false},
		"directory":           {path: "/var/lib/longhorn/", expected: false},
		"relative dev":        {path: "dev/sdb", expected: false},
		"empty":               {path: "", expected: false},
	}

	for name, tc := range testCases {
		c.Assert(IsBlockDevicePathFormat(tc.path), Equals, tc.expected, Commentf(TestErrResultFmt, name))
	}
}

func (s *TestSuite) TestConvertDefaultDataPathSingleValue(c *C) {
	testCases := map[string]struct {
		value  string
		wantV1 string
		wantV2 string
	}{
		"empty keeps both paths empty":        {value: ""},
		"blank keeps both paths empty":        {value: "  "},
		"default directory":                   {value: DefaultDiskDataPathV1, wantV1: DefaultDiskDataPathV1},
		"custom directory":                    {value: "/mnt/disk", wantV1: "/mnt/disk"},
		"custom directory with spaces":        {value: " /mnt/disk ", wantV1: "/mnt/disk"},
		"device path becomes the V2 path":     {value: "/dev/sdb", wantV2: "/dev/sdb"},
		"BDF address becomes the V2 path":     {value: "0000:00:1e.0", wantV2: "0000:00:1e.0"},
		"device path with spaces is trimmed":  {value: " /dev/sdb\n", wantV2: "/dev/sdb"},
		"escaped device path is a directory":  {value: "/dev/../mnt", wantV1: "/dev/../mnt"},
		"device path by id becomes V2 path":   {value: "/dev/disk/by-id/nvme-1", wantV2: "/dev/disk/by-id/nvme-1"},
		"relative device path is a directory": {value: "dev/sdb", wantV1: "dev/sdb"},
	}

	for name, tc := range testCases {
		result, err := ConvertDefaultDataPathSingleValue(tc.value)
		c.Assert(err, IsNil, Commentf(TestErrErrorFmt, name, err))
		c.Assert(unmarshalDefaultDataPath(c, result), DeepEquals, map[longhorn.DataEngineType]string{
			longhorn.DataEngineTypeV1: tc.wantV1,
			longhorn.DataEngineTypeV2: tc.wantV2,
		}, Commentf(TestErrResultFmt, name))
	}

	// JSON values are already data-engine-specific and must be returned unchanged,
	// so re-running the conversion (upgrade retries, every mutator call) is a no-op.
	for _, value := range []string{
		`{"v1":"/mnt/disk","v2":"/dev/sdb"}`,
		`{"v1":"","v2":""}`,
		`{"v2":"/dev/sdb","v1":""}`,
	} {
		result, err := ConvertDefaultDataPathSingleValue(value)
		c.Assert(err, IsNil, Commentf(TestErrErrorFmt, value, err))
		c.Assert(result, Equals, value, Commentf(TestErrResultFmt, value))

		again, err := ConvertDefaultDataPathSingleValue(result)
		c.Assert(err, IsNil, Commentf(TestErrErrorFmt, value, err))
		c.Assert(again, Equals, value, Commentf(TestErrResultFmt, value))
	}

	//	invalid JSON format being returned with an error
	invalidJSONCases := map[string]string{
		"trailing comma":     `{"v1":"/mnt/disk","v2":"/dev/sdb",}`,
		"unclosed brace":     `{"v1":"/mnt/disk","v2":"/dev/sdb"`,
		"leading whitespace": `  {"v1":"/mnt/disk",}`,
		"unquoted key":       `{v1:"/mnt/disk"}`,
		"lone brace":         `{`,
	}
	for name, value := range invalidJSONCases {
		result, err := ConvertDefaultDataPathSingleValue(value)
		c.Assert(err, ErrorMatches, `invalid JSON value .* for default-data-path`, Commentf(TestErrErrorFmt,
			name, err))
		c.Assert(result, Equals, "", Commentf(TestErrResultFmt, name))
	}
}

func (s *TestSuite) TestPrepareSettingValue(c *C) {
	result, err := PrepareSettingValue(SettingNameDefaultDataPath, "/dev/sdb")
	c.Assert(err, IsNil)
	c.Assert(unmarshalDefaultDataPath(c, result), DeepEquals, map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1: "",
		longhorn.DataEngineTypeV2: "/dev/sdb",
	})

	replicaCounts := `{"v1":"3","v2":"2","local":"1"}`
	result, err = PrepareSettingValue(SettingNameDefaultReplicaCount, replicaCounts)
	c.Assert(err, IsNil)
	c.Assert(result, Equals, replicaCounts)

	_, err = PrepareSettingValue(SettingNameDefaultReplicaCount, "abc")
	c.Assert(err, ErrorMatches, `failed to parse default replica count "abc".*`)

	// Other settings keep the generic broadcast semantics, so their value is untouched.
	for _, name := range []SettingName{SettingNameTaintToleration, SettingNameDataEngineLogLevel} {
		result, err := PrepareSettingValue(name, "/dev/sdb")
		c.Assert(err, IsNil)
		c.Assert(result, Equals, "/dev/sdb", Commentf("setting %v", name))
	}
}

func (s *TestSuite) TestValidateDefaultDataPathSetting(c *C) {
	testCases := map[string]struct {
		value      string
		wantErrMsg string
	}{
		"definition default":          {value: SettingDefinitionDefaultDataPath.Default},
		"V1 directory and V2 device":  {value: `{"v1":"/mnt/disk","v2":"/dev/sdb"}`},
		"V1 directory and V2 BDF":     {value: `{"v1":"/mnt/disk","v2":"0000:00:1e.0"}`},
		"V2 only":                     {value: `{"v1":"","v2":"/dev/sdb"}`},
		"both empty":                  {value: `{"v1":"","v2":""}`},
		"legacy directory":            {value: "/mnt/disk"},
		"legacy device path":          {value: "/dev/sdb"},
		"legacy BDF address":          {value: "0000:00:1e.0"},
		"legacy empty value":          {value: "", wantErrMsg: "shouldn't be empty"},
		"V1 device path":              {value: `{"v1":"/dev/sdb","v2":""}`, wantErrMsg: "must be a directory"},
		"V1 BDF address":              {value: `{"v1":"0000:00:1e.0","v2":""}`, wantErrMsg: "must be a directory"},
		"V2 directory":                {value: `{"v1":"/mnt/disk","v2":"/mnt/other"}`, wantErrMsg: "must be empty or a block device"},
		"missing V2 key":              {value: `{"v1":"/mnt/disk"}`, wantErrMsg: "mismatched data engines"},
		"unsupported data engine key": {value: `{"v1":"/mnt/disk","v3":""}`, wantErrMsg: "not supported"},
		"extra data engine key":       {value: `{"v1":"/mnt/disk","v2":"","v3":""}`, wantErrMsg: "mismatched data engines"},
		"typo in JSON format":         {value: `{"v1":"/mnt/disk","v2":"/dev/sdb",}`, wantErrMsg: "invalid JSON value"},
		"disk in V1 with space":       {value: `{"v1":" /dev/sdb","v2":""}`, wantErrMsg: "must be a directory"},
		"disk in V2 with space":       {value: `{"v1":"","v2":" /dev/sdb"}`},
	}

	for name, tc := range testCases {
		err := ValidateSetting(string(SettingNameDefaultDataPath), tc.value)
		if tc.wantErrMsg == "" {
			c.Assert(err, IsNil, Commentf(TestErrErrorFmt, name, err))
			continue
		}
		c.Assert(err, NotNil, Commentf("Expected error for test case: %s", name))
		c.Assert(strings.Contains(err.Error(), tc.wantErrMsg), Equals, true,
			Commentf("test case %s: error %q does not contain %q", name, err.Error(), tc.wantErrMsg))
	}
}

func TestSplitLVMDiskPath(t *testing.T) {
	for path, want := range map[string][]string{
		"/dev/sdb":                {"/dev/sdb"},
		"/dev/sdb;/dev/sdc":       {"/dev/sdb", "/dev/sdc"},
		" /dev/sdb ; ;/dev//sdc/": {"/dev/sdb", "/dev/sdc"},
		"data-vg":                 {"data-vg"},
		"":                        nil,
	} {
		if got := SplitLVMDiskPath(path); !reflect.DeepEqual(got, want) {
			t.Errorf("SplitLVMDiskPath(%q) = %v, want %v", path, got, want)
		}
	}
}

func TestLVMDiskPathHasEmptyElement(t *testing.T) {
	for path, want := range map[string]bool{
		"/dev/sdb":           false,
		"/dev/sdb;/dev/sdc":  false,
		"/dev/sdb;":          true,
		";/dev/sdb":          true,
		"/dev/sdb; ;/dev/sd": true,
		"":                   true,
	} {
		if got := LVMDiskPathHasEmptyElement(path); got != want {
			t.Errorf("LVMDiskPathHasEmptyElement(%q) = %v, want %v", path, got, want)
		}
	}
}
