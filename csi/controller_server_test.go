package csi

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/apimachinery/pkg/runtime"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake" // nolint: staticcheck
)

const testNamespace = "longhorn-system-test"

func newTestControllerServer(t *testing.T, objs ...runtime.Object) *ControllerServer {
	t.Helper()
	return &ControllerServer{
		log:         logrus.StandardLogger().WithField("component", "test"),
		lhClient:    lhfake.NewSimpleClientset(objs...), // nolint: staticcheck
		lhNamespace: testNamespace,
	}
}

func TestControllerRequestLogsStripSecrets(t *testing.T) {
	const secret = "sentinel-csi-secret-value"

	for _, tc := range []struct {
		name string
		call func(*ControllerServer)
	}{
		{
			name: "CreateVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "DeleteVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerPublishVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerPublishVolume(context.Background(), &csi.ControllerPublishVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerUnpublishVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "CreateSnapshot",
			call: func(cs *ControllerServer) {
				_, _ = cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerExpandVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerModifyVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerModifyVolume(context.Background(), &csi.ControllerModifyVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := logrus.New()
			logger.SetOutput(&output)
			cs := &ControllerServer{
				log: logger.WithField("component", "test"),
			}

			tc.call(cs)

			logOutput := output.String()
			if strings.Contains(logOutput, secret) {
				t.Fatalf("request log contains secret value: %s", logOutput)
			}
			if !strings.Contains(logOutput, tc.name+" is called with req") {
				t.Fatalf("request log is missing method context: %s", logOutput)
			}
		})
	}
}

type disk struct {
	spec   longhorn.DiskSpec
	status longhorn.DiskStatus
}

func TestGetCapacity(t *testing.T) {
	for _, test := range []struct {
		testName                            string
		node                                *longhorn.Node
		skipNodeCreation                    bool
		skipNodeSettingCreation             bool
		skipDiskSettingCreation             bool
		skipOverProvisioningSettingCreation bool
		overProvisioningPercentage          string
		dataEngine                          string
		provisioningMode                    string
		diskSelector                        string
		nodeSelector                        string
		maximumVolumeSize                   int64
		disks                               []*disk
		err                                 error
	}{
		{
			testName:                   "Node not found",
			skipNodeCreation:           true,
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			err:                        status.Errorf(codes.NotFound, "node node-0 not found"),
		},
		{
			testName:                "Node setting not found",
			skipNodeSettingCreation: true,
			node:                    newNode("node-0", "storage", "", true, true, true, false),
			err:                     status.Errorf(codes.Internal, "failed to get setting allow-empty-node-selector-volume: settings.longhorn.io \"allow-empty-node-selector-volume\" not found"),
		},
		{
			testName:                "Disk setting not found",
			skipDiskSettingCreation: true,
			node:                    newNode("node-0", "storage", "", true, true, true, false),
			err:                     status.Errorf(codes.Internal, "failed to get setting allow-empty-disk-selector-volume: settings.longhorn.io \"allow-empty-disk-selector-volume\" not found"),
		},
		{
			testName:                            "Over-provisioning setting not found",
			skipOverProvisioningSettingCreation: true,
			node:                                newNode("node-0", "storage", "", true, true, true, false),
			err:                                 status.Errorf(codes.Internal, "failed to get setting storage-over-provisioning-percentage: settings.longhorn.io \"storage-over-provisioning-percentage\" not found"),
		},
		{
			testName:                   "Invalid over-provisioning setting value",
			overProvisioningPercentage: "xyz",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			err:                        status.Errorf(codes.Internal, "failed to get setting storage-over-provisioning-percentage: strconv.ParseInt: parsing \"xyz\": invalid syntax"),
		},
		{
			testName:                   "Unknown data engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v5",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "v1 engine with no disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "v2 engine with no disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node condition is not ready",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", false, true, true, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node condition is not schedulable",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, false, true, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Scheduling not allowed on a node",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, false, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node eviction is requested",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, true),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node tags don't match node selector",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "large,fast,linux", "", true, true, true, false),
			nodeSelector:               "fast,storage",
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Must default to v1 engine when dataEngine key is missing",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false), newDisk(2000, 100, 0, "", true, true, true, false)},
			maximumVolumeSize:          1150,
		},
		{
			testName:                   "v1 engine with two valid disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage,large,fast,linux", "", true, true, true, false),
			nodeSelector:               "fast,storage",
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          1150,
		},
		{
			testName:                   "v1 engine with two valid disks and one with mismatched engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          1150,
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false), newDisk(2000, 100, 0, "", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with two valid disks and one with mismatched engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          1650,
			disks:                      []*disk{newDisk(1950, 300, 0, "", true, true, true, false), newDisk(1500, 500, 0, "", true, true, true, false), newDisk(2000, 100, 0, "", false, true, true, false)},
		},
		{
			testName:                   "local engine with two LVM disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "local",
			maximumVolumeSize:          1650,
			disks: []*disk{
				newDiskWithType(1950, 300, 0, "", longhorn.DiskTypeLVM, true, true, false),
				newDiskWithType(1500, 500, 0, "", longhorn.DiskTypeLVM, true, true, false),
				newDisk(2000, 100, 0, "", false, true, true, false),
			},
		},
		{
			testName:                   "local engine without a storage class provisioning mode defaults to thick and caps over-provisioning at 100%",
			overProvisioningPercentage: "200",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "local",
			maximumVolumeSize:          1650,
			disks: []*disk{
				newDiskWithType(1950, 300, 0, "", longhorn.DiskTypeLVM, true, true, false),
				newDiskWithType(1500, 500, 0, "", longhorn.DiskTypeLVM, true, true, false),
			},
		},
		{
			testName:                   "local engine in thin mode applies over-provisioning",
			overProvisioningPercentage: "200",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "local",
			provisioningMode:           string(longhorn.ProvisioningModeThin),
			maximumVolumeSize:          3300,
			disks: []*disk{
				thinDisk(newDiskWithType(1950, 300, 0, "", longhorn.DiskTypeLVM, true, true, false)),
				thinDisk(newDiskWithType(1500, 500, 0, "", longhorn.DiskTypeLVM, true, true, false)),
			},
		},
		{
			testName:                   "local engine thin storage class skips thick disks",
			overProvisioningPercentage: "200",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "local",
			provisioningMode:           string(longhorn.ProvisioningModeThin),
			maximumVolumeSize:          3300,
			disks: []*disk{
				thinDisk(newDiskWithType(1950, 300, 0, "", longhorn.DiskTypeLVM, true, true, false)),
				newDiskWithType(1500, 500, 0, "", longhorn.DiskTypeLVM, true, true, false),
			},
		},
		{
			testName:                   "v2 engine with one valid disk and two with unmatched tags",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			diskSelector:               "ssd,fast",
			maximumVolumeSize:          1000,
			disks:                      []*disk{newDisk(1100, 100, 0, "fast,nvmf,ssd,hot", true, true, true, false), newDisk(2500, 500, 0, "ssd,slow,green", true, true, true, false), newDisk(2000, 100, 0, "hdd,fast", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one with unhealthy condition",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, false, true, false), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one with scheduling disabled",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, true, false, false), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one marked for eviction",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, true, true, true), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with over-provisioning set to 200",
			overProvisioningPercentage: "200",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          1700,
			disks:                      []*disk{newDisk(1100, 100, 300, "ssd", true, true, true, false), newDisk(500, 100, 100, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v1 engine with over-provisioning set to 400",
			overProvisioningPercentage: "400",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          1500,
			disks:                      []*disk{newDisk(900, 400, 600, "ssd", false, true, true, false), newDisk(1500, 500, 2500, "hdd", false, true, true, false)},
		},
		{
			testName:                   "Capacity floors at 0 when scheduled exceeds over-provisioning limit",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          0,
			disks:                      []*disk{newDisk(1000, 100, 1000, "", false, true, true, false)},
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			var objs []runtime.Object
			if !test.skipNodeCreation {
				addDisksToNode(test.node, test.disks)
				objs = append(objs, test.node)
			}
			if !test.skipNodeSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameAllowEmptyNodeSelectorVolume), "true"))
			}
			if !test.skipDiskSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameAllowEmptyDiskSelectorVolume), "true"))
			}
			if !test.skipOverProvisioningSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameStorageOverProvisioningPercentage), test.overProvisioningPercentage))
			}
			cs := newTestControllerServer(t, objs...)

			req := &csi.GetCapacityRequest{
				AccessibleTopology: &csi.Topology{
					Segments: map[string]string{
						corev1.LabelHostname: test.node.Name,
					},
				},
				Parameters: map[string]string{},
			}
			if test.dataEngine != "" {
				req.Parameters["dataEngine"] = test.dataEngine
			}
			if test.provisioningMode != "" {
				req.Parameters["provisioningMode"] = test.provisioningMode
			}
			req.Parameters["diskSelector"] = test.diskSelector
			req.Parameters["nodeSelector"] = test.nodeSelector
			res, err := cs.GetCapacity(context.TODO(), req)

			expectedStatus := status.Convert(test.err)
			actualStatus := status.Convert(err)
			if expectedStatus.Code() != actualStatus.Code() {
				t.Errorf("expected error code: %v, but got: %v", expectedStatus.Code(), actualStatus.Code())
			} else if expectedStatus.Message() != actualStatus.Message() {
				t.Errorf("expected error message: '%s', but got: '%s'", expectedStatus.Message(), actualStatus.Message())
			}
			if res != nil && res.MaximumVolumeSize.Value != test.maximumVolumeSize {
				t.Errorf("expected maximum volume size: %d, but got: %d", test.maximumVolumeSize, res.MaximumVolumeSize.Value)
			}
		})
	}
}

func TestIsBackupTargetUnavailableForBackup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		backupTarget *longhornclient.BackupTarget
		expected     bool
	}{
		{
			name:     "nil target",
			expected: true,
		},
		{
			name: "empty url",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "",
				Available:       true,
			},
			expected: true,
		},
		{
			name: "unavailable target",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "s3://backupbucket@us-east-1/backupstore",
				Available:       false,
			},
			expected: true,
		},
		{
			name: "configured available target",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "s3://backupbucket@us-east-1/backupstore",
				Available:       true,
			},
			expected: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := isBackupTargetUnavailableForBackup(tc.backupTarget)
			if actual != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, actual)
			}
		})
	}
}

func TestGetCapacityPerZone(t *testing.T) {
	// Zone A: 3 nodes, 2 disks each
	//   node-a0: disk0(max=2000, reserved=200, scheduled=0) + disk1(max=1000, reserved=100, scheduled=0)
	//   node-a1: disk0(max=3000, reserved=300, scheduled=500) + disk1(max=1500, reserved=150, scheduled=0)
	//   node-a2: disk0(max=1800, reserved=100, scheduled=200) + disk1(max=2200, reserved=200, scheduled=100)
	//
	// Zone B: 3 nodes, 2 disks each
	//   node-b0: disk0(max=5000, reserved=500, scheduled=1000) + disk1(max=3000, reserved=300, scheduled=0)
	//   node-b1: disk0(max=1000, reserved=100, scheduled=0) + disk1(max=800, reserved=100, scheduled=0)
	//   node-b2: disk0(max=4000, reserved=400, scheduled=2000) + disk1(max=2000, reserved=200, scheduled=500)

	zoneANodes := []*longhorn.Node{
		newNode("node-a0", "", "zone-a", true, true, true, false),
		newNode("node-a1", "", "zone-a", true, true, true, false),
		newNode("node-a2", "", "zone-a", true, true, true, false),
	}
	zoneADisks := [][]*disk{
		{newDisk(2000, 200, 0, "", false, true, true, false), newDisk(1000, 100, 0, "", false, true, true, false)},
		{newDisk(3000, 300, 500, "", false, true, true, false), newDisk(1500, 150, 0, "", false, true, true, false)},
		{newDisk(1800, 100, 200, "", false, true, true, false), newDisk(2200, 200, 100, "", false, true, true, false)},
	}

	zoneBNodes := []*longhorn.Node{
		newNode("node-b0", "", "zone-b", true, true, true, false),
		newNode("node-b1", "", "zone-b", true, true, true, false),
		newNode("node-b2", "", "zone-b", true, true, true, false),
	}
	zoneBDisks := [][]*disk{
		{newDisk(5000, 500, 1000, "", false, true, true, false), newDisk(3000, 300, 0, "", false, true, true, false)},
		{newDisk(1000, 100, 0, "", false, true, true, false), newDisk(800, 100, 0, "", false, true, true, false)},
		{newDisk(4000, 400, 2000, "", false, true, true, false), newDisk(2000, 200, 500, "", false, true, true, false)},
	}

	// Per-node available capacity (over-provisioning=100%):
	//   schedulable per disk = (max - reserved) * 100/100 - scheduled
	//
	// Zone A:
	//   node-a0: (2000-200)-0=1800, (1000-100)-0=900     → available=2700, maxVol=1800
	//   node-a1: (3000-300)-500=2200, (1500-150)-0=1350   → available=3550, maxVol=2200
	//   node-a2: (1800-100)-200=1500, (2200-200)-100=1900 → available=3400, maxVol=1900
	//   Zone total: available=9650, maxVol=max(1800,2200,1900)=2200
	//
	// Zone B:
	//   node-b0: (5000-500)-1000=3500, (3000-300)-0=2700   → available=6200, maxVol=3500
	//   node-b1: (1000-100)-0=900, (800-100)-0=700         → available=1600, maxVol=900
	//   node-b2: (4000-400)-2000=1600, (2000-200)-500=1300 → available=2900, maxVol=1600
	//   Zone total: available=10700, maxVol=max(3500,900,1600)=3500

	allNodes := append(zoneANodes, zoneBNodes...)
	allDisks := append(zoneADisks, zoneBDisks...)
	var objs []runtime.Object
	for i, node := range allNodes {
		addDisksToNode(node, allDisks[i])
		objs = append(objs, node)
	}
	objs = append(objs,
		newSetting(string(types.SettingNameAllowEmptyNodeSelectorVolume), "true"),
		newSetting(string(types.SettingNameAllowEmptyDiskSelectorVolume), "true"),
		newSetting(string(types.SettingNameStorageOverProvisioningPercentage), "100"),
	)
	cs := newTestControllerServer(t, objs...)

	for _, tc := range []struct {
		zone              string
		expectedAvailable int64
		expectedMaxVol    int64
	}{
		{zone: "zone-a", expectedAvailable: 9650, expectedMaxVol: 2200},
		{zone: "zone-b", expectedAvailable: 10700, expectedMaxVol: 3500},
	} {
		t.Run(tc.zone, func(t *testing.T) {
			req := &csi.GetCapacityRequest{
				AccessibleTopology: &csi.Topology{
					Segments: map[string]string{
						corev1.LabelTopologyZone: tc.zone,
					},
				},
				Parameters: map[string]string{
					"storageCapacityMode": "zone",
				},
			}
			res, err := cs.GetCapacity(context.TODO(), req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.AvailableCapacity != tc.expectedAvailable {
				t.Errorf("expected available capacity %d, got %d", tc.expectedAvailable, res.AvailableCapacity)
			}
			if res.MaximumVolumeSize.Value != tc.expectedMaxVol {
				t.Errorf("expected maximum volume size %d, got %d", tc.expectedMaxVol, res.MaximumVolumeSize.Value)
			}
		})
	}
}

func newDisk(storageMaximum, storageReserved, storageScheduled int64, tags string, isBlockType, isCondOk, allowScheduling, evictionRequested bool) *disk {
	diskType := longhorn.DiskTypeFilesystem
	if isBlockType {
		diskType = longhorn.DiskTypeBlock
	}
	return newDiskWithType(storageMaximum, storageReserved, storageScheduled, tags, diskType, isCondOk, allowScheduling, evictionRequested)
}

// thinDisk marks a fixture disk as thin provisioned.
func thinDisk(d *disk) *disk {
	d.spec.ProvisioningMode = longhorn.ProvisioningModeThin
	return d
}

func newDiskWithType(storageMaximum, storageReserved, storageScheduled int64, tags string, diskType longhorn.DiskType, isCondOk, allowScheduling, evictionRequested bool) *disk {
	// The node mutating webhook stamps only lvm disks, thick by default; the
	// other disk types carry no provisioning mode.
	var provisioningMode longhorn.ProvisioningMode
	if diskType == longhorn.DiskTypeLVM {
		provisioningMode = longhorn.ProvisioningModeThick
	}
	disk := &disk{
		spec: longhorn.DiskSpec{
			Type:              diskType,
			StorageReserved:   storageReserved,
			Tags:              strings.Split(tags, ","),
			AllowScheduling:   allowScheduling,
			EvictionRequested: evictionRequested,
			ProvisioningMode:  provisioningMode,
		},
		status: longhorn.DiskStatus{
			StorageMaximum:   storageMaximum,
			StorageScheduled: storageScheduled,
			Type:             diskType,
		},
	}
	if isCondOk {
		disk.status.Conditions = []longhorn.Condition{{Type: longhorn.DiskConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue}}
	}
	return disk
}

func newNode(name, tags, zone string, isCondReady, isCondSchedulable, allowScheduling, evictionRequested bool) *longhorn.Node {
	node := &longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
		},
		Spec: longhorn.NodeSpec{
			Disks:             map[string]longhorn.DiskSpec{},
			Tags:              strings.Split(tags, ","),
			AllowScheduling:   allowScheduling,
			EvictionRequested: evictionRequested,
		},
		Status: longhorn.NodeStatus{
			DiskStatus: map[string]*longhorn.DiskStatus{},
			Zone:       zone,
		},
	}
	if isCondReady {
		node.Status.Conditions = append(node.Status.Conditions, longhorn.Condition{Type: longhorn.NodeConditionTypeReady, Status: longhorn.ConditionStatusTrue})
	}
	if isCondSchedulable {
		node.Status.Conditions = append(node.Status.Conditions, longhorn.Condition{Type: longhorn.NodeConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue})
	}
	return node
}

func addDisksToNode(node *longhorn.Node, disks []*disk) {
	for i, disk := range disks {
		name := fmt.Sprintf("disk-%d", i)
		node.Spec.Disks[name] = disk.spec
		node.Status.DiskStatus[name] = &disk.status
	}
}

func newSetting(name, value string) *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
		},
		Value: value,
	}
}

func TestGetAccessibleTopologyFromRequirements(t *testing.T) {

	for _, test := range []struct {
		testName            string
		allowedTopologyKeys string
		skipSettingCreation bool
		accessibilityReqs   *csi.TopologyRequirement
		expectedTopology    []*csi.Topology
	}{
		{
			testName:          "Nil accessibility requirements",
			accessibilityReqs: nil,
			expectedTopology:  nil,
		},
		{
			testName:            "Empty setting filters all keys",
			allowedTopologyKeys: "",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Filter to zone only",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "Filter to zone and region",
			allowedTopologyKeys: "topology.kubernetes.io/zone,topology.kubernetes.io/region",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "No matching keys results in nil",
			allowedTopologyKeys: "nonexistent.key/something",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname": "node1",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Setting CR not found - filters all keys",
			skipSettingCreation: true,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Requisite topology used when no Preferred",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "Whitespace in setting value is trimmed",
			allowedTopologyKeys: " topology.kubernetes.io/zone , topology.kubernetes.io/region ",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "Multiple topology entries filtered independently",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
		{
			testName:            "Duplicate topology entries with multiple allowed keys are deduplicated",
			allowedTopologyKeys: "topology.kubernetes.io/zone,topology.kubernetes.io/region",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node2",
						"topology.kubernetes.io/zone":   "us-east-1b",
						"topology.kubernetes.io/region": "us-east-1",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node3",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1b",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "Duplicate topology entries after filtering are deduplicated",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node3",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			var objs []runtime.Object
			if !test.skipSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameCSIAllowedTopologyKeys), test.allowedTopologyKeys))
			}
			cs := newTestControllerServer(t, objs...)

			result := cs.getAccessibleTopologyFromRequirements(context.TODO(), test.accessibilityReqs, false)

			if len(result) != len(test.expectedTopology) {
				t.Fatalf("expected %d topology entries, got %d", len(test.expectedTopology), len(result))
			}
			for i, expected := range test.expectedTopology {
				if len(expected.Segments) != len(result[i].Segments) {
					t.Errorf("topology[%d] segments count mismatch: expected %v, got %v", i, expected.Segments, result[i].Segments)
					continue
				}
				for key, expectedVal := range expected.Segments {
					if gotVal, ok := result[i].Segments[key]; !ok || gotVal != expectedVal {
						t.Errorf("topology[%d] segment %q: expected %q, got %q (exists=%v)", i, key, expectedVal, gotVal, ok)
					}
				}
			}
		})
	}
}

func TestGetAccessibleTopologyStrictTopology(t *testing.T) {

	for _, test := range []struct {
		testName            string
		allowedTopologyKeys string
		strictTopology      bool
		accessibilityReqs   *csi.TopologyRequirement
		expectedTopology    []*csi.Topology
	}{
		{
			testName:            "strictTopology pins to first Preferred element",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node3",
						"topology.kubernetes.io/zone": "us-east-1c",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "strictTopology disabled returns all elements",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      false,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
		{
			testName:            "strictTopology with Requisite only pins to first element",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "strictTopology with nil requirements",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs:   nil,
			expectedTopology:    nil,
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			cs := newTestControllerServer(t, newSetting(string(types.SettingNameCSIAllowedTopologyKeys), test.allowedTopologyKeys))

			result := cs.getAccessibleTopologyFromRequirements(context.TODO(), test.accessibilityReqs, test.strictTopology)

			if len(result) != len(test.expectedTopology) {
				t.Fatalf("expected %d topology entries, got %d", len(test.expectedTopology), len(result))
			}
			for i, expected := range test.expectedTopology {
				if len(expected.Segments) != len(result[i].Segments) {
					t.Errorf("topology[%d] segments count mismatch: expected %v, got %v", i, expected.Segments, result[i].Segments)
					continue
				}
				for key, expectedVal := range expected.Segments {
					if gotVal, ok := result[i].Segments[key]; !ok || gotVal != expectedVal {
						t.Errorf("topology[%d] segment %q: expected %q, got %q (exists=%v)", i, key, expectedVal, gotVal, ok)
					}
				}
			}
		})
	}
}

func TestCheckVolumeTopologyParameters(t *testing.T) {
	invalid := map[string]string{"volumeTopology": "zonal", "replicaZoneSoftAntiAffinity": "disabled"}
	if err := checkVolumeTopologyParameters(invalid); err == nil {
		t.Errorf("expected error for parameters %v", invalid)
	}

	for _, params := range []map[string]string{
		{},
		{"volumeTopology": "zonal"},
		{"volumeTopology": "zonal", "replicaZoneSoftAntiAffinity": "enabled"},
		{"volumeTopology": "regional", "replicaZoneSoftAntiAffinity": "disabled"},
		{"volumeTopology": "any", "replicaZoneSoftAntiAffinity": "disabled"},
		{"replicaZoneSoftAntiAffinity": "disabled"},
	} {
		if err := checkVolumeTopologyParameters(params); err != nil {
			t.Errorf("unexpected error for parameters %v: %v", params, err)
		}
	}
}

func TestVolumeTopologyTerms(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey
	topology := []*csi.Topology{
		{Segments: map[string]string{zoneKey: "zone-a", regionKey: "region-1"}},
		{Segments: map[string]string{zoneKey: "zone-b", regionKey: "region-1"}},
		{Segments: map[string]string{"kubernetes.io/hostname": "node-1"}},
	}

	tests := []struct {
		name           string
		volumeTopology string
		topology       []*csi.Topology
		expectedTerms  []longhornclient.VolumeTopologyTerm
		expectError    bool
	}{
		{
			name:           "default (empty) stores nothing",
			volumeTopology: "",
			topology:       topology,
			expectedTerms:  nil,
		},
		{
			name:           "any stores nothing",
			volumeTopology: "any",
			topology:       topology,
			expectedTerms:  nil,
		},
		{
			name:           "zonal resolves the first entry's zone",
			volumeTopology: "zonal",
			topology:       topology,
			expectedTerms: []longhornclient.VolumeTopologyTerm{
				{Zone: "zone-a", Region: "region-1"},
			},
		},
		{
			name:           "regional resolves the first entry's region",
			volumeTopology: "regional",
			topology:       topology,
			expectedTerms: []longhornclient.VolumeTopologyTerm{
				{Region: "region-1"},
			},
		},
		{
			name:           "zonal with no topology stores nothing",
			volumeTopology: "zonal",
			topology:       nil,
			expectedTerms:  nil,
		},
		{
			name:           "zonal with no failure-domain labels stores nothing",
			volumeTopology: "zonal",
			topology:       []*csi.Topology{{Segments: map[string]string{"kubernetes.io/hostname": "node-1"}}},
			expectedTerms:  nil,
		},
		{
			// Without a zone, storing the region would silently turn a zonal
			// volume into a regional one; it must degenerate instead.
			name:           "zonal with a region but no zone stores nothing",
			volumeTopology: "zonal",
			topology:       []*csi.Topology{{Segments: map[string]string{regionKey: "region-1"}}},
			expectedTerms:  nil,
		},
		{
			name:           "regional with a zone but no region stores nothing",
			volumeTopology: "regional",
			topology:       []*csi.Topology{{Segments: map[string]string{zoneKey: "zone-a"}}},
			expectedTerms:  nil,
		},
		{
			name:           "invalid value is rejected",
			volumeTopology: "cross-zone",
			topology:       topology,
			expectError:    true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			terms, err := volumeTopologyTerms(test.topology, test.volumeTopology)
			if test.expectError {
				if err == nil {
					t.Errorf("expected error, got terms %+v", terms)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(terms) != len(test.expectedTerms) {
				t.Fatalf("terms count mismatch: expected %+v, got %+v", test.expectedTerms, terms)
			}
			for i, expected := range test.expectedTerms {
				if terms[i].Zone != expected.Zone || terms[i].Region != expected.Region {
					t.Errorf("terms[%d]: expected %+v, got %+v", i, expected, terms[i])
				}
			}
		})
	}
}

func TestTermsToCSITopology(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey

	topologies := termsToCSITopology([]longhornclient.VolumeTopologyTerm{{Zone: "zone-a", Region: "region-1"}})
	if len(topologies) != 1 {
		t.Fatalf("expected 1 topology entry, got %+v", topologies)
	}
	if topologies[0].Segments[zoneKey] != "zone-a" || topologies[0].Segments[regionKey] != "region-1" {
		t.Errorf("unexpected segments: %+v", topologies[0].Segments)
	}

	topologies = termsToCSITopology([]longhornclient.VolumeTopologyTerm{{Region: "region-1"}})
	if len(topologies) != 1 || len(topologies[0].Segments) != 1 || topologies[0].Segments[regionKey] != "region-1" {
		t.Errorf("expected region-only entry, got %+v", topologies)
	}

	if topologies = termsToCSITopology(nil); len(topologies) != 0 {
		t.Errorf("expected no entries for nil terms, got %+v", topologies)
	}
}

func TestPinToDomain(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey
	hostnameKey := corev1.LabelHostname
	customKey := "node-role.kubernetes.io/storage"
	rackKey := "example.com/rack"

	testCases := map[string]struct {
		topology []*csi.Topology
		terms    []longhornclient.VolumeTopologyTerm
		expected []map[string]string
	}{
		"zonal keeps the allowed custom key": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a"}},
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-b"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}},
			expected: []map[string]string{{customKey: "true", zoneKey: "zone-a"}},
		},
		"zonal drops the hostname": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a", regionKey: "region-1", hostnameKey: "node-1"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-a", Region: "region-1"}},
			expected: []map[string]string{{customKey: "true", zoneKey: "zone-a", regionKey: "region-1"}},
		},
		"regional drops the zone and the hostname": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a", regionKey: "region-1", hostnameKey: "node-1"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Region: "region-1"}},
			expected: []map[string]string{{customKey: "true", regionKey: "region-1"}},
		},
		"zonal keeps every custom value inside the domain": {
			topology: []*csi.Topology{
				{Segments: map[string]string{rackKey: "rack-a", zoneKey: "zone-a"}},
				{Segments: map[string]string{rackKey: "rack-b", zoneKey: "zone-a"}},
				{Segments: map[string]string{rackKey: "rack-c", zoneKey: "zone-b"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}},
			expected: []map[string]string{{rackKey: "rack-a", zoneKey: "zone-a"}, {rackKey: "rack-b", zoneKey: "zone-a"}},
		},
		"entries that differ only in narrower keys collapse into one": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a", regionKey: "region-1", hostnameKey: "node-1"}},
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-b", regionKey: "region-1", hostnameKey: "node-2"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Region: "region-1"}},
			expected: []map[string]string{{customKey: "true", regionKey: "region-1"}},
		},
		"retry finds the stored domain past the first entry": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a"}},
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-b"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-b"}},
			expected: []map[string]string{{customKey: "true", zoneKey: "zone-b"}},
		},
		"no entry inside the domain falls back to the domain keys": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-b"}},
			expected: []map[string]string{{zoneKey: "zone-b"}},
		},
		"multiple terms are returned as they are": {
			topology: []*csi.Topology{
				{Segments: map[string]string{customKey: "true", zoneKey: "zone-a"}},
			},
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}, {Zone: "zone-b"}},
			expected: []map[string]string{{zoneKey: "zone-a"}, {zoneKey: "zone-b"}},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var segments []map[string]string
			for _, topology := range pinToDomain(tc.topology, tc.terms) {
				segments = append(segments, topology.Segments)
			}
			if !reflect.DeepEqual(segments, tc.expected) {
				t.Errorf("expected segments %+v, got %+v", tc.expected, segments)
			}
		})
	}
}

func TestPinExistingToDomain(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	hostnameKey := corev1.LabelHostname
	rackKey := "example.com/rack"

	// The selected node comes first, as in a delayed-binding request.
	request := []*csi.Topology{
		{Segments: map[string]string{rackKey: "rack-a", zoneKey: "zone-a", hostnameKey: "node-1"}},
		{Segments: map[string]string{rackKey: "rack-b", zoneKey: "zone-a", hostnameKey: "node-2"}},
		{Segments: map[string]string{rackKey: "rack-c", zoneKey: "zone-b", hostnameKey: "node-3"}},
	}

	testCases := map[string]struct {
		topology       []*csi.Topology
		terms          []longhornclient.VolumeTopologyTerm
		strictTopology bool
		expected       []map[string]string
	}{
		"strictTopology keeps only the first entry inside the domain": {
			topology:       request,
			terms:          []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}},
			strictTopology: true,
			expected:       []map[string]string{{rackKey: "rack-a", zoneKey: "zone-a"}},
		},
		"strictTopology finds the first entry inside the domain past the first entry": {
			topology:       request,
			terms:          []longhornclient.VolumeTopologyTerm{{Zone: "zone-b"}},
			strictTopology: true,
			expected:       []map[string]string{{rackKey: "rack-c", zoneKey: "zone-b"}},
		},
		"without strictTopology every entry inside the domain is kept": {
			topology: request,
			terms:    []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}},
			expected: []map[string]string{{rackKey: "rack-a", zoneKey: "zone-a"}, {rackKey: "rack-b", zoneKey: "zone-a"}},
		},
		"strictTopology falls back to the domain keys": {
			topology:       request,
			terms:          []longhornclient.VolumeTopologyTerm{{Zone: "zone-c"}},
			strictTopology: true,
			expected:       []map[string]string{{zoneKey: "zone-c"}},
		},
		"strictTopology keeps multiple terms as they are": {
			topology:       request,
			terms:          []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}, {Zone: "zone-b"}},
			strictTopology: true,
			expected:       []map[string]string{{zoneKey: "zone-a"}, {zoneKey: "zone-b"}},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var segments []map[string]string
			for _, topology := range pinExistingToDomain(tc.topology, tc.terms, tc.strictTopology) {
				segments = append(segments, topology.Segments)
			}
			if !reflect.DeepEqual(segments, tc.expected) {
				t.Errorf("expected segments %+v, got %+v", tc.expected, segments)
			}
		})
	}

	t.Run("strictTopology retry matches the first call", func(t *testing.T) {
		terms := []longhornclient.VolumeTopologyTerm{{Zone: "zone-a"}}
		// The first call pins the request that strictTopology cut to its first entry.
		created := pinToDomain(request[:1], terms)
		retried := pinExistingToDomain(request, terms, true)
		if !reflect.DeepEqual(created, retried) {
			t.Errorf("expected the retry to return %+v, got %+v", created, retried)
		}
	})
}

func TestRequirementsHaveTopologyKey(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey
	hostnameKey := corev1.LabelHostname

	testCases := map[string]struct {
		reqs     *csi.TopologyRequirement
		key      string
		expected bool
	}{
		"no requirement": {
			reqs: nil, key: zoneKey, expected: false,
		},
		"key in preferred": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{hostnameKey: "node-1", zoneKey: "zone-a"}}},
			},
			key: zoneKey, expected: true,
		},
		"key only in requisite": {
			reqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{{Segments: map[string]string{zoneKey: "zone-a"}}},
			},
			key: zoneKey, expected: true,
		},
		"key in a later entry": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{hostnameKey: "node-1"}},
					{Segments: map[string]string{zoneKey: "zone-b"}},
				},
			},
			key: zoneKey, expected: true,
		},
		"nodes report no region": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{hostnameKey: "node-1", zoneKey: "zone-a"}}},
			},
			key: regionKey, expected: false,
		},
		"empty value does not count": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{zoneKey: ""}}},
			},
			key: zoneKey, expected: false,
		},
	}

	for name, tc := range testCases {
		if got := requirementsHaveTopologyKey(tc.reqs, tc.key); got != tc.expected {
			t.Errorf("case %q: requirementsHaveTopologyKey() = %v, expected %v", name, got, tc.expected)
		}
	}
}

func TestVolumeStatePollInterval(t *testing.T) {
	testCases := map[string]struct {
		elapsed  time.Duration
		expected time.Duration
	}{
		"first check":          {elapsed: 0, expected: tickAttachDetachFast},
		"within the first 5 s": {elapsed: 4500 * time.Millisecond, expected: tickAttachDetachFast},
		"at 5 s":               {elapsed: durationAttachDetachFast, expected: tickAttachDetach},
		"long-running wait":    {elapsed: time.Minute, expected: tickAttachDetach},
	}

	for name, tc := range testCases {
		if got := volumeStatePollInterval(tc.elapsed); got != tc.expected {
			t.Errorf("case %q: volumeStatePollInterval(%v) = %v, expected %v", name, tc.elapsed, got, tc.expected)
		}
	}

	// replay the schedule of waitForVolumeState: no check right away, every 500 ms up to 5 s, every 2 s after that
	expected := []time.Duration{}
	for elapsed := 500 * time.Millisecond; elapsed <= 5*time.Second; elapsed += 500 * time.Millisecond {
		expected = append(expected, elapsed)
	}
	expected = append(expected, 7*time.Second, 9*time.Second)
	var checks []time.Duration
	for elapsed := volumeStatePollInterval(0); elapsed <= 9*time.Second && len(checks) <= len(expected); elapsed += volumeStatePollInterval(elapsed) {
		checks = append(checks, elapsed)
	}
	if fmt.Sprint(checks) != fmt.Sprint(expected) {
		t.Errorf("checks at %v, expected %v", checks, expected)
	}
}
