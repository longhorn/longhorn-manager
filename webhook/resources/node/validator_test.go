package node

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
	managerutil "github.com/longhorn/longhorn-manager/util"
)

const (
	nodeValidatorTestName      = "lost-node"
	nodeValidatorTestNamespace = "longhorn-system"
)

func TestValidateNodeDiskPaths(t *testing.T) {
	testCases := []struct {
		name          string
		disks         map[string]longhorn.DiskSpec
		errorMessages []string
	}{
		{
			name: "duplicate paths",
			disks: map[string]longhorn.DiskSpec{
				"disk-1": {Path: "/fake/path/disk1"},
				"disk-2": {Path: "/fake/path/disk1"},
			},
			errorMessages: []string{"duplicate disk paths", "node1", "disk-1", "disk-2", "/fake/path/disk1"},
		},
		{
			name: "unique paths",
			disks: map[string]longhorn.DiskSpec{
				"disk-1": {Path: "/fake/path/disk1"},
				"disk-2": {Path: "/fake/path/disk2"},
			},
		},
		{
			name: "normalized duplicate paths",
			disks: map[string]longhorn.DiskSpec{
				"disk-1": {Path: "/fake/path/disk1"},
				"disk-2": {Path: "/fake/path/../path/disk1"},
			},
			errorMessages: []string{"duplicate disk paths", "node1", "/fake/path/disk1"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNodeDiskPaths("node1", tc.disks)
			if len(tc.errorMessages) == 0 {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			for _, message := range tc.errorMessages {
				assert.Contains(t, err.Error(), message)
			}
		})
	}
}

func TestValidateLVMDiskDevices(t *testing.T) {
	testCases := []struct {
		name          string
		disks         map[string]longhorn.DiskSpec
		errorMessages []string
	}{
		{
			name: "distinct devices across disk types",
			disks: map[string]longhorn.DiskSpec{
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/loop4"},
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/loop7;/dev/loop6"},
			},
		},
		{
			name: "device listed by two lvm disks",
			disks: map[string]longhorn.DiskSpec{
				"disk-lvm-1": {Type: longhorn.DiskTypeLVM, Path: "/dev/loop5"},
				"disk-lvm-2": {Type: longhorn.DiskTypeLVM, Path: "/dev/loop7;/dev/loop5"},
			},
			errorMessages: []string{"belongs to one volume group", "/dev/loop5", "disk-lvm-1", "disk-lvm-2"},
		},
		{
			name: "device that is a block disk's path",
			disks: map[string]longhorn.DiskSpec{
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/loop5"},
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/loop7;/dev/loop5"},
			},
			errorMessages: []string{"already the path of block disk disk-block", "/dev/loop5", "disk-lvm"},
		},
		{
			name: "device that is a filesystem disk's path",
			disks: map[string]longhorn.DiskSpec{
				"disk-fs":  {Type: longhorn.DiskTypeFilesystem, Path: "/var/lib/longhorn"},
				"disk-lvm": {Type: longhorn.DiskTypeLVM, Path: "/var/lib/longhorn"},
			},
			errorMessages: []string{"already the path of filesystem disk disk-fs"},
		},
		{
			name: "normalized device matching a block disk's path",
			disks: map[string]longhorn.DiskSpec{
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/loop5"},
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/../dev/loop5"},
			},
			errorMessages: []string{"already the path of block disk disk-block"},
		},
		{
			name: "trailing separator leaves an empty device",
			disks: map[string]longhorn.DiskSpec{
				"disk-lvm": {Type: longhorn.DiskTypeLVM, Path: "/dev/loop9;"},
			},
			errorMessages: []string{"empty device", "/dev/loop9;"},
		},
		{
			name: "path with no device at all",
			disks: map[string]longhorn.DiskSpec{
				"disk-lvm": {Type: longhorn.DiskTypeLVM, Path: ";"},
			},
			errorMessages: []string{"lists no block device"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateLVMDiskDevices(tc.disks)
			if len(tc.errorMessages) == 0 {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			for _, message := range tc.errorMessages {
				assert.Contains(t, err.Error(), message)
			}
		})
	}
}

func TestFilepathCleanWithBDF(t *testing.T) {
	input := "00:1f.3"
	cleaned := filepath.Clean(input)
	assert.Equal(t, "00:1f.3", cleaned, "filepath.Clean should not alter BDF paths")
}

func TestNodeValidatorUpdateLostKubernetesNode(t *testing.T) {
	testCases := []struct {
		name             string
		kubeNodeExists   bool
		disksSynced      bool
		localDataEngine  bool
		mutate           func(*longhorn.Node, *longhorn.Node)
		expectedErrorMsg string
	}{
		{
			name: "deleted node with unsynchronized disks allows scheduling disable",
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.AllowScheduling = false
			},
		},
		{
			name:        "deleted node with synchronized disks allows scheduling disable",
			disksSynced: true,
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.AllowScheduling = false
			},
		},
		{
			name: "deleted node with unsynchronized disks rejects disk change",
			mutate: func(_, newNode *longhorn.Node) {
				disk := newNode.Spec.Disks["disk-1"]
				disk.AllowScheduling = false
				newNode.Spec.Disks["disk-1"] = disk
			},
			expectedErrorMsg: "cannot modify disks",
		},
		{
			name:        "deleted node with synchronized disks rejects disk change",
			disksSynced: true,
			mutate: func(_, newNode *longhorn.Node) {
				disk := newNode.Spec.Disks["disk-1"]
				disk.AllowScheduling = false
				newNode.Spec.Disks["disk-1"] = disk
			},
			expectedErrorMsg: "cannot modify disks",
		},
		{
			name: "deleted node rejects scheduling disable with node spec co-update",
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.AllowScheduling = false
				newNode.Spec.Tags = []string{"changed"}
			},
			expectedErrorMsg: "only disabling scheduling",
		},
		{
			name: "deleted node with unsynchronized disks rejects unchanged scheduling",
			mutate: func(_, _ *longhorn.Node) {
			},
			expectedErrorMsg: "only disabling scheduling",
		},
		{
			name: "deleted node with unsynchronized disks rejects scheduling enable",
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldNode.Spec.AllowScheduling = false
				newNode.Spec.AllowScheduling = true
			},
			expectedErrorMsg: "only disabling scheduling",
		},
		{
			name:        "deleted node with synchronized disks rejects scheduling enable",
			disksSynced: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldNode.Spec.AllowScheduling = false
				newNode.Spec.AllowScheduling = true
			},
			expectedErrorMsg: "only disabling scheduling",
		},
		{
			name:           "existing node with unsynchronized disks rejects scheduling disable",
			kubeNodeExists: true,
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.AllowScheduling = false
			},
			expectedErrorMsg: "spec and status of disks",
		},
		{
			name:           "updating block disk when v2 data engine is disabled is rejected",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.Disks["disk-2"] = longhorn.DiskSpec{
					Path:            "/var/lib/longhorn/disk2",
					Type:            longhorn.DiskTypeBlock,
					AllowScheduling: true,
				}
			},
			expectedErrorMsg: "is a block device, but the SPDK feature is not enabled",
		},
		{
			name:           "annotation update on node with block disk remaining unchanged (v2 disabled) is allowed",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				blockDisk := oldNode.Spec.Disks["disk-1"]
				blockDisk.Type = longhorn.DiskTypeBlock

				oldNode.Spec.Disks["disk-1"] = blockDisk
				newNode.Spec.Disks["disk-1"] = blockDisk

				if newNode.Annotations == nil {
					newNode.Annotations = make(map[string]string)
				}
				newNode.Annotations["example.com/test-annotation"] = "updated-value"
			},
		},
		{
			name:           "adding LVM disk when local data engine is disabled is rejected",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(_, newNode *longhorn.Node) {
				newNode.Spec.Disks["disk-2"] = longhorn.DiskSpec{
					Path:            "/dev/sdb",
					Type:            longhorn.DiskTypeLVM,
					AllowScheduling: true,
				}
			},
			expectedErrorMsg: "is an LVM disk, but the local data engine is not enabled",
		},
		{
			name:           "modifying LVM disk when local data engine is disabled is rejected",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				lvmDisk := oldNode.Spec.Disks["disk-1"]
				lvmDisk.Type = longhorn.DiskTypeLVM
				oldNode.Spec.Disks["disk-1"] = lvmDisk

				lvmDisk.Tags = []string{"changed"}
				newNode.Spec.Disks["disk-1"] = lvmDisk
			},
			expectedErrorMsg: "is an LVM disk, but the local data engine is not enabled",
		},
		{
			name:           "disabling scheduling on node with LVM disk remaining unchanged (local disabled) is allowed",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				lvmDisk := oldNode.Spec.Disks["disk-1"]
				lvmDisk.Type = longhorn.DiskTypeLVM

				oldNode.Spec.Disks["disk-1"] = lvmDisk
				newNode.Spec.Disks["disk-1"] = lvmDisk
				newNode.Spec.AllowScheduling = false
			},
		},
		{
			name:            "changing a disk's provisioning mode is rejected",
			kubeNodeExists:  true,
			disksSynced:     true,
			localDataEngine: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldDisk := oldNode.Spec.Disks["disk-1"]
				oldDisk.Type = longhorn.DiskTypeLVM
				oldDisk.ProvisioningMode = longhorn.ProvisioningModeThin
				oldNode.Spec.Disks["disk-1"] = oldDisk

				newDisk := oldDisk
				// Clearing a stamped mode is a change.
				newDisk.ProvisioningMode = ""
				newNode.Spec.Disks["disk-1"] = newDisk
			},
			expectedErrorMsg: "provisioning mode of disk disk-1 cannot change",
		},
		{
			name:            "requesting eviction of an lvm disk is rejected",
			kubeNodeExists:  true,
			disksSynced:     true,
			localDataEngine: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				lvmDisk := oldNode.Spec.Disks["disk-1"]
				lvmDisk.Type = longhorn.DiskTypeLVM
				oldNode.Spec.Disks["disk-1"] = lvmDisk

				lvmDisk.AllowScheduling = false
				lvmDisk.EvictionRequested = true
				newNode.Spec.Disks["disk-1"] = lvmDisk
			},
			expectedErrorMsg: "cannot be evicted",
		},
		{
			name:            "an lvm disk whose stored spec already requests eviction can still be updated",
			kubeNodeExists:  true,
			disksSynced:     true,
			localDataEngine: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				lvmDisk := oldNode.Spec.Disks["disk-1"]
				lvmDisk.Type = longhorn.DiskTypeLVM
				lvmDisk.AllowScheduling = false
				lvmDisk.EvictionRequested = true
				oldNode.Spec.Disks["disk-1"] = lvmDisk

				newNode.Spec.Disks["disk-1"] = lvmDisk
				if newNode.Annotations == nil {
					newNode.Annotations = make(map[string]string)
				}
				newNode.Annotations["example.com/test-annotation"] = "updated-value"
			},
		},
		{
			name:           "thick provisioning mode on a non-lvm disk is rejected",
			kubeNodeExists: true,
			disksSynced:    true,
			mutate: func(_, newNode *longhorn.Node) {
				disk := newNode.Spec.Disks["disk-1"]
				disk.ProvisioningMode = longhorn.ProvisioningModeThick
				newNode.Spec.Disks["disk-1"] = disk
			},
			expectedErrorMsg: "cannot be thick provisioned",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := kubefake.NewSimpleClientset()
			validator := newNodeValidatorForTest(kubeClient)
			if tc.kubeNodeExists {
				err := validator.ds.KubeNodeInformer.GetStore().Add(&corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: nodeValidatorTestName},
				})
				require.NoError(t, err)
			}
			if tc.localDataEngine {
				err := validator.ds.SettingInformer.GetStore().Add(&longhorn.Setting{
					ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameLocalDataEngine), Namespace: nodeValidatorTestNamespace},
					Value:      "true",
				})
				require.NoError(t, err)
			}
			oldNode, newNode := newNodeValidatorUpdate()
			if tc.disksSynced {
				oldNode.Status.DiskStatus["disk-1"] = &longhorn.DiskStatus{}
				newNode.Status.DiskStatus["disk-1"] = &longhorn.DiskStatus{}
			}
			tc.mutate(oldNode, newNode)

			err := validator.Update(nil, oldNode, newNode)
			if tc.expectedErrorMsg == "" {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.expectedErrorMsg)
		})
	}
}

func newNodeValidatorForTest(kubeClient *kubefake.Clientset) *nodeValidator {
	lhClient := lhfake.NewClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := managerutil.NewInformerFactories(nodeValidatorTestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(nodeValidatorTestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	return &nodeValidator{ds: ds}
}

func newNodeValidatorUpdate() (*longhorn.Node, *longhorn.Node) {
	oldNode := &longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:      nodeValidatorTestName,
			Namespace: nodeValidatorTestNamespace,
		},
		Spec: longhorn.NodeSpec{
			Name:            nodeValidatorTestName,
			AllowScheduling: true,
			Disks: map[string]longhorn.DiskSpec{
				"disk-1": {
					Path:            "/var/lib/longhorn",
					AllowScheduling: true,
				},
			},
		},
		Status: longhorn.NodeStatus{
			DiskStatus: map[string]*longhorn.DiskStatus{},
		},
	}
	return oldNode, oldNode.DeepCopy()
}

func TestNodeValidatorBlockDiskOnInitiatorOnlyNode(t *testing.T) {
	blockDisk := longhorn.DiskSpec{Path: "/dev/nvme1n1", Type: longhorn.DiskTypeBlock, AllowScheduling: true}
	filesystemDisk := longhorn.DiskSpec{Path: "/var/lib/longhorn/disk2", Type: longhorn.DiskTypeFilesystem, AllowScheduling: true}

	testCases := []struct {
		name             string
		initiatorOnly    bool
		create           bool
		mutate           func(*longhorn.Node, *longhorn.Node)
		expectedErrorMsg string
	}{
		{
			name: "create with block disk on initiator-only node is rejected", initiatorOnly: true, create: true,
			mutate:           func(_, newNode *longhorn.Node) { newNode.Spec.Disks["disk-2"] = blockDisk },
			expectedErrorMsg: "v2 initiator-only",
		},
		{
			name: "create with block disk on full node is allowed", create: true,
			mutate: func(_, newNode *longhorn.Node) { newNode.Spec.Disks["disk-2"] = blockDisk },
		},
		{
			name: "adding block disk to initiator-only node is rejected", initiatorOnly: true,
			mutate:           func(_, newNode *longhorn.Node) { newNode.Spec.Disks["disk-2"] = blockDisk },
			expectedErrorMsg: "v2 initiator-only",
		},
		{
			name: "adding filesystem disk to initiator-only node is allowed", initiatorOnly: true,
			mutate: func(_, newNode *longhorn.Node) { newNode.Spec.Disks["disk-2"] = filesystemDisk },
		},
		{
			name: "unchanged block disk on initiator-only node is allowed", initiatorOnly: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldNode.Spec.Disks["disk-2"] = blockDisk
				newNode.Spec.Disks["disk-2"] = blockDisk
				newNode.Spec.Tags = []string{"changed"}
			},
		},
		{
			name: "disabling scheduling of a block disk left on initiator-only node is allowed", initiatorOnly: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldNode.Spec.Disks["disk-2"] = blockDisk
				disabled := blockDisk
				disabled.AllowScheduling = false
				newNode.Spec.Disks["disk-2"] = disabled
			},
		},
		{
			name: "removing a block disk left on initiator-only node is allowed", initiatorOnly: true,
			mutate: func(oldNode, _ *longhorn.Node) {
				disabled := blockDisk
				disabled.AllowScheduling = false
				oldNode.Spec.Disks["disk-2"] = disabled
				oldNode.Status.DiskStatus["disk-2"] = &longhorn.DiskStatus{}
			},
		},
		{
			name: "enabling scheduling of a block disk left on initiator-only node is rejected", initiatorOnly: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				disabled := blockDisk
				disabled.AllowScheduling = false
				oldNode.Spec.Disks["disk-2"] = disabled
				newNode.Spec.Disks["disk-2"] = blockDisk
			},
			expectedErrorMsg: "v2 initiator-only",
		},
		{
			name: "changing a filesystem disk to a block disk on initiator-only node is rejected", initiatorOnly: true,
			mutate: func(oldNode, newNode *longhorn.Node) {
				oldNode.Spec.Disks["disk-2"] = filesystemDisk
				newNode.Spec.Disks["disk-2"] = blockDisk
			},
			expectedErrorMsg: "v2 initiator-only",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			validator := newNodeValidatorForTest(kubefake.NewSimpleClientset())
			require.NoError(t, validator.ds.SettingInformer.GetStore().Add(&longhorn.Setting{
				ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameV2DataEngine), Namespace: nodeValidatorTestNamespace},
				Value:      "true",
			}))
			kubeNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeValidatorTestName}}
			if tc.initiatorOnly {
				kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
			}
			require.NoError(t, validator.ds.KubeNodeInformer.GetStore().Add(kubeNode))

			oldNode, newNode := newNodeValidatorUpdate()
			oldNode.Status.DiskStatus["disk-1"] = &longhorn.DiskStatus{}
			newNode.Status.DiskStatus["disk-1"] = &longhorn.DiskStatus{}
			tc.mutate(oldNode, newNode)
			for _, node := range []*longhorn.Node{oldNode, newNode} {
				for name := range node.Spec.Disks {
					if _, ok := node.Status.DiskStatus[name]; !ok {
						node.Status.DiskStatus[name] = &longhorn.DiskStatus{}
					}
				}
			}

			var err error
			if tc.create {
				err = validator.Create(nil, newNode)
			} else {
				err = validator.Update(nil, oldNode, newNode)
			}
			if tc.expectedErrorMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.expectedErrorMsg)
		})
	}
}
