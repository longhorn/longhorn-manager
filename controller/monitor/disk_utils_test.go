package monitor

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	lhns "github.com/longhorn/go-common-libs/ns"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// TestSyncDirectory covers longhorn/longhorn#14102: the disk config file must be durable before its UUID is
// recorded, so syncing the data path has to work on a directory and report a path that cannot be synced.
func TestSyncDirectory(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "longhorn-disk.cfg"), []byte("{}"), 0644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "replicas"), 0755))

	require.NoError(t, syncDirectory(dir))

	require.Error(t, syncDirectory(filepath.Join(dir, "missing")))
}

// hostlessJoiner runs the function in the test process and fails the failOnCall-th call, if set.
type hostlessJoiner struct {
	calls      *int
	failOnCall int
}

func (hostlessJoiner) Revert() error { return nil }

func (j hostlessJoiner) Run(fn func() (interface{}, error)) (interface{}, error) {
	*j.calls++
	if *j.calls == j.failOnCall {
		return nil, errors.New("injected host failure")
	}
	return fn()
}

// TestGenerateFilesystemTypeDiskConfigKeepsReplicas covers longhorn/longhorn#14102: when generating the config fails
// at the directory sync, only the generated config file may be rolled back. The replica subdirectory can already hold
// replica data when the disk has no recorded UUID and its config is missing.
func TestGenerateFilesystemTypeDiskConfigKeepsReplicas(t *testing.T) {
	kubeClient := kubefake.NewSimpleClientset()
	lhClient := lhfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), informerFactories)

	diskPath := t.TempDir()
	replicaData := filepath.Join(diskPath, util.ReplicaDirectory, "vol-1-6b63f803", "volume-head-000.img")
	require.NoError(t, os.MkdirAll(filepath.Dir(replicaData), 0755))
	require.NoError(t, os.WriteFile(replicaData, []byte("replica data"), 0644))

	origJoiner := lhns.NewJoiner
	t.Cleanup(func() { lhns.NewJoiner = origJoiner })
	// Host calls in order: GetFileInfo, WriteFile, CreateDirectory, SyncFile, then the directory sync.
	calls := 0
	lhns.NewJoiner = func(string, time.Duration) (lhns.JoinerInterface, error) {
		return hostlessJoiner{calls: &calls, failOnCall: 5}, nil
	}

	_, err := generateFilesystemTypeDiskConfig("default-disk", diskPath, ds)
	require.ErrorContains(t, err, "injected host failure")

	require.NoFileExists(t, filepath.Join(diskPath, util.DiskConfigFile))
	require.FileExists(t, replicaData, "existing replica data must survive the rollback")
}

// TestVerifyDiskDeviceOwnership covers the review finding on PR 5290: the
// webhook compares path strings only, so a device reachable through an alias
// such as a /dev/disk/by-id link could be handed to two disks and the volume
// group creation would overwrite the other disk's data in place.
func TestVerifyDiskDeviceOwnership(t *testing.T) {
	// Two spellings per device, as the host would resolve them.
	devices := map[string]uint64{
		"/dev/loop5":                      5,
		"/dev/disk/by-id/scsi-loop5":      5,
		"/dev/loop7":                      7,
		"/dev/disk/by-path/pci-loop7":     7,
		"/dev/loop9":                      9,
		"/var/lib/longhorn":               0, // a directory resolves to nothing
		"/dev/disk/by-id/nvme-eui.vanish": 0,
	}
	resolve := func(paths []string) (map[string]uint64, error) {
		resolved := map[string]uint64{}
		for _, path := range paths {
			if device, ok := devices[path]; ok && device != 0 {
				resolved[path] = device
			}
		}
		return resolved, nil
	}

	testCases := []struct {
		name             string
		disks            map[string]longhorn.DiskSpec
		diskName         string
		expectedErrorMsg string
	}{
		{
			name: "lvm member aliasing a block disk's device",
			disks: map[string]longhorn.DiskSpec{
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/loop5"},
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/loop7;/dev/disk/by-id/scsi-loop5"},
			},
			diskName:         "disk-lvm",
			expectedErrorMsg: "already used by disk disk-block",
		},
		{
			name: "block disk aliasing an lvm member",
			disks: map[string]longhorn.DiskSpec{
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/loop5;/dev/loop7"},
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/disk/by-path/pci-loop7"},
			},
			diskName:         "disk-block",
			expectedErrorMsg: "already used by disk disk-lvm",
		},
		{
			name: "one device listed twice in one lvm disk through an alias",
			disks: map[string]longhorn.DiskSpec{
				"disk-lvm": {Type: longhorn.DiskTypeLVM, Path: "/dev/loop5;/dev/disk/by-id/scsi-loop5"},
			},
			diskName:         "disk-lvm",
			expectedErrorMsg: "lists the same device twice",
		},
		{
			name: "distinct devices and unresolvable paths",
			disks: map[string]longhorn.DiskSpec{
				"disk-fs":    {Type: longhorn.DiskTypeFilesystem, Path: "/var/lib/longhorn"},
				"disk-block": {Type: longhorn.DiskTypeBlock, Path: "/dev/loop9"},
				"disk-lvm":   {Type: longhorn.DiskTypeLVM, Path: "/dev/loop5;/dev/loop7;/dev/disk/by-id/nvme-eui.vanish"},
			},
			diskName: "disk-lvm",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyDiskDeviceOwnership(tc.disks, tc.diskName, resolve)
			if tc.expectedErrorMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.expectedErrorMsg)
		})
	}
}
