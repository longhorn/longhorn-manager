package csi

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/mount-utils"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func TestEnsureMountPointLeavesUnmountedDirectoryUntouched(t *testing.T) {
	target := t.TempDir()
	probe := filepath.Join(target, tempTestMountPointValidStatusFile)
	const content = "existing contents"
	require.NoError(t, os.WriteFile(probe, []byte(content), 0600))

	mounter := mount.NewFakeMounter(nil)
	mounted, err := ensureMountPoint(target, mounter)
	require.NoError(t, err)
	assert.False(t, mounted)
	remaining, err := os.ReadFile(probe)
	require.NoError(t, err)
	assert.Equal(t, content, string(remaining))
}

func TestUnmountAndCleanupMountPointRemovesOnlyTheStaleProbe(t *testing.T) {
	tests := []struct {
		name          string
		probeContents func(string) string
		keepTarget    bool
	}{
		{name: "stale probe", probeContents: func(path string) string { return path }},
		{name: "unrecognized file", probeContents: func(path string) string { return strings.Repeat("x", len(path)) }, keepTarget: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			target := t.TempDir()
			probe := filepath.Join(target, tempTestMountPointValidStatusFile)
			content := test.probeContents(probe)
			require.NoError(t, os.WriteFile(probe, []byte(content), 0600))
			mounter := mount.NewFakeMounter(nil)

			err := unmountAndCleanupMountPoint(target, mounter)
			if test.keepTarget {
				require.Error(t, err)
				remaining, err := os.ReadFile(probe)
				require.NoError(t, err)
				assert.Equal(t, content, string(remaining))
				return
			}
			require.NoError(t, err)
			assert.NoDirExists(t, target)
			require.NoError(t, unmountAndCleanupMountPoint(target, mounter))
		})
	}
	t.Run("other files in the target", func(t *testing.T) {
		target := t.TempDir()
		probe := filepath.Join(target, tempTestMountPointValidStatusFile)
		other := filepath.Join(target, "keep")
		require.NoError(t, os.WriteFile(probe, []byte(probe), 0600))
		require.NoError(t, os.WriteFile(other, []byte("other file"), 0600))

		require.Error(t, unmountAndCleanupMountPoint(target, mount.NewFakeMounter(nil)))
		assert.NoFileExists(t, probe)
		assert.FileExists(t, other)
	})
	t.Run("remaining mount layer", func(t *testing.T) {
		target := t.TempDir()
		probe := filepath.Join(target, tempTestMountPointValidStatusFile)
		require.NoError(t, os.WriteFile(probe, []byte(probe), 0600))
		mounted := mount.NewFakeMounter([]mount.MountPoint{{Path: target}})

		removed, err := removeStaleMountPointProbe(target, mounted)
		require.NoError(t, err)
		assert.False(t, removed)
		assert.FileExists(t, probe)
	})
}

func TestGetVolumeOptions(t *testing.T) {
	tests := map[string]struct {
		volumeID       string
		volumeOptions  map[string]string
		expectedVolume *longhornclient.Volume
		expectedError  bool
	}{
		"defaults": {
			volumeID: "test-vol",
			volumeOptions: map[string]string{
				"numberOfReplicas": "3",
			},
			expectedVolume: &longhornclient.Volume{
				NumberOfReplicas:        3,
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
			},
		},
		"exclusive access": {
			volumeID: "test-vol-exclusive",
			volumeOptions: map[string]string{
				"exclusive": "true",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOncePod),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
			},
		},
		"shared access": {
			volumeID: "test-vol-shared",
			volumeOptions: map[string]string{
				"share": "true",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteMany),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
			},
		},
		"exclusive and shared conflict": {
			volumeID: "test-vol-conflict",
			volumeOptions: map[string]string{
				"exclusive": "true",
				"share":     "true",
			},
			expectedError: true,
		},
		"migratable requires RWX": {
			volumeID: "test-vol-migratable-no-rwx",
			volumeOptions: map[string]string{
				"migratable": "true",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
				Migratable:              false,
			},
		},
		"migratable with RWX": {
			volumeID: "test-vol-migratable-rwx",
			volumeOptions: map[string]string{
				"share":      "true",
				"migratable": "true",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteMany),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
				Migratable:              true,
			},
		},
		"negative numberOfReplicas": {
			volumeID: "test-vol-negative-replicas",
			volumeOptions: map[string]string{
				"numberOfReplicas": "-1",
			},
			expectedError: true,
		},
		"volume anti-affinity enabled": {
			volumeID: "test-vol-volume-anti-affinity",
			volumeOptions: map[string]string{
				"volumeAntiAffinity": "enabled",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:         defaultStaleReplicaTimeout,
				AccessMode:                  string(longhorn.AccessModeReadWriteOnce),
				DataEngine:                  string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled:     true,
				VolumeAntiAffinity:          string(longhorn.VolumeAntiAffinityEnabled),
				InheritedVolumeAntiAffinity: &longhornclient.InheritedVolumeAntiAffinity{PendingInheritance: true},
			},
		},
		"volume anti-affinity disabled": {
			volumeID: "test-vol-volume-anti-affinity-disabled",
			volumeOptions: map[string]string{
				"volumeAntiAffinity": "disabled",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
				VolumeAntiAffinity:      string(longhorn.VolumeAntiAffinityDisabled),
			},
		},
		"invalid volume anti-affinity": {
			volumeID: "test-vol-volume-anti-affinity-invalid",
			volumeOptions: map[string]string{
				"volumeAntiAffinity": "required",
			},
			expectedError: true,
		},
		"dataEngine override to v2": {
			volumeID: "test-vol-dataengine-v2",
			volumeOptions: map[string]string{
				"dataEngine": "v2",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeV2),
				RevisionCounterDisabled: true,
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			vol, err := getVolumeOptions(tc.volumeID, tc.volumeOptions)
			if tc.expectedError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedVolume, vol)
		})
	}
}

func TestRequireExclusiveAccess(t *testing.T) {
	testCases := []struct {
		name       string
		volume     *longhornclient.Volume
		capability *csi.VolumeCapability
		expected   bool
	}{
		{
			name: "rwop volume",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteOncePod),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
				},
			},
			expected: true,
		},
		{
			name: "rwo volume",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteOnce),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
			expected: false,
		},
		{
			name: "rwx volume",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteMany),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := requireExclusiveAccess(tc.volume, tc.capability)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestRequiresSharedAccess(t *testing.T) {
	testCases := []struct {
		name       string
		volume     *longhornclient.Volume
		capability *csi.VolumeCapability
		expected   bool
	}{
		{
			name: "rwx volume",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteMany),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
				},
			},
			expected: true,
		},
		{
			name: "migratable rwx volume",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteMany),
				Migratable: true,
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
			expected: true,
		},
		{
			name: "multi-node single writer capability",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteOnce),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
				},
			},
			expected: true,
		},
		{
			name: "multi-node reader capability",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteOnce),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
				},
			},
			expected: true,
		},
		{
			name: "single-node writer should not require shared access",
			volume: &longhornclient.Volume{
				AccessMode: string(longhorn.AccessModeReadWriteOnce),
			},
			capability: &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := requiresSharedAccess(tc.volume, tc.capability)
			assert.Equal(t, tc.expected, result)
		})
	}
}

// TestCheckDeviceReadable covers the data-path availability probe performed
// before initializing a volume.
//
// Note the guard's narrow scope: it rejects hard read errors in the first
// block and reads returning no data. Partially readable devices (first block
// readable, other offsets failing) are a known, accepted limitation and are
// not covered by this probe.
func TestCheckDeviceReadable(t *testing.T) {
	testCases := []struct {
		name          string
		fileSize      int
		expectedError bool
	}{
		{
			// Zero content: the probe checks readability only and
			// intentionally does not inspect the data read back.
			name:          "readable device",
			fileSize:      deviceProbeSize,
			expectedError: false,
		},
		{
			name:          "readable device larger than one block",
			fileSize:      2 * deviceProbeSize,
			expectedError: false,
		},
		{
			// A partial read returning io.EOF is still a readable device;
			// it must not be mistaken for an unavailable data path.
			name:          "device smaller than one block",
			fileSize:      512,
			expectedError: false,
		},
		{
			name:          "empty file",
			fileSize:      0,
			expectedError: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			devicePath := filepath.Join(t.TempDir(), "dev")
			require.NoError(t, os.WriteFile(devicePath, make([]byte, tc.fileSize), 0600))

			err := checkDeviceReadable(devicePath)
			if errors.Is(err, syscall.EINVAL) {
				t.Skipf("the file system of %v does not support O_DIRECT: %v", devicePath, err)
			}

			if tc.expectedError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}

	t.Run("directory read fails", func(t *testing.T) {
		// Opening a directory with O_DIRECT fails with EINVAL on most file
		// systems; the others fail the read with EISDIR.
		err := checkDeviceReadable(t.TempDir())
		require.Error(t, err)
		require.True(t, errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EISDIR), "unexpected error: %v", err)
	})

	t.Run("nonexistent device path", func(t *testing.T) {
		err := checkDeviceReadable(filepath.Join(t.TempDir(), "nonexistent"))
		require.Error(t, err)
	})
}

// deviceProbeReader returns controlled read results for error-path tests.
type deviceProbeReader struct {
	n   int
	err error
}

func (r deviceProbeReader) ReadAt(p []byte, off int64) (int, error) {
	clear(p[:r.n])
	return r.n, r.err
}

func TestCheckDeviceReaderReadable(t *testing.T) {
	testCases := []struct {
		name          string
		n             int
		readError     error
		expectedError bool
	}{
		{name: "full read", n: 4096},
		{name: "partial read with EOF", n: 512, readError: io.EOF},
		{name: "empty read with EOF", readError: io.EOF, expectedError: true},
		{name: "empty read with EIO", readError: syscall.EIO, expectedError: true},
		{name: "empty read with ENODATA", readError: syscall.ENODATA, expectedError: true},
		{name: "partial read with EIO", n: 512, readError: syscall.EIO, expectedError: true},
		{name: "partial read with ENODATA", n: 512, readError: syscall.ENODATA, expectedError: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkDeviceReaderReadable(deviceProbeReader{n: tc.n, err: tc.readError}, "test-device")
			if !tc.expectedError {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			if tc.readError != nil && tc.readError != io.EOF {
				require.ErrorIs(t, err, tc.readError)
			}
		})
	}
}

func TestAlignedBuffer(t *testing.T) {
	for _, size := range []int{512, deviceProbeSize} {
		for range 16 {
			buf := alignedBuffer(size)
			require.Len(t, buf, size)
			require.Equal(t, size, cap(buf))
			require.Zero(t, uintptr(unsafe.Pointer(&buf[0]))%uintptr(size))
		}
	}
}
