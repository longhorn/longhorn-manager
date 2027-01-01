package csi

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/mount-utils"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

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
		"endpoint network with RWX": {
			volumeID: "test-vol-endpoint-network-rwx",
			volumeOptions: map[string]string{
				"share":           "true",
				"endpointNetwork": "kube-system/rwx-net-a",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteMany),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
				EndpointNetwork:         "kube-system/rwx-net-a",
			},
		},
		// The parameter is passed on as given. The volume webhook rejects it.
		"endpoint network without RWX": {
			volumeID: "test-vol-endpoint-network-no-rwx",
			volumeOptions: map[string]string{
				"endpointNetwork": "kube-system/rwx-net-a",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeV1),
				RevisionCounterDisabled: true,
				EndpointNetwork:         "kube-system/rwx-net-a",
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
		"local data engine defaults to thick provisioning": {
			volumeID: "test-vol-local-thick",
			volumeOptions: map[string]string{
				"dataEngine": "local",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeLocal),
				ProvisioningMode:        string(longhorn.ProvisioningModeThick),
				RevisionCounterDisabled: true,
			},
		},
		"provisioning mode override": {
			volumeID: "test-vol-local-thin",
			volumeOptions: map[string]string{
				"dataEngine":       "local",
				"provisioningMode": "thin",
			},
			expectedVolume: &longhornclient.Volume{
				StaleReplicaTimeout:     defaultStaleReplicaTimeout,
				AccessMode:              string(longhorn.AccessModeReadWriteOnce),
				DataEngine:              string(longhorn.DataEngineTypeLocal),
				ProvisioningMode:        string(longhorn.ProvisioningModeThin),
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

func TestCheckVolumeEndpointNetwork(t *testing.T) {
	volume := &longhornclient.Volume{
		Name:       "test-vol",
		AccessMode: string(longhorn.AccessModeReadWriteMany),
	}
	require.NoError(t, checkVolumeEndpointNetwork(volume))

	volume.EndpointNetwork = "kube-system/rwx-net-a"
	err := checkVolumeEndpointNetwork(volume)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "volume test-vol uses endpoint network kube-system/rwx-net-a")
}

func TestSyncMountPointDirectory(t *testing.T) {
	const outsideContent = "content outside the mount point"

	tests := map[string]struct {
		// prepare puts an entry with the probe name prefix in the mount point and returns the path outside of it to check.
		prepare       func(t *testing.T, probeFile, outsideDir string) string
		outsideExists bool
	}{
		"no probe file": {},
		"stale regular file": {
			prepare: func(t *testing.T, probeFile, outsideDir string) string {
				require.NoError(t, os.WriteFile(probeFile, []byte("stale"), 0644))
				return ""
			},
		},
		"symlink to a missing file": {
			prepare: func(t *testing.T, probeFile, outsideDir string) string {
				outsideFile := filepath.Join(outsideDir, "missing")
				require.NoError(t, os.Symlink(outsideFile, probeFile))
				return outsideFile
			},
		},
		"symlink to an existing file": {
			prepare: func(t *testing.T, probeFile, outsideDir string) string {
				outsideFile := filepath.Join(outsideDir, "existing")
				require.NoError(t, os.WriteFile(outsideFile, []byte(outsideContent), 0600))
				require.NoError(t, os.Symlink(outsideFile, probeFile))
				return outsideFile
			},
			outsideExists: true,
		},
		"directory": {
			prepare: func(t *testing.T, probeFile, outsideDir string) string {
				require.NoError(t, os.Mkdir(probeFile, 0755))
				return ""
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			mountPoint := t.TempDir()
			outsideDir := t.TempDir()
			probeFile := filepath.Join(mountPoint, tempTestMountPointValidStatusFile)

			outsideFile := ""
			if tc.prepare != nil {
				outsideFile = tc.prepare(t, probeFile, outsideDir)
			}

			require.NoError(t, syncMountPointDirectory(mountPoint))

			leftovers, err := filepath.Glob(probeFile + ".*")
			require.NoError(t, err)
			assert.Empty(t, leftovers, "the probe must remove its own file")

			if outsideFile == "" {
				return
			}
			content, err := os.ReadFile(outsideFile)
			if !tc.outsideExists {
				assert.True(t, os.IsNotExist(err), "%v must not be created, err=%v", outsideFile, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, outsideContent, string(content))
		})
	}

	// A fixed random source makes util.RandomID() predictable, so an entry can be put at the name the probe opens:
	// 16 zero bytes give "00000000" and 16 bytes of 0x11 give "11111111".
	collisionTests := map[string]struct {
		randomSource  []byte
		expectedIsMnt bool
	}{
		"probe file name taken once": {
			randomSource:  append(make([]byte, 16), bytes.Repeat([]byte{0x11}, 16)...),
			expectedIsMnt: true,
		},
		"probe file name taken on every attempt": {
			randomSource:  make([]byte, 16*mountPointProbeFileAttempts),
			expectedIsMnt: false,
		},
	}
	for name, tc := range collisionTests {
		t.Run(name, func(t *testing.T) {
			mountPoint := t.TempDir()
			outsideFile := filepath.Join(t.TempDir(), "existing")
			require.NoError(t, os.WriteFile(outsideFile, []byte(outsideContent), 0600))
			takenFile := filepath.Join(mountPoint, tempTestMountPointValidStatusFile+".00000000")
			require.NoError(t, os.Symlink(outsideFile, takenFile))

			uuid.SetRand(bytes.NewReader(tc.randomSource))
			t.Cleanup(func() { uuid.SetRand(nil) })

			// ensureMountPoint unmounts the path and returns false when the probe fails.
			mounter := mount.NewFakeMounter([]mount.MountPoint{{Device: "/dev/longhorn/vol", Path: mountPoint}})
			isMnt, err := ensureMountPoint(mountPoint, mounter)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedIsMnt, isMnt)

			content, err := os.ReadFile(outsideFile)
			require.NoError(t, err)
			assert.Equal(t, outsideContent, string(content))
			entries, err := os.ReadDir(mountPoint)
			require.NoError(t, err)
			require.Len(t, entries, 1, "the probe must leave only the entry it did not create")
			assert.Equal(t, filepath.Base(takenFile), entries[0].Name())
		})
	}

	t.Run("concurrent probes", func(t *testing.T) {
		mountPoint := t.TempDir()

		errs := make(chan error, 64)
		for range cap(errs) {
			go func() { errs <- syncMountPointDirectory(mountPoint) }()
		}
		for range cap(errs) {
			assert.NoError(t, <-errs)
		}
	})
}

func TestEnsureMountPointNotMounted(t *testing.T) {
	dir := t.TempDir()
	modTime := time.Now().Add(-time.Hour).Truncate(time.Second)
	require.NoError(t, os.Chtimes(dir, modTime, modTime))

	isMnt, err := ensureMountPoint(dir, mount.NewFakeMounter(nil))
	require.NoError(t, err)
	assert.False(t, isMnt)

	info, err := os.Stat(dir)
	require.NoError(t, err)
	assert.True(t, info.ModTime().Equal(modTime), "a directory that is not mounted must not be probed")
}
