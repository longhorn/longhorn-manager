package csi

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"

	"k8s.io/mount-utils"

	corev1 "k8s.io/api/core/v1"

	longhornclient "github.com/longhorn/longhorn-manager/client"
)

func TestNodeRequestLogsStripSecrets(t *testing.T) {
	const secret = "sentinel-csi-secret-value"

	for _, tc := range []struct {
		name string
		call func(*NodeServer)
	}{
		{
			name: "NodePublishVolume",
			call: func(ns *NodeServer) {
				_, _ = ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "NodeStageVolume",
			call: func(ns *NodeServer) {
				_, _ = ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "NodeExpandVolume",
			call: func(ns *NodeServer) {
				_, _ = ns.NodeExpandVolume(context.Background(), &csipb.NodeExpandVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := logrus.New()
			logger.SetOutput(&output)
			ns := &NodeServer{
				log: logger.WithField("component", "test"),
			}

			tc.call(ns)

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

func TestGetV2VolumeEndpointForNode(t *testing.T) {
	for _, tc := range []struct {
		name        string
		volume      *longhornclient.Volume
		nodeID      string
		expected    string
		expectError bool
	}{
		{
			name:   "non migratable falls back to any ready endpoint",
			nodeID: "node-b",
			volume: &longhornclient.Volume{
				Name:       "vol-a",
				Migratable: false,
				Controllers: []longhornclient.Controller{
					{HostId: "node-a", Endpoint: "/dev/longhorn/vol-a"},
				},
			},
			expected: "/dev/longhorn/vol-a",
		},
		{
			name:   "migratable selects destination node endpoint",
			nodeID: "node-b",
			volume: &longhornclient.Volume{
				Name:       "vol-b",
				Migratable: true,
				Controllers: []longhornclient.Controller{
					{HostId: "node-a", Endpoint: "/dev/longhorn/vol-b"},
					{HostId: "node-b", Endpoint: "/dev/longhorn/vol-b"},
				},
			},
			expected: "/dev/longhorn/vol-b",
		},
		{
			name:   "migratable does not fall back to another node endpoint",
			nodeID: "node-b",
			volume: &longhornclient.Volume{
				Name:       "vol-c",
				Migratable: true,
				Controllers: []longhornclient.Controller{
					{HostId: "node-a", Endpoint: "/dev/longhorn/vol-c"},
				},
			},
			expectError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint, err := getV2VolumeEndpointForNode(tc.volume, tc.nodeID)
			if tc.expectError {
				if err == nil {
					t.Fatalf("expected error, got endpoint %q", endpoint)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if endpoint != tc.expected {
				t.Fatalf("expected endpoint %q, got %q", tc.expected, endpoint)
			}
		})
	}
}

func newWorkloadStatus(podName, podStatus string) longhornclient.WorkloadStatus {
	return longhornclient.WorkloadStatus{
		PodName:   podName,
		PodStatus: podStatus,
	}
}

func TestIsWorkloadMountReady(t *testing.T) {
	for _, tc := range []struct {
		name      string
		workloads []longhornclient.WorkloadStatus
		ready     bool
	}{
		{
			name:      "empty workloads (first mount)",
			workloads: nil,
			ready:     true,
		},
		{
			name: "all running",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("pod-a", string(corev1.PodRunning)),
				newWorkloadStatus("pod-b", string(corev1.PodRunning)),
			},
			ready: true,
		},
		{
			name: "running with retained failed workloads (regression for #13723)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("failed-2", string(corev1.PodFailed)),
				newWorkloadStatus("failed-3", string(corev1.PodFailed)),
				newWorkloadStatus("failed-4", string(corev1.PodFailed)),
				newWorkloadStatus("running-1", string(corev1.PodRunning)),
				newWorkloadStatus("running-2", string(corev1.PodRunning)),
			},
			ready: true,
		},
		{
			name: "running plus succeeded",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("succeeded-1", string(corev1.PodSucceeded)),
				newWorkloadStatus("running-1", string(corev1.PodRunning)),
			},
			ready: true,
		},
		{
			name: "all failed",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("failed-2", string(corev1.PodFailed)),
			},
			ready: false,
		},
		{
			name: "all succeeded",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("succ-1", string(corev1.PodSucceeded)),
			},
			ready: false,
		},
		{
			name: "all terminal (failed and succeeded mixed)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("succ-1", string(corev1.PodSucceeded)),
			},
			ready: false,
		},
		{
			name: "pending only (new pod starting)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("pending-1", string(corev1.PodPending)),
			},
			ready: true,
		},
		{
			name: "pending plus running plus failed (pod rolling update)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("running-1", string(corev1.PodRunning)),
				newWorkloadStatus("pending-1", string(corev1.PodPending)),
			},
			ready: true,
		},
		{
			name: "pending plus failed (new pod replacing failed)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("pending-1", string(corev1.PodPending)),
			},
			ready: true,
		},
		{
			name: "unknown only (node unreachable, no running pods)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("unknown-1", string(corev1.PodUnknown)),
			},
			ready: false,
		},
		{
			name: "running plus unknown (transitioning state)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("running-1", string(corev1.PodRunning)),
				newWorkloadStatus("unknown-1", string(corev1.PodUnknown)),
			},
			ready: false,
		},
		{
			name: "unknown plus failed (node failure scenario)",
			workloads: []longhornclient.WorkloadStatus{
				newWorkloadStatus("failed-1", string(corev1.PodFailed)),
				newWorkloadStatus("unknown-1", string(corev1.PodUnknown)),
			},
			ready: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			podsStatus := map[corev1.PodPhase][]string{}
			for _, w := range tc.workloads {
				phase := corev1.PodPhase(w.PodStatus)
				podsStatus[phase] = append(podsStatus[phase], w.PodName)
			}
			got := isWorkloadMountReady(podsStatus)
			if got != tc.ready {
				t.Errorf("isWorkloadMountReady() = %v, want %v; podsStatus=%+v", got, tc.ready, podsStatus)
			}
		})
	}
}

func TestCheckStagedMount(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mountFlags []string
		probeErr   error
		code       codes.Code
		probed     bool
		unmounted  bool
	}{
		{
			name:   "healthy mount",
			code:   codes.OK,
			probed: true,
		},
		{
			name:      "I/O error",
			probeErr:  &os.PathError{Op: "open", Path: "f", Err: unix.EIO},
			code:      codes.Aborted,
			probed:    true,
			unmounted: true,
		},
		{
			name:      "read-only filesystem",
			probeErr:  &os.PathError{Op: "open", Path: "f", Err: unix.EROFS},
			code:      codes.Aborted,
			probed:    true,
			unmounted: true,
		},
		{
			name:     "full filesystem is not rejected",
			probeErr: &os.PathError{Op: "write", Path: "f", Err: unix.ENOSPC},
			code:     codes.OK,
			probed:   true,
		},
		{
			name:       "read-only mount skips the probe",
			mountFlags: []string{mountOptionReadOnly},
			probeErr:   &os.PathError{Op: "open", Path: "f", Err: unix.EIO},
			code:       codes.OK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stagingTargetPath, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatalf("failed to resolve temp dir: %v", err)
			}
			mounter := mount.NewFakeMounter([]mount.MountPoint{{Device: "/dev/longhorn/vol", Path: stagingTargetPath}})
			probed := false
			probe := func(string) error {
				probed = true
				return tc.probeErr
			}
			ns := &NodeServer{log: logrus.NewEntry(logrus.New())}

			err = ns.checkStagedMount("vol", stagingTargetPath, tc.mountFlags, mounter, probe)

			if status.Code(err) != tc.code {
				t.Errorf("checkStagedMount() code = %v, want %v; err=%v", status.Code(err), tc.code, err)
			}
			if probed != tc.probed {
				t.Errorf("probed = %v, want %v", probed, tc.probed)
			}
			mountPoints, _ := mounter.List()
			if unmounted := len(mountPoints) == 0; unmounted != tc.unmounted {
				t.Errorf("unmounted = %v, want %v", unmounted, tc.unmounted)
			}
		})
	}
}

// formatMountInfoLine returns a mountinfo line with the given mount ID, parent mount ID, root, and mount point.
// The remaining fields are placeholders that satisfy the parser.
func formatMountInfoLine(id, parentID int, root, mountPoint string) string {
	return fmt.Sprintf("%d %d 0:40 %s %s rw,relatime - tmpfs tmpfs rw", id, parentID, root, mountPoint)
}

// fakeMountInfo makes the test read the given lines as mountinfo instead of /proc/self/mountinfo.
// The real file is used again when the test ends.
func fakeMountInfo(t *testing.T, lines []string) {
	t.Helper()
	fixturePath := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(fixturePath, []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	previous := procMountInfoPath
	procMountInfoPath = fixturePath
	t.Cleanup(func() { procMountInfoPath = previous })
}

func TestIsDeletedBindMount(t *testing.T) {
	// mountinfo records resolved paths, and the temp directory may sit behind a symlink.
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stagedPath := filepath.Join(dir, "staged")
	if err := os.WriteFile(stagedPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(dir, "link")
	if err := os.Symlink(stagedPath, linkPath); err != nil {
		t.Fatal(err)
	}
	otherPath := filepath.Join(dir, "other")
	spacedDir := filepath.Join(dir, "kubelet root")
	if err := os.MkdirAll(spacedDir, 0750); err != nil {
		t.Fatal(err)
	}
	spacedPath := filepath.Join(spacedDir, "staged")
	if err := os.WriteFile(spacedPath, nil, 0600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		path        string
		lines       []string
		expected    bool
		expectError bool
	}{
		{
			name:  "healthy mount",
			path:  stagedPath,
			lines: []string{formatMountInfoLine(100, 50, "/node", stagedPath)},
		},
		{
			name:     "deleted source",
			path:     stagedPath,
			lines:    []string{formatMountInfoLine(100, 50, "/node//deleted", stagedPath)},
			expected: true,
		},
		{
			name: "top of stacked mounts deleted",
			path: stagedPath,
			lines: []string{
				formatMountInfoLine(100, 50, "/node", stagedPath),
				formatMountInfoLine(200, 100, "/node//deleted", stagedPath),
			},
			expected: true,
		},
		{
			name: "only hidden stacked mount deleted",
			path: stagedPath,
			lines: []string{
				formatMountInfoLine(100, 50, "/node//deleted", stagedPath),
				formatMountInfoLine(200, 100, "/node", stagedPath),
			},
		},
		{
			name: "top mount listed before the mount it sits on",
			path: stagedPath,
			lines: []string{
				formatMountInfoLine(100, 200, "/node//deleted", stagedPath),
				formatMountInfoLine(200, 50, "/node", stagedPath),
			},
			expected: true,
		},
		{
			name: "mounts on path do not form one stack",
			path: stagedPath,
			lines: []string{
				formatMountInfoLine(100, 50, "/node//deleted", stagedPath),
				formatMountInfoLine(200, 50, "/node", stagedPath),
			},
			expectError: true,
		},
		{
			name:     "path through symlink",
			path:     linkPath,
			lines:    []string{formatMountInfoLine(100, 50, "/node//deleted", stagedPath)},
			expected: true,
		},
		{
			name:     "path with a space",
			path:     spacedPath,
			lines:    []string{formatMountInfoLine(100, 50, "/node//deleted", strings.ReplaceAll(spacedPath, " ", `\040`))},
			expected: true,
		},
		{
			name:  "no entry for path",
			path:  stagedPath,
			lines: []string{formatMountInfoLine(100, 50, "/node//deleted", otherPath)},
		},
		{
			name:        "missing path",
			path:        otherPath,
			lines:       []string{formatMountInfoLine(100, 50, "/node//deleted", otherPath)},
			expectError: true,
		},
		{
			name:        "unparsable mountinfo",
			path:        stagedPath,
			lines:       []string{"100 50 0:40"},
			expectError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeMountInfo(t, tc.lines)

			deleted, err := isDeletedBindMount(tc.path)

			if (err != nil) != tc.expectError {
				t.Fatalf("err = %v, want error %v", err, tc.expectError)
			}
			if deleted != tc.expected {
				t.Errorf("deleted = %v, want %v", deleted, tc.expected)
			}
		})
	}
}

func TestRestageRequiredForBlockVolume(t *testing.T) {
	const volumeID = "vol"

	for _, tc := range []struct {
		name          string
		staged        bool
		mountInfoRoot string
		expected      bool
		expectError   bool
		errorContains string
	}{
		{
			name:        "not staged",
			expected:    true,
			expectError: true,
		},
		{
			name:          "staged and healthy",
			staged:        true,
			mountInfoRoot: "/node",
		},
		{
			name:          "staged device removed",
			staged:        true,
			mountInfoRoot: "/node//deleted",
			expected:      true,
			expectError:   true,
			errorContains: "was removed",
		},
		{
			name:        "staged but mountinfo unparsable",
			staged:      true,
			expectError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			stagingTargetPath := filepath.Join(dir, "staging")
			if err := os.MkdirAll(stagingTargetPath, 0750); err != nil {
				t.Fatal(err)
			}
			stagedPath := getStageBlockVolumePath(stagingTargetPath, volumeID)

			var mountPoints []mount.MountPoint
			if tc.staged {
				if err := os.WriteFile(stagedPath, nil, 0600); err != nil {
					t.Fatal(err)
				}
				mountPoints = []mount.MountPoint{{Device: "/dev/longhorn/" + volumeID, Path: stagedPath}}
			}
			mounter := mount.NewFakeMounter(mountPoints)

			lines := []string{"100 50 0:40"}
			if tc.mountInfoRoot != "" {
				lines = []string{formatMountInfoLine(100, 50, tc.mountInfoRoot, stagedPath)}
			}
			fakeMountInfo(t, lines)

			required, err := restageRequired(&longhornclient.Volume{}, volumeID, stagingTargetPath, mounter, true, false)

			if (err != nil) != tc.expectError {
				t.Fatalf("err = %v, want error %v", err, tc.expectError)
			}
			if tc.errorContains != "" && !strings.Contains(err.Error(), tc.errorContains) {
				t.Errorf("err = %v, want it to contain %q", err, tc.errorContains)
			}
			if tc.errorContains != "" && !strings.Contains(err.Error(), stagedPath) {
				t.Errorf("err = %v, want it to name %v", err, stagedPath)
			}
			if required != tc.expected {
				t.Errorf("restageRequired = %v, want %v", required, tc.expected)
			}
		})
	}
}
