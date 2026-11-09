package csi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"

	"k8s.io/mount-utils"

	corev1 "k8s.io/api/core/v1"
	utilexec "k8s.io/utils/exec"

	"github.com/longhorn/longhorn-manager/types"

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
			name:   "shared block selects own node endpoint",
			nodeID: "node-b",
			volume: &longhornclient.Volume{
				Name:        "vol-d",
				SharedBlock: true,
				Controllers: []longhornclient.Controller{
					{HostId: "node-a", Endpoint: "/dev/longhorn/vol-d-a"},
					{HostId: "node-b", Endpoint: "/dev/longhorn/vol-d-b"},
				},
			},
			expected: "/dev/longhorn/vol-d-b",
		},
		{
			name:   "shared block does not fall back to another node endpoint",
			nodeID: "node-b",
			volume: &longhornclient.Volume{
				Name:        "vol-e",
				SharedBlock: true,
				Controllers: []longhornclient.Controller{
					{HostId: "node-a", Endpoint: "/dev/longhorn/vol-e"},
				},
			},
			expectError: true,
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

func TestGetSharedVolumeMountOptionsList(t *testing.T) {
	defaults := []string{"vers=4.1", "noresvport", "timeo=600", "retrans=5"}
	withOpts := func(opts ...string) []string {
		return append(append([]string{}, defaults...), opts...)
	}

	for _, tc := range []struct {
		name     string
		custom   []string
		nconnect int
		want     [][]string
	}{
		{
			name:     "default nconnect",
			nconnect: 4,
			want: [][]string{
				withOpts("nconnect=4", "softerr"),
				withOpts("nconnect=4", "soft"),
				withOpts("soft"),
			},
		},
		{
			name:     "nconnect disabled",
			nconnect: 0,
			want: [][]string{
				withOpts("softerr"),
				withOpts("soft"),
			},
		},
		{
			name:     "StorageClass nfsOptions take precedence over nconnect setting",
			custom:   []string{"vers=4.2", "hard", "nconnect=8"},
			nconnect: 4,
			want:     [][]string{{"vers=4.2", "hard", "nconnect=8"}},
		},
		{
			name:     "StorageClass nfsOptions without nconnect are used as they are",
			custom:   []string{"vers=4.1", "soft"},
			nconnect: 4,
			want:     [][]string{{"vers=4.1", "soft"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := getSharedVolumeMountOptionsList(tc.custom, tc.nconnect)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("getSharedVolumeMountOptionsList() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestProbeDeviceForInitialization(t *testing.T) {
	readErr := errors.New("read failed")
	probeErr := errors.New("probe failed")

	for _, tc := range []struct {
		name              string
		mayInitialize     bool
		format            string
		probeErr          error
		readErr           error
		expectedCode      codes.Code
		expectedFormat    string
		expectedReadCalls int
	}{
		{
			name:              "empty format and unreadable device",
			mayInitialize:     true,
			readErr:           readErr,
			expectedCode:      codes.Aborted,
			expectedReadCalls: 1,
		},
		{
			name:              "empty format and readable device",
			mayInitialize:     true,
			expectedCode:      codes.OK,
			expectedReadCalls: 1,
		},
		{
			name:           "existing filesystem skips readability check",
			mayInitialize:  true,
			format:         "xfs",
			readErr:        readErr,
			expectedCode:   codes.OK,
			expectedFormat: "xfs",
		},
		{
			name:          "raw block volume skips readability check",
			mayInitialize: false,
			readErr:       readErr,
			expectedCode:  codes.OK,
		},
		{
			name:          "probe failure is internal",
			mayInitialize: true,
			probeErr:      probeErr,
			expectedCode:  codes.Internal,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probeCalls := 0
			probe := func(string) (string, error) {
				probeCalls++
				return tc.format, tc.probeErr
			}
			readCalls := 0
			checkReadable := func(string) error {
				readCalls++
				return tc.readErr
			}

			format, err := probeDeviceForInitialization(
				"/dev/longhorn/vol",
				"vol",
				tc.mayInitialize,
				probe,
				checkReadable,
			)

			if status.Code(err) != tc.expectedCode {
				t.Errorf("code = %v, want %v; err=%v", status.Code(err), tc.expectedCode, err)
			}
			if format != tc.expectedFormat {
				t.Errorf("format = %q, want %q", format, tc.expectedFormat)
			}
			if probeCalls != 1 {
				t.Errorf("probe calls = %v, want 1", probeCalls)
			}
			if readCalls != tc.expectedReadCalls {
				t.Errorf("readability check calls = %v, want %v", readCalls, tc.expectedReadCalls)
			}
		})
	}
}

// optionRejectingMounter fails a mount the way the kernel does when any of
// its options is not supported.
type optionRejectingMounter struct {
	*mount.FakeMounter
	rejected []string
	attempts [][]string
}

func (m *optionRejectingMounter) Mount(source, target, fstype string, options []string) error {
	m.attempts = append(m.attempts, options)
	for _, opt := range options {
		for _, rejected := range m.rejected {
			if strings.HasPrefix(opt, rejected) {
				return errors.New("mount failed: exit status 32: an incorrect mount option was specified")
			}
		}
	}
	return m.FakeMounter.Mount(source, target, fstype, options)
}

func TestNodeStageSharedVolumeMountOptionFallback(t *testing.T) {
	mountOptionsList := getSharedVolumeMountOptionsList(nil, 4)

	for _, tc := range []struct {
		name         string
		list         [][]string
		rejected     []string
		wantAttempts int
		wantErr      bool
	}{
		{
			name:         "kernel supports all options",
			list:         mountOptionsList,
			wantAttempts: 1,
		},
		{
			name:         "kernel without softerr",
			list:         mountOptionsList,
			rejected:     []string{"softerr"},
			wantAttempts: 2,
		},
		{
			name:         "kernel without softerr and nconnect",
			list:         mountOptionsList,
			rejected:     []string{"softerr", "nconnect"},
			wantAttempts: 3,
		},
		{
			name:         "custom options are not retried",
			list:         getSharedVolumeMountOptionsList([]string{"vers=4.1", "nconnect=8"}, 4),
			rejected:     []string{"nconnect"},
			wantAttempts: 1,
			wantErr:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targetPath, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatalf("failed to resolve temp dir: %v", err)
			}
			mounter := &optionRejectingMounter{FakeMounter: mount.NewFakeMounter(nil), rejected: tc.rejected}
			ns := &NodeServer{log: logrus.NewEntry(logrus.New())}

			err = ns.nodeStageSharedVolume("vol", "nfs://10.0.0.1/vol", targetPath, mounter, tc.list)

			if (err != nil) != tc.wantErr {
				t.Fatalf("nodeStageSharedVolume() err = %v, wantErr %v", err, tc.wantErr)
			}
			if len(mounter.attempts) != tc.wantAttempts {
				t.Fatalf("mount attempts = %v, want %d", mounter.attempts, tc.wantAttempts)
			}
			if !reflect.DeepEqual(mounter.attempts[len(mounter.attempts)-1], tc.list[tc.wantAttempts-1]) {
				t.Errorf("last mount options = %v, want %v", mounter.attempts[len(mounter.attempts)-1], tc.list[tc.wantAttempts-1])
			}
		})
	}
}

func TestParseRWXVolumeNumberOfConnections(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  int
	}{
		{name: "valid value", value: "8", want: 8},
		{name: "zero leaves out nconnect", value: "0", want: 0},
		{name: "maximum", value: "16", want: 16},
		{name: "surrounding spaces", value: " 2 ", want: 2},
		{name: "empty falls back to default", value: "", want: types.DefaultRWXVolumeNumberOfConnections},
		{name: "not a number falls back to default", value: "abc", want: types.DefaultRWXVolumeNumberOfConnections},
		{name: "negative falls back to default", value: "-1", want: types.DefaultRWXVolumeNumberOfConnections},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := parseRWXVolumeNumberOfConnections(tc.value, logrus.NewEntry(logrus.New()))
			if got != tc.want {
				t.Errorf("parseRWXVolumeNumberOfConnections(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// fakeSettingClient serves a single ById response. Any other operation panics
// on the nil embedded interface.
type fakeSettingClient struct {
	longhornclient.SettingOperations
	setting     *longhornclient.Setting
	err         error
	requestedID string
}

func (c *fakeSettingClient) ById(id string) (*longhornclient.Setting, error) {
	c.requestedID = id
	return c.setting, c.err
}

func TestGetRWXVolumeNumberOfConnections(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setting *longhornclient.Setting
		err     error
		want    int
	}{
		{
			name:    "configured value",
			setting: &longhornclient.Setting{Value: "8"},
			want:    8,
		},
		{
			name:    "zero is not replaced by the default",
			setting: &longhornclient.Setting{Value: "0"},
			want:    0,
		},
		{
			// The value must be ignored when the request fails.
			name:    "API error falls back to default",
			setting: &longhornclient.Setting{Value: "8"},
			err:     errors.New("connection refused"),
			want:    types.DefaultRWXVolumeNumberOfConnections,
		},
		{
			// The API client returns a nil setting and no error on 404.
			name: "missing setting falls back to default",
			want: types.DefaultRWXVolumeNumberOfConnections,
		},
		{
			name:    "invalid value falls back to default",
			setting: &longhornclient.Setting{Value: "abc"},
			want:    types.DefaultRWXVolumeNumberOfConnections,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settingClient := &fakeSettingClient{setting: tc.setting, err: tc.err}
			ns := &NodeServer{
				apiClient: &longhornclient.RancherClient{Setting: settingClient},
				log:       logrus.NewEntry(logrus.New()),
			}

			got := ns.getRWXVolumeNumberOfConnections()

			if got != tc.want {
				t.Errorf("getRWXVolumeNumberOfConnections() = %v, want %v", got, tc.want)
			}
			if want := string(types.SettingNameRWXVolumeNumberOfConnections); settingClient.requestedID != want {
				t.Errorf("requested setting = %q, want %q", settingClient.requestedID, want)
			}
		})
	}
}

type stageMountCommand struct {
	name string
	args []string
}

type stageMountExec struct {
	utilexec.Interface
	formats   []string
	commands  []stageMountCommand
	formatErr error
}

type stageMountCmd struct {
	utilexec.Cmd
	output []byte
	err    error
}

func (c stageMountCmd) CombinedOutput() ([]byte, error) {
	return c.output, c.err
}

func (e *stageMountExec) Command(name string, args ...string) utilexec.Cmd {
	e.commands = append(e.commands, stageMountCommand{name: name, args: slices.Clone(args)})

	switch filepath.Base(name) {
	case "blkid":
		if len(e.formats) == 0 {
			panic("unexpected blkid command")
		}
		format := e.formats[0]
		e.formats = e.formats[1:]
		if format == "" {
			return stageMountCmd{err: utilexec.CodeExitError{Err: errors.New("no signature"), Code: 2}}
		}
		return stageMountCmd{output: []byte("TYPE=" + format + "\n")}
	case "fsck":
		return stageMountCmd{}
	case "mkfs.xfs":
		return stageMountCmd{err: e.formatErr}
	default:
		panic("unexpected staging command: " + name)
	}
}

func TestNodeStageMountVolumeFormatGuard(t *testing.T) {
	for _, tc := range []struct {
		name              string
		observedFormat    string
		formatAtMount     string
		mountFlags        []string
		readErr           error
		formatErr         error
		expectedCode      codes.Code
		expectedCommands  []string
		expectedReadCalls int
		expectedMounted   bool
		expectMkfsParams  bool
		preMounted        bool
	}{
		{
			name:             "existing filesystem keeps fsck",
			observedFormat:   "xfs",
			formatAtMount:    "xfs",
			expectedCode:     codes.OK,
			expectedCommands: []string{"blkid", "fsck"},
			expectedMounted:  true,
		},
		{
			name:             "existing filesystem cannot disappear into mkfs",
			observedFormat:   "xfs",
			expectedCode:     codes.Aborted,
			expectedCommands: []string{"blkid"},
		},
		{
			name:              "new readable device keeps mkfs parameters",
			expectedCode:      codes.OK,
			expectedCommands:  []string{"blkid", "mkfs.xfs"},
			expectedReadCalls: 1,
			expectedMounted:   true,
			expectMkfsParams:  true,
		},
		{
			name:              "new device is checked immediately before mkfs",
			readErr:           unix.EIO,
			expectedCode:      codes.Aborted,
			expectedCommands:  []string{"blkid"},
			expectedReadCalls: 1,
		},
		{
			name:             "filesystem appearing before mount keeps fsck",
			formatAtMount:    "xfs",
			expectedCode:     codes.OK,
			expectedCommands: []string{"blkid", "fsck"},
			expectedMounted:  true,
		},
		{
			name:              "ordinary mkfs failure remains internal",
			formatErr:         errors.New("mkfs failed"),
			expectedCode:      codes.Internal,
			expectedCommands:  []string{"blkid", "mkfs.xfs"},
			expectedReadCalls: 1,
		},
		{
			name:             "read-only existing filesystem skips fsck",
			observedFormat:   "xfs",
			formatAtMount:    "xfs",
			mountFlags:       []string{mountOptionReadOnly},
			expectedCode:     codes.OK,
			expectedCommands: []string{"blkid"},
			expectedMounted:  true,
		},
		{
			name:             "read-only empty device keeps existing error",
			mountFlags:       []string{mountOptionReadOnly},
			expectedCode:     codes.Internal,
			expectedCommands: []string{"blkid"},
		},
		{
			name:            "already staged volume is idempotent",
			expectedCode:    codes.OK,
			expectedMounted: true,
			preMounted:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			devicePath := filepath.Join(dir, "device")
			if err := os.WriteFile(devicePath, make([]byte, deviceProbeSize), 0600); err != nil {
				t.Fatal(err)
			}
			stagingTargetPath := filepath.Join(dir, "stage")
			if err := os.MkdirAll(stagingTargetPath, 0750); err != nil {
				t.Fatal(err)
			}

			var mountPoints []mount.MountPoint
			if tc.preMounted {
				mountPoints = []mount.MountPoint{{Device: devicePath, Path: stagingTargetPath, Type: "xfs"}}
			}
			fakeMounter := mount.NewFakeMounter(mountPoints)
			exec := &stageMountExec{
				formats:   []string{tc.formatAtMount},
				formatErr: tc.formatErr,
			}
			formatExec := &forcedParamsOsExec{
				exec: exec,
				cmdParamMapping: map[string]string{
					"mkfs.xfs": "-ssize=4096 -bsize=4096",
				},
			}
			mounter := mount.NewSafeFormatAndMount(fakeMounter, formatExec)
			readCalls := 0
			checkReadable := func(string) error {
				readCalls++
				return tc.readErr
			}
			ns := &NodeServer{log: logrus.NewEntry(logrus.New())}

			err := ns.nodeStageMountVolume(
				"vol",
				devicePath,
				stagingTargetPath,
				"xfs",
				tc.observedFormat,
				tc.mountFlags,
				checkReadable,
				mounter,
			)

			if status.Code(err) != tc.expectedCode {
				t.Errorf("code = %v, want %v; err=%v", status.Code(err), tc.expectedCode, err)
			}
			var commandNames []string
			for _, command := range exec.commands {
				commandNames = append(commandNames, filepath.Base(command.name))
			}
			if !slices.Equal(commandNames, tc.expectedCommands) {
				t.Errorf("commands = %v, want %v", commandNames, tc.expectedCommands)
			}
			if readCalls != tc.expectedReadCalls {
				t.Errorf("readability check calls = %v, want %v", readCalls, tc.expectedReadCalls)
			}
			mountPoints, _ = fakeMounter.List()
			if mounted := len(mountPoints) != 0; mounted != tc.expectedMounted {
				t.Errorf("mounted = %v, want %v", mounted, tc.expectedMounted)
			}
			if tc.expectMkfsParams {
				var mkfsArgs []string
				for _, command := range exec.commands {
					if filepath.Base(command.name) == "mkfs.xfs" {
						mkfsArgs = command.args
						break
					}
				}
				expectedArgs := []string{"-ssize=4096", "-bsize=4096", "-f", devicePath}
				if !slices.Equal(mkfsArgs, expectedArgs) {
					t.Errorf("mkfs args = %v, want %v", mkfsArgs, expectedArgs)
				}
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

func TestCanFormatEncryptedVolume(t *testing.T) {
	sharedBlock := &longhornclient.Volume{
		SharedBlock: true,
		Controllers: []longhornclient.Controller{{HostId: "node-a"}, {HostId: "node-b"}},
	}
	for _, tc := range []struct {
		name     string
		volume   *longhornclient.Volume
		nodeID   string
		expected bool
	}{
		{name: "shared block primary node", volume: sharedBlock, nodeID: "node-a", expected: true},
		{name: "shared block secondary node", volume: sharedBlock, nodeID: "node-b", expected: false},
		{name: "shared block without controller", volume: &longhornclient.Volume{SharedBlock: true}, nodeID: "node-a", expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if actual := canFormatEncryptedVolume(tc.volume, tc.nodeID); actual != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, actual)
			}
		})
	}
}
