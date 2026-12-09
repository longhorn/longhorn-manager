package csi

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"

	"k8s.io/mount-utils"

	corev1 "k8s.io/api/core/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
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

type fakeVolumeOperations struct {
	longhornclient.VolumeOperations
	volume *longhornclient.Volume
}

func (f *fakeVolumeOperations) ById(string) (*longhornclient.Volume, error) {
	return f.volume, nil
}

type fakeSettingOperations struct {
	longhornclient.SettingOperations
	value string
}

func (f *fakeSettingOperations) ById(id string) (*longhornclient.Setting, error) {
	return &longhornclient.Setting{Name: id, Value: f.value}, nil
}

func TestNodeUnstageVolumeUnmountsInStageMountNamespace(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		volume                *longhornclient.Volume
		endpointNetwork       string
		hostUtabTargets       bool // the host's utab lists the staging path
		wantNsmounterUnmounts bool
	}{
		{
			name:                  "volume not found but the host utab lists the staging path",
			hostUtabTargets:       true,
			wantNsmounterUnmounts: true,
		},
		{
			name:                  "RWX volume staged in the plugin container but the host utab lists the staging path",
			volume:                &longhornclient.Volume{AccessMode: string(longhorn.AccessModeReadWriteMany)},
			endpointNetwork:       "kube-system/rwx-net",
			hostUtabTargets:       true,
			wantNsmounterUnmounts: true,
		},
		{
			name:                  "RWX volume staged through nsmounter",
			volume:                &longhornclient.Volume{AccessMode: string(longhorn.AccessModeReadWriteMany)},
			wantNsmounterUnmounts: true,
		},
		{
			name:            "RWX volume staged in the plugin container with endpoint network set",
			volume:          &longhornclient.Volume{AccessMode: string(longhorn.AccessModeReadWriteMany)},
			endpointNetwork: "kube-system/rwx-net",
		},
		{
			name:   "RWO volume",
			volume: &longhornclient.Volume{AccessMode: string(longhorn.AccessModeReadWriteOnce)},
		},
		{
			name:   "migratable volume",
			volume: &longhornclient.Volume{AccessMode: string(longhorn.AccessModeReadWriteMany), Migratable: true},
		},
		{
			name: "volume not found",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stagingTargetPath := filepath.Join(dir, "globalmount")
			if err := os.Mkdir(stagingTargetPath, 0755); err != nil {
				t.Fatal(err)
			}
			calls := filepath.Join(dir, "nsmounter-calls")
			fakeNsmounter := filepath.Join(dir, "nsmounter")
			utab := ""
			if tc.hostUtabTargets {
				utab = "SRC=10.0.0.1:/vol TARGET=" + stagingTargetPath + " ROOT=/ OPTS=rw\n"
			}
			utabFile := filepath.Join(dir, "utab")
			if err := os.WriteFile(utabFile, []byte(utab), 0644); err != nil {
				t.Fatal(err)
			}
			script := "#!/bin/sh\n[ \"$1\" = \"cat\" ] && exec cat " + utabFile + "\necho \"$@\" >> " + calls + "\n"
			if err := os.WriteFile(fakeNsmounter, []byte(script), 0755); err != nil {
				t.Fatal(err)
			}
			oldNsmounterPath := nsmounterPath
			nsmounterPath = fakeNsmounter
			t.Cleanup(func() { nsmounterPath = oldNsmounterPath })

			ns := &NodeServer{
				log: logrus.NewEntry(logrus.New()),
				apiClient: &longhornclient.RancherClient{
					Volume:  &fakeVolumeOperations{volume: tc.volume},
					Setting: &fakeSettingOperations{value: tc.endpointNetwork},
				},
			}

			// The result depends on whether the test may run umount, so only the nsmounter calls are checked.
			_, _ = ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{
				VolumeId:          "vol",
				StagingTargetPath: stagingTargetPath,
			})

			got, err := os.ReadFile(calls)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			want := ""
			if tc.wantNsmounterUnmounts {
				want = "umount " + stagingTargetPath + "\n"
			}
			if string(got) != want {
				t.Errorf("nsmounter calls = %q, want %q", got, want)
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
