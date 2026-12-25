package csi

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The fakes answer one call each, so a test can tell a registered service
// from a missing one, which answers Unimplemented.
type fakeControllerServer struct {
	csi.UnimplementedControllerServer
}

func (fakeControllerServer) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{}, nil
}

type fakeNodeServer struct {
	csi.UnimplementedNodeServer
}

func (fakeNodeServer) NodePublishVolume(context.Context, *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	return &csi.NodePublishVolumeResponse{}, nil
}

func TestPluginServersKeepNodeServiceOffControllerSocket(t *testing.T) {
	gid := socketTestGroupID(t)
	dir := t.TempDir()
	socketPath := filepath.Join(dir, DefaultCSISocketFileName)
	controllerSocketPath := filepath.Join(dir, DefaultCSIControllerSocketFileName)

	// A plain listener shows the mode and group a new socket gets from this
	// process's umask and group, which csi.sock must keep.
	reference, err := net.Listen("unix", filepath.Join(dir, "reference.sock"))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, reference.Close())
	})

	groupControllerServer, err := NewGroupControllerServer(false)
	require.NoError(t, err)
	servers := startPluginServers("unix://"+socketPath, "unix://"+controllerSocketPath, gid,
		NewIdentityServer("driver.example.com", "test", false), fakeControllerServer{}, fakeNodeServer{}, groupControllerServer)
	t.Cleanup(servers.ForceStop)

	conn := dialSocket(t, socketPath)
	controllerConn := dialSocket(t, controllerSocketPath)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The servers listen asynchronously; wait for them rather than failing the first dial.
	info, err := csi.NewIdentityClient(controllerConn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)
	assert.Equal(t, "driver.example.com", info.GetName())

	_, err = csi.NewControllerClient(controllerConn).ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
	assert.NoError(t, err, "controller service on the controller socket")
	_, err = csi.NewGroupControllerClient(controllerConn).GroupControllerGetCapabilities(ctx, &csi.GroupControllerGetCapabilitiesRequest{})
	assert.NoError(t, err, "group controller service on the controller socket")

	publish := &csi.NodePublishVolumeRequest{VolumeId: "volume", StagingTargetPath: "/staging", TargetPath: "/target"}
	_, err = csi.NewNodeClient(controllerConn).NodePublishVolume(ctx, publish)
	assert.Equal(t, codes.Unimplemented, status.Code(err), "NodePublishVolume on the controller socket: %v", err)
	_, err = csi.NewNodeClient(conn).NodePublishVolume(ctx, publish, grpc.WaitForReady(true))
	assert.NoError(t, err, "NodePublishVolume on csi.sock")

	assert.Equal(t, socketAccess{mode: os.ModeSocket | 0660, gid: gid}, getSocketAccess(t, controllerSocketPath))
	assert.Equal(t, getSocketAccess(t, reference.Addr().String()), getSocketAccess(t, socketPath), "csi.sock access")
}

func TestPluginServersStopTogether(t *testing.T) {
	tests := []struct {
		name string
		stop func(*pluginServers)
	}{
		{name: "csi.sock stops", stop: func(p *pluginServers) { p.server.ForceStop() }},
		{name: "controller socket stops", stop: func(p *pluginServers) { p.controllerServer.ForceStop() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			socketPath := filepath.Join(dir, DefaultCSISocketFileName)
			controllerSocketPath := filepath.Join(dir, DefaultCSIControllerSocketFileName)

			groupControllerServer, err := NewGroupControllerServer(false)
			require.NoError(t, err)
			// The process's own group: any user may give its socket to it.
			servers := startPluginServers("unix://"+socketPath, "unix://"+controllerSocketPath, os.Getegid(),
				NewIdentityServer("driver.example.com", "test", false), fakeControllerServer{}, fakeNodeServer{}, groupControllerServer)
			t.Cleanup(servers.ForceStop)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for _, path := range []string{socketPath, controllerSocketPath} {
				_, err := csi.NewIdentityClient(dialSocket(t, path)).Probe(ctx, &csi.ProbeRequest{}, grpc.WaitForReady(true))
				require.NoError(t, err, "probe on %s before the stop", path)
			}

			stopped := make(chan struct{})
			go func() {
				servers.Wait()
				close(stopped)
			}()
			tt.stop(servers)

			select {
			case <-stopped:
			case <-time.After(10 * time.Second):
				t.Fatal("Wait did not return: the other server kept serving after one stopped")
			}
		})
	}
}

func dialSocket(t *testing.T, path string) *grpc.ClientConn {
	conn, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, conn.Close())
	})
	return conn
}

type socketAccess struct {
	mode os.FileMode
	gid  int
}

func getSocketAccess(t *testing.T, path string) socketAccess {
	info, err := os.Stat(path)
	require.NoError(t, err)
	stat, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	return socketAccess{mode: info.Mode(), gid: int(stat.Gid)}
}

// socketTestGroupID returns a group other than the test process's own that
// the process may give its socket to, so the test notices if the server
// leaves the socket with its creator's group.
func socketTestGroupID(t *testing.T) int {
	if os.Geteuid() == 0 {
		return CSISidecarGroupID
	}
	groups, err := os.Getgroups()
	require.NoError(t, err)
	for _, gid := range groups {
		if gid != os.Getegid() {
			return gid
		}
	}
	t.Skip("needs root or a supplementary group to change the socket's group")
	return 0
}
