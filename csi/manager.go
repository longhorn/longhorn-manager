package csi

import (
	"time"

	"github.com/cockroachdb/errors"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/sirupsen/logrus"

	longhornclient "github.com/longhorn/longhorn-manager/client"
)

type Manager struct {
	ids *IdentityServer
	ns  *NodeServer
	cs  *ControllerServer
	gcs *GroupControllerServer
}

// It can take up to 10s for each try. So total retry time would be 180s
const rancherClientInitMaxRetry = 18

func init() {}

func GetCSIManager() *Manager {
	return &Manager{}
}

func (m *Manager) Run(driverName, nodeID, endpoint, controllerEndpoint, identityVersion, managerURL string, volumeGroupSnapshotEnabled bool) error {
	logrus.Infof("CSI Driver: %v version: %v, manager URL %v, volume group snapshot enabled %v", driverName, identityVersion, managerURL, volumeGroupSnapshotEnabled)

	// Longhorn API Client
	clientOpts := &longhornclient.ClientOpts{Url: managerURL}
	apiClient, err := initRancherClient(clientOpts)
	if err != nil {
		return err
	}

	// Create GRPC servers
	m.ids = NewIdentityServer(driverName, identityVersion, volumeGroupSnapshotEnabled)
	m.ns, err = NewNodeServer(apiClient, nodeID)
	if err != nil {
		return errors.Wrap(err, "Failed to create CSI node server ")
	}

	m.cs, err = NewControllerServer(apiClient, nodeID)
	if err != nil {
		return errors.Wrap(err, "failed to create CSI controller server")
	}

	m.gcs, err = NewGroupControllerServer(volumeGroupSnapshotEnabled)
	if err != nil {
		return errors.Wrap(err, "failed to create CSI group controller server")
	}

	servers := startPluginServers(endpoint, controllerEndpoint, CSISidecarGroupID, m.ids, m.cs, m.ns, m.gcs)
	servers.Wait()

	return errors.New("CSI gRPC servers stopped")
}

// pluginServers serves the plugin on two endpoints. The main endpoint serves
// every service from a root-only socket, for kubelet and the sidecars in the
// plugin pod. The controller sidecars run as non-root members of a group and
// connect to the controller endpoint, which gives that group the identity,
// controller and group controller services but not the node service.
type pluginServers struct {
	server           *NonBlockingGRPCServer
	controllerServer *NonBlockingGRPCServer
}

func startPluginServers(endpoint, controllerEndpoint string, controllerGroupID int, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer, gcs *GroupControllerServer) *pluginServers {
	server := NewNonBlockingGRPCServer()
	server.Start(endpoint, ids, cs, ns, gcs)

	controllerServer := NewNonBlockingGRPCServer(WithSocketGroup(controllerGroupID))
	controllerServer.Start(controllerEndpoint, ids, cs, nil, gcs)

	return &pluginServers{
		server:           server,
		controllerServer: controllerServer,
	}
}

// Wait returns once both servers have stopped. When one stops, it stops the
// other, so the plugin exits and restarts with both endpoints rather than
// running on with one.
func (p *pluginServers) Wait() {
	stopped := make(chan struct{}, 2)
	go func() {
		p.server.Wait()
		stopped <- struct{}{}
	}()
	go func() {
		p.controllerServer.Wait()
		stopped <- struct{}{}
	}()

	<-stopped
	p.ForceStop()
	<-stopped
}

func (p *pluginServers) ForceStop() {
	p.server.ForceStop()
	p.controllerServer.ForceStop()
}

func initRancherClient(clientOpts *longhornclient.ClientOpts) (*longhornclient.RancherClient, error) {
	var lastErr error

	for i := 0; i < rancherClientInitMaxRetry; i++ {
		apiClient, err := longhornclient.NewRancherClient(clientOpts)
		if err == nil {
			return apiClient, nil
		}
		logrus.Warnf("Failed to initialize Longhorn API client %v. Retrying", err)
		lastErr = err
		time.Sleep(time.Second)
	}

	return nil, errors.Wrap(lastErr, "Failed to initialize Longhorn API client")
}
