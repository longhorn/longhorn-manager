package api

import (
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
	"github.com/longhorn/types/pkg/generated/spdkrpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

var (
	dataEngines = map[string]string{
		"DATA_ENGINE_V1":    "v1",
		"DATA_ENGINE_V2":    "v2",
		"DATA_ENGINE_LOCAL": "local",
	}
)

type InstanceProcessSpec struct {
	Binary string   `json:"binary"`
	Args   []string `json:"args"`
}

type Instance struct {
	Name           string         `json:"name"`
	Type           string         `json:"type"`
	DataEngine     string         `json:"dataEngine"`
	PortCount      int32          `json:"portCount"`
	PortArgs       []string       `json:"portArgs"`
	InstanceStatus InstanceStatus `json:"instanceStatus"`
	Deleted        bool           `json:"deleted"`

	InstanceProccessSpec *InstanceProcessSpec

	// Deprecated: replaced by DataEngine.
	BackendStoreDriver string `json:"backendStoreDriver"`
}

func RPCToInstance(obj *rpc.InstanceResponse) *Instance {
	instance := &Instance{
		Name: obj.Spec.Name,
		Type: obj.Spec.Type,
		//lint:ignore SA1019 replaced with DataEngine
		BackendStoreDriver: obj.Spec.BackendStoreDriver.String(), // nolint: staticcheck
		DataEngine:         dataEngines[obj.Spec.DataEngine.String()],
		PortCount:          obj.Spec.PortCount,
		PortArgs:           obj.Spec.PortArgs,
		InstanceStatus:     RPCToInstanceStatus(obj.Status),
	}

	if obj.Spec.ProcessInstanceSpec != nil {
		instance.InstanceProccessSpec = &InstanceProcessSpec{
			Binary: obj.Spec.ProcessInstanceSpec.Binary,
			Args:   obj.Spec.ProcessInstanceSpec.Args,
		}
	}

	return instance
}

func RPCToInstanceList(obj *rpc.InstanceListResponse) map[string]*Instance {
	ret := map[string]*Instance{}
	for name, p := range obj.Instances {
		ret[name] = RPCToInstance(p)
	}
	return ret
}

type InstanceStatus struct {
	State                  string                      `json:"state"`
	ErrorMsg               string                      `json:"errorMsg"`
	Conditions             map[string]bool             `json:"conditions"`
	PortStart              int32                       `json:"portStart"`
	PortEnd                int32                       `json:"portEnd"`
	TargetPortStart        int32                       `json:"targetPortStart"`
	TargetPortEnd          int32                       `json:"targetPortEnd"`
	StandbyTargetPortStart int32                       `json:"standbyTargetPortStart"`
	StandbyTargetPortEnd   int32                       `json:"standbyTargetPortEnd"`
	UblkID                 int32                       `json:"ublk_id"`
	UUID                   string                      `json:"uuid"`
	Endpoint               string                      `json:"endpoint"`
	Frontend               string                      `json:"frontend"`
	ActivePath             string                      `json:"activePath"`
	PreferredPath          string                      `json:"preferredPath"`
	Paths                  []EngineFrontendNvmeTCPPath `json:"paths"`
	// Reservation is set for a shared block engine if its persisted NVMe
	// reservation state is known.
	Reservation *ReservationState `json:"reservation,omitempty"`
}

type EngineFrontendNvmeTCPPath struct {
	TargetIP   string `json:"targetIP"`
	TargetPort int32  `json:"targetPort"`
	EngineName string `json:"engineName"`
	NQN        string `json:"nqn"`
	NGUID      string `json:"nguid"`
	ANAState   string `json:"anaState"`
}

func RPCToInstanceStatus(obj *rpc.InstanceStatus) InstanceStatus {
	paths := make([]EngineFrontendNvmeTCPPath, 0, len(obj.Paths))
	for _, path := range obj.Paths {
		if path == nil {
			continue
		}
		paths = append(paths, EngineFrontendNvmeTCPPath{
			TargetIP:   path.TargetIp,
			TargetPort: path.TargetPort,
			EngineName: path.EngineName,
			NQN:        path.Nqn,
			NGUID:      path.Nguid,
			ANAState:   path.AnaState,
		})
	}

	return InstanceStatus{
		State:                  obj.State,
		ErrorMsg:               obj.ErrorMsg,
		Conditions:             obj.Conditions,
		PortStart:              obj.PortStart,
		PortEnd:                obj.PortEnd,
		TargetPortStart:        obj.TargetPortStart,
		TargetPortEnd:          obj.TargetPortEnd,
		StandbyTargetPortStart: obj.StandbyTargetPortStart,
		StandbyTargetPortEnd:   obj.StandbyTargetPortEnd,
		UblkID:                 obj.UblkId,
		UUID:                   obj.Uuid,
		Endpoint:               obj.Endpoint,
		Frontend:               obj.Frontend,
		ActivePath:             obj.ActivePath,
		PreferredPath:          obj.PreferredPath,
		Paths:                  paths,
		Reservation:            RPCToReservationState(obj.Reservation),
	}
}

type InstanceStream struct {
	stream rpc.InstanceService_InstanceWatchClient
}

func NewInstanceStream(stream rpc.InstanceService_InstanceWatchClient) *InstanceStream {
	return &InstanceStream{
		stream,
	}
}

func (s *InstanceStream) Recv() (*emptypb.Empty, error) {
	return s.stream.Recv()
}

type ReplicaStream struct {
	stream spdkrpc.SPDKService_ReplicaWatchClient
}

func NewReplicaStream(stream spdkrpc.SPDKService_ReplicaWatchClient) *ReplicaStream {
	return &ReplicaStream{
		stream,
	}
}

func (s *ReplicaStream) Recv() (*emptypb.Empty, error) {
	return s.stream.Recv()
}

type EngineStream struct {
	stream spdkrpc.SPDKService_EngineWatchClient
}

func NewEngineStream(stream spdkrpc.SPDKService_EngineWatchClient) *EngineStream {
	return &EngineStream{
		stream,
	}
}

func (s *EngineStream) Recv() (*emptypb.Empty, error) {
	return s.stream.Recv()
}

func NewLogStream(stream rpc.ProcessManagerService_ProcessLogClient) *LogStream {
	return &LogStream{
		stream,
	}
}

type LogStream struct {
	stream rpc.ProcessManagerService_ProcessLogClient
}

func (s *LogStream) Recv() (string, error) {
	resp, err := s.stream.Recv()
	if err != nil {
		return "", err
	}
	return resp.Line, nil
}

// ReservationState is the NVMe reservation state of a shared block volume
// namespace that persists through power loss.
type ReservationState struct {
	// Epoch identifies the generation of the state. It changes when the engine
	// of the volume moves to another node.
	Epoch        uint64                  `json:"epoch"`
	Type         uint32                  `json:"type"`
	HolderKey    uint64                  `json:"holderKey"`
	HolderHostID string                  `json:"holderHostID"`
	Registrants  []ReservationRegistrant `json:"registrants"`
	// VolumeUID identifies the lifetime of the volume. It is set only when the
	// state is restored.
	VolumeUID string `json:"volumeUID,omitempty"`
}

type ReservationRegistrant struct {
	Key    uint64 `json:"key"`
	HostID string `json:"hostID"`
}

func RPCToReservationState(obj *rpc.InstanceReservationState) *ReservationState {
	if obj == nil {
		return nil
	}
	res := &ReservationState{
		Epoch:        obj.Epoch,
		Type:         obj.Type,
		HolderKey:    obj.HolderKey,
		HolderHostID: obj.HolderHostId,
		Registrants:  make([]ReservationRegistrant, 0, len(obj.Registrants)),
		VolumeUID:    obj.VolumeUid,
	}
	for _, reg := range obj.Registrants {
		res.Registrants = append(res.Registrants, ReservationRegistrant{Key: reg.Key, HostID: reg.HostId})
	}
	return res
}

func ReservationStateToRPC(state *ReservationState) *rpc.InstanceReservationState {
	if state == nil {
		return nil
	}
	res := &rpc.InstanceReservationState{
		Epoch:        state.Epoch,
		Type:         state.Type,
		HolderKey:    state.HolderKey,
		HolderHostId: state.HolderHostID,
		Registrants:  make([]*rpc.InstanceReservationRegistrant, 0, len(state.Registrants)),
		VolumeUid:    state.VolumeUID,
	}
	for _, reg := range state.Registrants {
		res.Registrants = append(res.Registrants, &rpc.InstanceReservationRegistrant{Key: reg.Key, HostId: reg.HostID})
	}
	return res
}
