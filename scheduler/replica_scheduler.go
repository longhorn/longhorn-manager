package scheduler

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"github.com/longhorn/go-common-libs/multierr"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	FailedReplicaMaxRetryCount = 5

	// rebalanceWeightAlpha controls the weighting between absolute and ratio imbalance
	// when computing the hybrid balance score for replica scheduling.
	// - 1.0 means only absolute imbalance is considered (difference in usable bytes).
	// - 0.0 means only ratio imbalance is considered (difference in usable/total ratio).
	// - Values between 0 and 1 blend both metrics.
	rebalanceWeightAlpha = 1.0
)

type ReplicaScheduler struct {
	ds *datastore.DataStore

	// Required for unit testing.
	nowHandler func() time.Time
}

type Disk struct {
	longhorn.DiskSpec
	*longhorn.DiskStatus
	NodeID string
}

type DiskSchedulingInfo struct {
	DiskUUID                   string
	StorageAvailable           int64
	StorageMaximum             int64
	StorageReserved            int64
	StorageScheduled           int64
	OverProvisioningPercentage int64
	MinimalAvailablePercentage int64
}

func NewReplicaScheduler(ds *datastore.DataStore) *ReplicaScheduler {
	rcScheduler := &ReplicaScheduler{
		ds: ds,

		// Required for unit testing.
		nowHandler: time.Now,
	}
	return rcScheduler
}

// ScheduleReplica will return (nil, nil) for unschedulable replica
func (rcs *ReplicaScheduler) ScheduleReplica(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume) (*longhorn.Replica, multierr.MultiError) {
	errs := multierr.NewMultiError()

	// only called when replica is starting for the first time
	if replica.Spec.NodeID != "" {
		errs.Append(longhorn.ErrorReplicaScheduleReplicaAlreadyScheduled,
			fmt.Errorf("replica %v has already been scheduled to node %v", replica.Name, replica.Spec.NodeID))
		return nil, errs
	}

	// not to schedule a replica failed and unused before.
	if replica.Spec.HealthyAt == "" && replica.Spec.FailedAt != "" {
		errs.Append(longhorn.ErrorReplicaScheduleUnusedFailedReplicaIsNotSupported,
			fmt.Errorf("failed replica %v cannot be scheduled because it has not been used before", replica.Name))
		return nil, errs
	}

	diskCandidates, volumeAntiAffinity, errs := rcs.findDiskCandidatesWithVolumeAntiAffinity(replica, replicas, volume)
	// there's no disk that fit for current replica
	if len(diskCandidates) == 0 {
		return nil, errs
	}

	// If data locality is set to best-effort, try to schedule at least one replica on the local node.
	if volume.Spec.DataLocality == longhorn.DataLocalityBestEffort {
		rcs.scheduleReplicaToDiskOnLocalNode(replica, replicas, volume, diskCandidates)
	}

	// Data locality is not best-effort, or a local replica already exists, or there are no valid disk candidates on the local node.
	if replica.Spec.NodeID == "" {
		rcs.scheduleReplicaToDisk(replica, diskCandidates)
	}

	if volumeAntiAffinity != nil && volumeAntiAffinity.preferredReplicas[replica.Spec.NodeID] > 0 {
		logrus.Infof("Scheduled replica %v of volume %v to node %v, which holds %v replicas of volumes related through a preferred volume anti-affinity term",
			replica.Name, volume.Name, replica.Spec.NodeID, volumeAntiAffinity.preferredReplicas[replica.Spec.NodeID])
	}

	return replica, nil
}

// If no replicas are scheduled on the local node, try to schedule one there.
// The local node refers to the node where the volume is attached.
func (rcs *ReplicaScheduler) scheduleReplicaToDiskOnLocalNode(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume, diskCandidates map[string]*Disk) {
	localNodeID := volume.Spec.NodeID
	if localNodeID == "" {
		logrus.Warnf("Failed to schedule replica %s on local node because volume %s is not attached", replica.Name, volume.Name)
		return
	}
	// See if any healthy replicas are already scheduled on the local node.
	for _, r := range replicas {
		if r.Spec.NodeID == localNodeID && r.Spec.FailedAt == "" {
			return
		}
	}
	// No replicas found on the local node, so try to schedule this replica on the local node.
	diskCandidatesOnLocalNode := map[string]*Disk{}
	for diskName, disk := range diskCandidates {
		if disk.NodeID == localNodeID {
			diskCandidatesOnLocalNode[diskName] = disk
		}
	}
	if len(diskCandidatesOnLocalNode) > 0 {
		rcs.scheduleReplicaToDisk(replica, diskCandidatesOnLocalNode)
	}
}

// FindDiskCandidates identifies suitable disks on eligible nodes for the replica.
//
// Parameters:
// - replica: The replica for which to find disk candidates.
// - replicas: The map of existing replicas.
// - volume: The volume associated with the replica.
//
// Returns:
// - Map of disk candidates (disk UUID to Disk).
// - MultiError for non-fatal errors encountered.
func (rcs *ReplicaScheduler) FindDiskCandidates(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume) (map[string]*Disk, multierr.MultiError) {
	diskCandidates, _, errs := rcs.findDiskCandidatesWithVolumeAntiAffinity(replica, replicas, volume)
	return diskCandidates, errs
}

// findDiskCandidatesWithVolumeAntiAffinity also returns the volume
// anti-affinity applied to the candidates, or nil when none was applied.
func (rcs *ReplicaScheduler) findDiskCandidatesWithVolumeAntiAffinity(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume) (map[string]*Disk, *volumeAntiAffinity, multierr.MultiError) {
	volumeAntiAffinity, err := rcs.getVolumeAntiAffinity(replica, volume)
	if err != nil {
		errs := multierr.NewMultiError()
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get volume anti-affinity for scheduling replica %v", replica.Name))
		return nil, nil, errs
	}
	if volumeAntiAffinity != nil && isLocalReplicaWanted(replicas, volume) {
		diskCandidates, errs := rcs.findDiskCandidates(replica, replicas, volume, nil)
		if hasDiskOnNode(diskCandidates, volume.Spec.NodeID) {
			return diskCandidates, nil, errs
		}
	}
	diskCandidates, errs := rcs.findDiskCandidates(replica, replicas, volume, volumeAntiAffinity)
	return diskCandidates, volumeAntiAffinity, errs
}

func (rcs *ReplicaScheduler) findDiskCandidates(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume, volumeAntiAffinity *volumeAntiAffinity) (map[string]*Disk, multierr.MultiError) {
	errs := multierr.NewMultiError()

	nodes, err := rcs.ListSchedulableNodes(volume.Spec.DataEngine)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to list schedulable nodes for scheduling replica %v", replica.Name))
		return nil, errs
	}

	linkedClone := volume.Spec.CloneMode == longhorn.CloneModeLinkedClone
	srcNodeDiskMap := map[string]map[string]struct{}{}
	if linkedClone {
		var err error
		srcNodeDiskMap, err = rcs.buildLinkedCloneSrcNodeDiskMap(replica, volume)
		if err != nil {
			errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
				errors.Wrapf(err, "failed to build src node disk map for linked-clone replica %v", replica.Name))
			return nil, errs
		}
		for nodeName := range nodes {
			if _, ok := srcNodeDiskMap[nodeName]; !ok {
				delete(nodes, nodeName)
			}
		}
		if len(nodes) == 0 {
			errs.Append(longhorn.ErrorReplicaScheduleLinkedCloneNotSatisfied,
				fmt.Errorf("failed to find schedulable nodes for linked-clone replica %v", replica.Name))
			return nil, errs
		}
	}

	nodeCandidates, errs := rcs.getNodeCandidates(nodes, replica, volume)

	if len(nodeCandidates) == 0 {
		return nil, errs
	}

	nodeDisksMap := map[string]map[string]struct{}{}
	for _, node := range nodeCandidates {
		disks := map[string]struct{}{}
		for diskName, diskStatus := range node.Status.DiskStatus {
			diskSpec, exists := node.Spec.Disks[diskName]
			if !exists {
				continue
			}
			if !diskSpec.AllowScheduling || diskSpec.EvictionRequested {
				continue
			}
			if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Status != longhorn.ConditionStatusTrue {
				continue
			}
			if linkedClone {
				if _, ok := srcNodeDiskMap[node.Name][diskStatus.DiskUUID]; !ok {
					continue // only disks hosting a source replica
				}
			}
			disks[diskStatus.DiskUUID] = struct{}{}
		}
		nodeDisksMap[node.Name] = disks
	}

	return rcs.getDiskCandidates(nodeCandidates, nodeDisksMap, replicas, volume, true, false, volumeAntiAffinity)
}

// buildLinkedCloneSrcNodeDiskMap returns a map of nodeID → diskID for healthy
// source replicas that a linked-clone replica may co-locate with.
// If LinkedCloneSrcReplicaName is set, only that replica's node+disk is returned
// (hard constraint). Otherwise all healthy src volume replicas are returned.
func (rcs *ReplicaScheduler) buildLinkedCloneSrcNodeDiskMap(replica *longhorn.Replica, volume *longhorn.Volume) (map[string]map[string]struct{}, error) {
	if replica.Spec.LinkedCloneSrcReplicaName != "" {
		srcReplica, err := rcs.ds.GetReplicaRO(replica.Spec.LinkedCloneSrcReplicaName)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get source replica %v for linked-clone replica %v",
				replica.Spec.LinkedCloneSrcReplicaName, replica.Name)
		}
		if srcReplica.Spec.NodeID == "" || srcReplica.Spec.DiskID == "" ||
			srcReplica.Spec.FailedAt != "" || srcReplica.Spec.HealthyAt == "" ||
			srcReplica.Spec.EvictionRequested {
			return map[string]map[string]struct{}{}, nil
		}
		return map[string]map[string]struct{}{
			srcReplica.Spec.NodeID: {srcReplica.Spec.DiskID: {}},
		}, nil
	}

	srcVolName := types.GetVolumeName(volume.Spec.DataSource)
	srcRs, err := rcs.ds.ListVolumeReplicasRO(srcVolName)
	if err != nil {
		return nil, err
	}

	nodeDiskMap := map[string]map[string]struct{}{}
	for _, r := range srcRs {
		if r.Spec.NodeID != "" &&
			r.Spec.DiskID != "" &&
			r.Spec.FailedAt == "" &&
			r.Spec.HealthyAt != "" &&
			!r.Spec.EvictionRequested {
			if nodeDiskMap[r.Spec.NodeID] == nil {
				nodeDiskMap[r.Spec.NodeID] = map[string]struct{}{}
			}
			nodeDiskMap[r.Spec.NodeID][r.Spec.DiskID] = struct{}{}
		}
	}
	return nodeDiskMap, nil
}

func (rcs *ReplicaScheduler) getNodeCandidates(nodes map[string]*longhorn.Node, schedulingReplica *longhorn.Replica, volume *longhorn.Volume) (nodeCandidates map[string]*longhorn.Node, errs multierr.MultiError) {
	errs = multierr.NewMultiError()

	nodesUnderUpgrade := map[string]bool{}
	if types.IsDataEngineV2(schedulingReplica.Spec.DataEngine) {
		imuList, err := rcs.ds.ListInstanceManagerUpgradesRO()
		if err != nil {
			errs.Append(longhorn.ErrorReplicaScheduleNodeUnavailable,
				errors.Wrapf(err, "failed to list instance manager upgrades while scheduling replica %v", schedulingReplica.Name))
			return map[string]*longhorn.Node{}, errs
		} else {
			for _, imu := range imuList {
				// A pending IMU with a persisted plan is already detaching replicas.
				if imu.Status.State == longhorn.InstanceManagerUpgradeStateRelocatingEngines ||
					imu.Status.State == longhorn.InstanceManagerUpgradeStateWaitingForSourceIM ||
					imu.Status.State == longhorn.InstanceManagerUpgradeStateRestoringEngines ||
					(imu.Status.State == longhorn.InstanceManagerUpgradeStatePending && len(imu.Status.PlannedDetachedReplicas) > 0) {
					logrus.Debugf("Excluding node %v from replica scheduling because it has an active instance manager upgrade in state %v", imu.Spec.NodeID, imu.Status.State)
					nodesUnderUpgrade[imu.Spec.NodeID] = true
				}
			}
		}
	}

	// If the replica has a hard node affinity, filter nodes based on that.
	if schedulingReplica.Spec.HardNodeAffinity != "" {
		node, exist := nodes[schedulingReplica.Spec.HardNodeAffinity]
		if !exist {
			errs.Append(longhorn.ErrorReplicaScheduleHardNodeAffinityNotSatisfied,
				fmt.Errorf("node %v not found for hard node affinity %v", schedulingReplica.Spec.HardNodeAffinity, schedulingReplica.Spec.HardNodeAffinity))
			return map[string]*longhorn.Node{}, errs
		}
		nodes = map[string]*longhorn.Node{}
		nodes[schedulingReplica.Spec.HardNodeAffinity] = node
	}

	// If the volume has a topology requirement, replicas must be scheduled on a
	// node in one of its failure domains (the PV nodeAffinity terms — a node
	// must match at least one term). There is no fallback outside the
	// requirement: an empty candidate set fails scheduling. An empty
	// requirement leaves the volume unconstrained (existing behavior).
	if len(volume.Spec.TopologyRequirement) > 0 {
		matched := map[string]*longhorn.Node{}
		for nodeName, node := range nodes {
			if types.NodeMatchesTopologyRequirement(node, volume.Spec.TopologyRequirement) {
				matched[nodeName] = node
			}
		}
		if len(matched) == 0 {
			errs.Append(longhorn.ErrorReplicaScheduleTopologyNotSatisfied,
				fmt.Errorf("no node matches topology requirement %+v for scheduling replica %v", volume.Spec.TopologyRequirement, schedulingReplica.Name))
			return map[string]*longhorn.Node{}, errs
		}
		nodes = matched
	}

	if len(nodes) == 0 {
		errs.Append(longhorn.ErrorReplicaScheduleNodeUnavailable,
			fmt.Errorf("failed to find nodes for scheduling replica %v", schedulingReplica.Name))
		return map[string]*longhorn.Node{}, errs
	}

	// Find nodes that are ready and have a schedulable instance manager.
	nodeCandidates = map[string]*longhorn.Node{}
	for _, node := range nodes {
		log := logrus.WithField("node", node.Name)

		if types.IsDataEngineV2(schedulingReplica.Spec.DataEngine) {
			disabled, err := rcs.ds.IsV2DataEngineDisabledForNode(node.Name)
			if err != nil {
				log.WithError(err).Errorf("Failed to check if v2 data engine is disabled on node %v", node.Name)
				continue
			}
			if disabled {
				log.Debugf("Excluding node %v from candidates because v2 data engine is disabled on it", node.Name)
				continue
			}
		}

		// After a node reboot, it might be listed in the nodeInfo but its InstanceManager
		// is not ready. To prevent scheduling replicas on such nodes, verify the
		// InstanceManager's readiness before including it in the candidate list.
		if isReady, err := rcs.ds.CheckInstanceManagersReadiness(schedulingReplica.Spec.DataEngine, node.Name); !isReady {
			if err != nil {
				log = log.WithError(err)
			}
			log.Debugf("Excluding node in node candidates because instance manager on node is not ready")
			continue
		}

		if isReady, err := rcs.ds.CheckDataEngineImageReadiness(schedulingReplica.Spec.Image, schedulingReplica.Spec.DataEngine, node.Name); !isReady {
			if err != nil {
				log = log.WithError(err)
			}
			log.Debugf("Excluding node in node candidates because data engine image on node is not ready")
			continue
		}

		if types.IsDataEngineV2(schedulingReplica.Spec.DataEngine) {
			if nodesUnderUpgrade[node.Name] {
				log.Debugf("Excluding node %v from candidates because it has an active instance manager upgrade", node.Name)
				continue
			}
		}

		nodeCandidates[node.Name] = node
	}

	if len(nodeCandidates) == 0 {
		// The local engine's instance manager runs only on nodes with an lvm
		// disk, so the generic engine-image wording would point at the wrong
		// knob.
		scheduleErrorReason := longhorn.ErrorReplicaScheduleEngineImageNotReady
		if types.IsDataEngineLocal(schedulingReplica.Spec.DataEngine) {
			scheduleErrorReason = longhorn.ErrorReplicaScheduleLocalInstanceManagerNotReady
		}
		errs.Append(scheduleErrorReason,
			fmt.Errorf("no nodes found with a ready instance manager and a ready data engine image for scheduling replica %v", schedulingReplica.Name))
		return map[string]*longhorn.Node{}, errs
	}

	return nodeCandidates, errs
}

// getDiskCandidates returns a map of the most appropriate disks a replica can be scheduled to (assuming it can be
// scheduled at all). For example, consider a case in which there are two disks on nodes without a replica for a volume
// and two disks on nodes with a replica for the same volume. getDiskCandidates only returns the disks without a
// replica, even if the replica can legally be scheduled on all four disks.
// Some callers (e.g. CheckAndReuseFailedReplicas) do not consider a node or zone to be used if it contains a failed
// replica. ignoreFailedReplicas == true supports this use case.
func (rcs *ReplicaScheduler) getDiskCandidates(nodeInfo map[string]*longhorn.Node,
	nodeDisksMap map[string]map[string]struct{},
	replicas map[string]*longhorn.Replica,
	volume *longhorn.Volume,
	requireSchedulingCheck, ignoreFailedReplicas bool,
	volumeAntiAffinity *volumeAntiAffinity) (map[string]*Disk, multierr.MultiError) {

	errs := multierr.NewMultiError()

	biNodeSelector := []string{}
	biDiskSelector := []string{}
	if volume.Spec.BackingImage != "" {
		bi, err := rcs.ds.GetBackingImageRO(volume.Spec.BackingImage)
		if err != nil {
			errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
				errors.Wrapf(err, "failed to get backing image %v", volume.Spec.BackingImage))
			return map[string]*Disk{}, errs
		}
		biNodeSelector = bi.Spec.NodeSelector
		biDiskSelector = bi.Spec.DiskSelector
	}

	nodeSoftAntiAffinity, err := rcs.ds.GetSettingAsBool(types.SettingNameReplicaSoftAntiAffinity)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameReplicaSoftAntiAffinity))
		return map[string]*Disk{}, errs
	}

	if volume.Spec.ReplicaSoftAntiAffinity != longhorn.ReplicaSoftAntiAffinityDefault &&
		volume.Spec.ReplicaSoftAntiAffinity != "" {
		nodeSoftAntiAffinity = volume.Spec.ReplicaSoftAntiAffinity == longhorn.ReplicaSoftAntiAffinityEnabled
	}

	zoneSoftAntiAffinity, err := rcs.ds.GetSettingAsBool(types.SettingNameReplicaZoneSoftAntiAffinity)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameReplicaZoneSoftAntiAffinity))
		return map[string]*Disk{}, errs
	}
	if volume.Spec.ReplicaZoneSoftAntiAffinity != longhorn.ReplicaZoneSoftAntiAffinityDefault &&
		volume.Spec.ReplicaZoneSoftAntiAffinity != "" {
		zoneSoftAntiAffinity = volume.Spec.ReplicaZoneSoftAntiAffinity == longhorn.ReplicaZoneSoftAntiAffinityEnabled
	}

	diskSoftAntiAffinity, err := rcs.ds.GetSettingAsBool(types.SettingNameReplicaDiskSoftAntiAffinity)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameReplicaDiskSoftAntiAffinity))
		return map[string]*Disk{}, errs
	}
	if volume.Spec.ReplicaDiskSoftAntiAffinity != longhorn.ReplicaDiskSoftAntiAffinityDefault &&
		volume.Spec.ReplicaDiskSoftAntiAffinity != "" {
		diskSoftAntiAffinity = volume.Spec.ReplicaDiskSoftAntiAffinity == longhorn.ReplicaDiskSoftAntiAffinityEnabled
	}

	creatingNewReplicasForReplenishment := false
	if volume.Status.Robustness == longhorn.VolumeRobustnessDegraded {
		timeToReplacementReplica, _, err := rcs.timeToReplacementReplica(volume)
		if err != nil {
			errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
				errors.Wrap(err, "failed to get time until replica replacement"))
			return map[string]*Disk{}, errs
		}
		creatingNewReplicasForReplenishment = timeToReplacementReplica == 0
	}

	getDiskCandidatesFromNodes := func(nodes map[string]*longhorn.Node) (diskCandidates map[string]*Disk, multiError multierr.MultiError) {
		diskCandidates = map[string]*Disk{}
		filterErrs := multierr.NewMultiError()

		// Excluding the nodes of related volumes from each group, rather than
		// from the result, keeps the later groups open, such as another disk of
		// an evicting node.
		nodes = volumeAntiAffinity.filterNodes(nodes)
		for _, node := range nodes {
			diskCandidatesFromNode, filterNodeDiskErrs := rcs.filterNodeDisksForReplica(node, nodeDisksMap[node.Name], replicas,
				volume, requireSchedulingCheck, biDiskSelector)
			for k, v := range diskCandidatesFromNode {
				diskCandidates[k] = v
			}
			filterErrs.AppendMultiError(filterNodeDiskErrs)
		}
		diskCandidates = filterDisksWithMatchingReplicas(diskCandidates, replicas, diskSoftAntiAffinity, ignoreFailedReplicas)
		return volumeAntiAffinity.rankDisks(diskCandidates), filterErrs
	}

	allNodes, err := rcs.ds.ListNodesRO()
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrap(err, "failed to list nodes"))
		return map[string]*Disk{}, errs
	}
	allNodeInfo := make(map[string]*longhorn.Node, len(allNodes))
	for _, node := range allNodes {
		allNodeInfo[node.Name] = node
	}

	usedNodes, usedZones, onlyEvictingNodes, onlyEvictingZones := getCurrentNodesAndZones(replicas, nodeInfo,
		allNodeInfo, ignoreFailedReplicas, creatingNewReplicasForReplenishment)

	allowEmptyNodeSelectorVolume, err := rcs.ds.GetSettingAsBool(types.SettingNameAllowEmptyNodeSelectorVolume)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyNodeSelectorVolume))
		return map[string]*Disk{}, errs
	}

	replicaAutoBalance := rcs.ds.GetAutoBalancedReplicasSetting(volume, &logrus.Entry{})

	diskPressurePercentage, err := rcs.ds.GetSettingAsInt(types.SettingNameReplicaAutoBalanceDiskPressurePercentage)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameReplicaAutoBalanceDiskPressurePercentage))
		return map[string]*Disk{}, errs
	}

	unusedNodes := map[string]*longhorn.Node{}
	unusedNodesInUnusedZones := map[string]*longhorn.Node{}

	// Per https://github.com/longhorn/longhorn/issues/3076, if a replica is being evicted from one disk on a node, the
	// scheduler must be given the opportunity to schedule it to a different disk on the same node (if it meets other
	// requirements). Track nodes that are evicting all their replicas in case we can reuse one.
	unusedNodesAfterEviction := map[string]*longhorn.Node{}
	unusedNodesInUnusedZonesAfterEviction := map[string]*longhorn.Node{}

	for nodeName, node := range nodeInfo {
		// Filter Nodes. If the Nodes don't match the tags, don't bother marking them as candidates.
		if !types.IsSelectorsInTags(node.Spec.Tags, volume.Spec.NodeSelector, allowEmptyNodeSelectorVolume) {
			continue
		}
		// If the Nodes don't match the tags of the backing image of this volume,
		// don't schedule the replica on it because it will hang there
		if volume.Spec.BackingImage != "" {
			if !types.IsSelectorsInTags(node.Spec.Tags, biNodeSelector, allowEmptyNodeSelectorVolume) {
				continue
			}
		}

		if _, ok := usedNodes[nodeName]; !ok {
			unusedNodes[nodeName] = node
		} else if replicaAutoBalance == longhorn.ReplicaAutoBalanceBestEffort && diskPressurePercentage > 0 {
			// Under best-effort auto-balance with disk pressure rebalancing enabled,
			// check if this node has any disk under pressure. Only allow reusing nodes
			// that have disks under pressure for disk pressure rebalancing scenarios
			// (moving replicas between disks on the same node).
			//
			// Ref: https://github.com/longhorn/longhorn/issues/11189
			hasDiskUnderPressure := false
			for diskName, diskStatus := range node.Status.DiskStatus {
				diskSpec, exists := node.Spec.Disks[diskName]
				if !exists {
					continue
				}
				diskInfo, err := rcs.GetDiskSchedulingInfo(diskSpec, diskStatus)
				if err != nil {
					logrus.WithError(err).Debugf("Failed to get disk scheduling info for disk %v on node %v when checking disk pressure for auto-balance", diskName, nodeName)
					continue
				}
				if rcs.IsDiskUnderPressure(diskPressurePercentage, diskInfo) {
					hasDiskUnderPressure = true
					break
				}
			}
			if hasDiskUnderPressure {
				unusedNodes[nodeName] = node
			}
		}
		if onlyEvictingNodes[nodeName] {
			unusedNodesAfterEviction[nodeName] = node
			if onlyEvictingZones[node.Status.Zone] {
				unusedNodesInUnusedZonesAfterEviction[nodeName] = node
			} else if replicaAutoBalance == longhorn.ReplicaAutoBalanceBestEffort {
				unusedNodesInUnusedZonesAfterEviction[nodeName] = node
			}
		}
		if _, ok := usedZones[node.Status.Zone]; !ok {
			unusedNodesInUnusedZones[nodeName] = node
		}
	}

	// In all cases, we should try to use a disk on an unused node in an unused zone first. Don't bother considering
	// zoneSoftAntiAffinity and nodeSoftAntiAffinity settings if such disks are available.
	diskCandidates, filterErrs := getDiskCandidatesFromNodes(unusedNodesInUnusedZones)
	if len(diskCandidates) > 0 {
		return diskCandidates, nil
	}
	errs.AppendMultiError(filterErrs)

	switch {
	case !zoneSoftAntiAffinity && !nodeSoftAntiAffinity:
		fallthrough
	// Same as the above. If we cannot schedule two replicas in the same zone, we cannot schedule them on the same node.
	case !zoneSoftAntiAffinity && nodeSoftAntiAffinity:
		diskCandidates, filterErrs = getDiskCandidatesFromNodes(unusedNodesInUnusedZonesAfterEviction)
		if len(diskCandidates) > 0 {
			return diskCandidates, nil
		}
		errs.AppendMultiError(filterErrs)
	case zoneSoftAntiAffinity && !nodeSoftAntiAffinity:
		diskCandidates, filterErrs = getDiskCandidatesFromNodes(unusedNodes)
		if len(diskCandidates) > 0 {
			return diskCandidates, nil
		}
		errs.AppendMultiError(filterErrs)
		diskCandidates, filterErrs = getDiskCandidatesFromNodes(unusedNodesAfterEviction)
		if len(diskCandidates) > 0 {
			return diskCandidates, nil
		}
		errs.AppendMultiError(filterErrs)
	case zoneSoftAntiAffinity && nodeSoftAntiAffinity:
		diskCandidates, filterErrs = getDiskCandidatesFromNodes(unusedNodes)
		if len(diskCandidates) > 0 {
			return diskCandidates, nil
		}
		errs.AppendMultiError(filterErrs)
		diskCandidates, filterErrs = getDiskCandidatesFromNodes(usedNodes)
		if len(diskCandidates) > 0 {
			return diskCandidates, nil
		}
		errs.AppendMultiError(filterErrs)
	}

	if err := volumeAntiAffinity.notSatisfiedError(); err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleVolumeAntiAffinityNotSatisfied, err)
	}
	return map[string]*Disk{}, errs
}

func (rcs *ReplicaScheduler) filterNodeDisksForReplica(node *longhorn.Node, disks map[string]struct{}, replicas map[string]*longhorn.Replica, volume *longhorn.Volume, requireSchedulingCheck bool, biDiskSelector []string) (preferredDisks map[string]*Disk, errs multierr.MultiError) {
	errs = multierr.NewMultiError()
	preferredDisks = map[string]*Disk{}

	if len(disks) == 0 {
		errs.Append(longhorn.ErrorReplicaScheduleDiskUnavailable,
			fmt.Errorf("no disks found on node %v", node.Name))
		return preferredDisks, errs
	}

	allowEmptyDiskSelectorVolume, err := rcs.ds.GetSettingAsBool(types.SettingNameAllowEmptyDiskSelectorVolume)
	if err != nil {
		errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
			errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyDiskSelectorVolume))
		return preferredDisks, errs
	}

	// find disk that fit for current replica
	for diskUUID := range disks {
		var diskName string
		var diskSpec longhorn.DiskSpec
		var diskStatus *longhorn.DiskStatus
		diskFound := false
		for diskName, diskStatus = range node.Status.DiskStatus {
			if diskStatus.DiskUUID != diskUUID {
				continue
			}
			if !requireSchedulingCheck || types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Status == longhorn.ConditionStatusTrue {
				diskFound = true
				diskSpec = node.Spec.Disks[diskName]
				break
			}
		}
		if !diskFound {
			errs.Append(longhorn.ErrorReplicaScheduleDiskNotFound,
				fmt.Errorf("cannot find the spec or the status for disk %v when scheduling replica %v", diskUUID, volume.Name))
			continue
		}

		if eligible, reason, msg := rcs.IsDiskEligibleForVolume(diskSpec, diskStatus, volume, allowEmptyDiskSelectorVolume, biDiskSelector); !eligible {
			errs.Append(reason,
				fmt.Errorf("disk %v on node %v: %v", diskName, node.Name, msg))
			continue
		}

		if requireSchedulingCheck {
			info, err := rcs.GetDiskSchedulingInfo(diskSpec, diskStatus)
			if err != nil {
				errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed,
					errors.Wrapf(err, "failed to get disk scheduling info for disk %v", diskName))
				return preferredDisks, errs
			}

			scheduledReplica := diskStatus.ScheduledReplica

			// account for replicas already assigned to this disk in the current
			// scheduling cycle to prevent over-scheduling on the same disk.
			var storageScheduled int64
			for rName, r := range replicas {
				_, ok := scheduledReplica[rName]
				if !ok && r.Spec.NodeID != "" && r.Spec.NodeID == node.Name && r.Spec.DiskID == diskUUID {
					storageScheduled += r.Spec.VolumeSize
				}
			}
			if storageScheduled > 0 {
				info.StorageScheduled += storageScheduled
			}
			if isSchedulableToDisk, _ := rcs.IsSchedulableToDisk(volume.Spec.Size, volume.Status.ActualSize, info); !isSchedulableToDisk {
				errs.Append(longhorn.ErrorReplicaScheduleInsufficientStorage,
					fmt.Errorf("disk %v on node %v does not have enough storage available for replica %v with size %v",
						diskName, node.Name, volume.Name, volume.Spec.Size))
				continue
			}
		}

		suggestDisk := &Disk{
			DiskSpec:   diskSpec,
			DiskStatus: diskStatus,
			NodeID:     node.Name,
		}
		preferredDisks[diskUUID] = suggestDisk
	}

	return preferredDisks, errs
}

// filterDiskWithMatchingReplicas returns disk that have no matching replicas when diskSoftAntiAffinity is false.
// Otherwise, it returns the input disks map.
func filterDisksWithMatchingReplicas(disks map[string]*Disk, replicas map[string]*longhorn.Replica,
	diskSoftAntiAffinity, ignoreFailedReplicas bool) map[string]*Disk {
	replicasCountPerDisk := map[string]int{}
	for _, r := range replicas {
		if r.Spec.FailedAt != "" {
			if ignoreFailedReplicas {
				continue
			}
			if !IsPotentiallyReusableReplica(r) {
				continue // This replica can never be used again, so it does not count in scheduling decisions.
			}
		}
		replicasCountPerDisk[r.Spec.DiskID]++
	}

	disksByReplicaCount := map[int]map[string]*Disk{}
	for diskUUID, disk := range disks {
		count := replicasCountPerDisk[diskUUID]
		if disksByReplicaCount[count] == nil {
			disksByReplicaCount[count] = map[string]*Disk{}
		}
		disksByReplicaCount[count][diskUUID] = disk
	}

	if len(disksByReplicaCount[0]) > 0 || !diskSoftAntiAffinity {
		return disksByReplicaCount[0]
	}

	return disks
}

func (rcs *ReplicaScheduler) ListSchedulableNodes(dataEngine longhorn.DataEngineType) (map[string]*longhorn.Node, error) {
	nodeInfo, err := rcs.ds.ListNodes()
	if err != nil {
		return nil, err
	}

	scheduledNode := map[string]*longhorn.Node{}

	for _, node := range nodeInfo {
		if node == nil || node.DeletionTimestamp != nil {
			continue
		}

		nodeReadyCondition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady)
		nodeSchedulableCondition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeSchedulable)

		if nodeReadyCondition.Status != longhorn.ConditionStatusTrue {
			continue
		}
		if nodeSchedulableCondition.Status != longhorn.ConditionStatusTrue {
			continue
		}
		if !node.Spec.AllowScheduling {
			continue
		}
		// Exclude nodes where the data engine is disabled.
		if types.IsDataEngineV2(dataEngine) {
			kubeNode, err := rcs.ds.GetKubernetesNodeRO(node.Name)
			if err != nil {
				logrus.WithField("node", node.Name).WithError(err).Warn("Skipping node because failed to get corresponding kubernetes node")
				continue
			}
			if val, ok := kubeNode.Labels[types.NodeDisableV2DataEngineLabelKey]; ok && val == types.NodeDisableV2DataEngineLabelKeyTrue {
				continue
			}
		}

		scheduledNode[node.Name] = node
	}

	return scheduledNode, nil
}

func (rcs *ReplicaScheduler) scheduleReplicaToDisk(replica *longhorn.Replica, diskCandidates map[string]*Disk) {
	disk := rcs.getDiskWithMostBalanceScore(diskCandidates, replica.Spec.VolumeSize)

	replica.Spec.NodeID = disk.NodeID
	replica.Spec.DiskID = disk.DiskUUID
	replica.Spec.DiskPath = disk.Path
	replica.Spec.DataDirectoryName = replica.Spec.VolumeName + "-" + util.RandomID()

	logrus.WithFields(logrus.Fields{
		"replica":           replica.Name,
		"disk":              replica.Spec.DiskID,
		"diskPath":          replica.Spec.DiskPath,
		"dataDirectoryName": replica.Spec.DataDirectoryName,
	}).Infof("Schedule replica to node %v", replica.Spec.NodeID)
}

// getDiskWithMostBalanceScore selects a disk for a replica by minimizing imbalance.
func (rcs *ReplicaScheduler) getDiskWithMostBalanceScore(candidateDisks map[string]*Disk, replicaSize int64) *Disk {
	// It works in two stages:
	//   1. Find the best node: simulate placing the replica on each candidate node,
	//      and pick the one that leads to the most balanced usable storage distribution across nodes.
	//   2. Within that node, find the best disk: simulate placing the replica on each candidate disk,
	//      and pick the one that leads to the most balanced usable storage distribution among disks on that node.

	var selectedDisk *Disk
	for _, disk := range candidateDisks {
		selectedDisk = disk
		break
	}

	if len(candidateDisks) == 1 {
		return selectedDisk
	}

	nodeUsableStorage := map[string]int64{} // nodeID -> usable bytes
	nodeTotalStorage := map[string]int64{}  // nodeID -> total schedulable bytes

	diskUsableStorage := map[string]int64{} // diskUUID -> usable bytes
	diskTotalStorage := map[string]int64{}  // diskUUID -> total schedulable bytes

	for _, disk := range candidateDisks {
		// Compute usable storage for this disk
		usable := disk.StorageAvailable - disk.StorageReserved - disk.StorageScheduled
		if usable < 0 {
			usable = 0
		}

		// Compute effective total capacity for ratio
		total := disk.StorageMaximum - disk.StorageReserved
		if total < 0 {
			total = 0
		}

		// Fill per-disk maps
		diskUsableStorage[disk.DiskUUID] = usable
		diskTotalStorage[disk.DiskUUID] = total

		// Aggregate to per-node maps
		nodeUsableStorage[disk.NodeID] += usable
		nodeTotalStorage[disk.NodeID] += total
	}

	// 2. Pick the best node
	bestNode, err := selectBestNode(nodeUsableStorage, nodeTotalStorage, replicaSize)
	if err != nil {
		logrus.WithError(err).Warnf("getDiskWithMostBalanceScore: failed to select best disk in node %s, using fallback disk", bestNode)
		return selectedDisk
	}

	// 3. Pick the best disk within the best node
	bestDisk, err := selectBestDisk(candidateDisks, diskUsableStorage, diskTotalStorage, bestNode, replicaSize)
	if err != nil {
		logrus.Warn("getDiskWithMostBalanceScore: bestDisk is nil, using fallback disk")
		return selectedDisk
	}

	return bestDisk
}

func selectBestNode(nodeUsableStorage, nodeTotalStorage map[string]int64, replicaSize int64) (string, error) {
	bestNode := ""
	bestNodeScore := math.MaxFloat64
	tmpNodeUsable := maps.Clone(nodeUsableStorage)

	for nodeID := range nodeUsableStorage {
		if tmpNodeUsable[nodeID] < replicaSize {
			continue
		}
		originalUsable := tmpNodeUsable[nodeID]

		tmpNodeUsable[nodeID] = originalUsable - replicaSize
		nodeScore := computeHybridBalanceScore(tmpNodeUsable, nodeTotalStorage, rebalanceWeightAlpha)
		tmpNodeUsable[nodeID] = originalUsable

		if nodeScore < bestNodeScore {
			bestNodeScore = nodeScore
			bestNode = nodeID
		}
	}

	if bestNodeScore == math.MaxFloat64 {
		return "", fmt.Errorf("no candidate node found that can accommodate a replica of size %v", replicaSize)
	}

	if bestNode == "" {
		return "", fmt.Errorf("no candidate node found")
	}

	return bestNode, nil
}

func selectBestDisk(candidateDisks map[string]*Disk, diskUsableStorage, diskTotalStorage map[string]int64, nodeID string, replicaSize int64) (*Disk, error) {
	bestDisk := (*Disk)(nil)
	bestDiskScore := math.MaxFloat64
	tmpDiskUsable := maps.Clone(diskUsableStorage)

	for _, disk := range candidateDisks {
		if disk.NodeID != nodeID {
			continue
		}

		if tmpDiskUsable[disk.DiskUUID] < replicaSize {
			continue
		}

		originalUsable := tmpDiskUsable[disk.DiskUUID]

		tmpDiskUsable[disk.DiskUUID] = originalUsable - replicaSize
		diskScore := computeHybridBalanceScore(tmpDiskUsable, diskTotalStorage, rebalanceWeightAlpha)
		tmpDiskUsable[disk.DiskUUID] = originalUsable

		if diskScore < bestDiskScore {
			bestDiskScore = diskScore
			bestDisk = disk
		}
	}

	if bestDisk == nil || bestDiskScore == math.MaxFloat64 {
		return nil, fmt.Errorf("no candidate disk found for node %v", nodeID)
	}

	return bestDisk, nil
}

// computeHybridBalanceScore blends absolute imbalance and ratio imbalance.
func computeHybridBalanceScore(
	usableStorage map[string]int64,
	totalStorage map[string]int64,
	alpha float64,
) float64 {

	if alpha >= 1 {
		// Only absolute imbalance is considered.
		return computeBalanceScoreFromUsableStorage(usableStorage)
	}

	if alpha <= 0 {
		// Only ratio imbalance is considered.
		return computeBalanceScoreFromUsableStorageRatio(usableStorage, totalStorage)
	}

	// 0 < alpha < 1
	// Both absolute and ratio imbalance are considered.
	// Formula: hybrid = alpha*ratioImbalance + (1-alpha)*absoluteImbalance
	absBalanceScore := computeBalanceScoreFromUsableStorage(usableStorage)
	ratioBalanceScore := computeBalanceScoreFromUsableStorageRatio(usableStorage, totalStorage)

	if absBalanceScore == math.MaxFloat64 || ratioBalanceScore == math.MaxFloat64 {
		// If either absolute or ratio imbalance cannot be computed (e.g.:
		//   - no entries to compare,
		//   - total capacity <= 0 making ratios invalid,
		//   - or all usable values are 0 meaning everything is full),
		// then return MaxFloat64 to signal "worst possible balance".
		// This effectively prevents the scheduler from selecting this node/disk.
		return math.MaxFloat64
	}

	return alpha*absBalanceScore + (1.0-alpha)*ratioBalanceScore
}

// computeBalanceScoreFromUsableStorage calculates imbalance using absolute usable bytes.
func computeBalanceScoreFromUsableStorage(usableStorage map[string]int64) float64 {
	// Formula: (max(usable) - min(usable)) / mean(usable)
	sum := int64(0)
	maxBytes := int64(math.MinInt64)
	minBytes := int64(math.MaxInt64)

	// just in case to prevent division by zero, should not happen
	if len(usableStorage) == 0 {
		return math.MaxFloat64
	}

	for _, usableBytes := range usableStorage {
		sum += usableBytes
		if usableBytes > maxBytes {
			maxBytes = usableBytes
		}
		if usableBytes < minBytes {
			minBytes = usableBytes
		}
	}

	mean := float64(sum) / float64(len(usableStorage))
	if mean <= 0 {
		// if all usable are zero, imbalance is undefined (everything is full).
		// Safer to return math.MaxFloat64 so the scheduler avoids placing there
		return math.MaxFloat64
	}

	return float64(maxBytes-minBytes) / mean
}

// computeBalanceScoreFromUsableStorageRatio calculates imbalance using usable ratios.
func computeBalanceScoreFromUsableStorageRatio(usableStorage map[string]int64, totalStorage map[string]int64) float64 {
	// Ratio = usable / total for each entry.
	// Formula: (max(ratio) - min(ratio)) / mean(ratio)

	if len(usableStorage) == 0 || len(totalStorage) == 0 {
		return math.MaxFloat64
	}

	sumRatio := 0.0
	maxRatio := math.Inf(-1)
	minRatio := math.Inf(1)
	count := 0

	for id, usableBytes := range usableStorage {
		total, ok := totalStorage[id]
		if !ok || total <= 0 {
			continue
		}
		ratio := float64(usableBytes) / float64(total)

		sumRatio += ratio
		if ratio > maxRatio {
			maxRatio = ratio
		}
		if ratio < minRatio {
			minRatio = ratio
		}
		count++
	}

	if count == 0 {
		return math.MaxFloat64
	}

	meanRatio := sumRatio / float64(count)
	if meanRatio <= 0 {
		return math.MaxFloat64
	}

	return (maxRatio - minRatio) / meanRatio
}

func filterActiveReplicas(replicas map[string]*longhorn.Replica) map[string]*longhorn.Replica {
	result := map[string]*longhorn.Replica{}
	for _, r := range replicas {
		if r.Spec.Active {
			result[r.Name] = r
		}
	}
	return result
}

func (rcs *ReplicaScheduler) CheckAndReuseFailedReplica(replicas map[string]*longhorn.Replica, volume *longhorn.Volume, hardNodeAffinity string) (*longhorn.Replica, error) {
	// No need the check for v1 data engine since the v1 data engine can reuse failed replicas
	// for delta rebuilding although the fast replica rebuilding is not enabled.
	if types.IsDataEngineV2(volume.Spec.DataEngine) {
		fastReplicaRebuilding, err := rcs.ds.GetSettingAsBoolByDataEngine(types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
		if err != nil {
			logrus.WithError(err).Warnf("Failed to get %v setting for data engine %v, will consider it as false",
				types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
			fastReplicaRebuilding = false
		}
		if !fastReplicaRebuilding {
			logrus.Infof("Skip checking and reusing replicas for volume %v since setting %v for data engine %v is not enabled",
				volume.Name, types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
			return nil, nil
		}
	}

	replicas = filterActiveReplicas(replicas)

	allNodesInfo, err := rcs.ListSchedulableNodes(volume.Spec.DataEngine)
	if err != nil {
		return nil, err
	}

	availableNodesInfo := map[string]*longhorn.Node{}
	availableNodeDisksMap := map[string]map[string]struct{}{}
	reusableNodeReplicasMap := map[string][]*longhorn.Replica{}
	for _, r := range replicas {
		isReusable, err := rcs.isFailedReplicaReusable(r, volume, allNodesInfo, hardNodeAffinity)
		if err != nil {
			return nil, err
		}
		if !isReusable {
			continue
		}

		disks, exists := availableNodeDisksMap[r.Spec.NodeID]
		if exists {
			disks[r.Spec.DiskID] = struct{}{}
		} else {
			disks = map[string]struct{}{r.Spec.DiskID: {}}
		}
		availableNodesInfo[r.Spec.NodeID] = allNodesInfo[r.Spec.NodeID]
		availableNodeDisksMap[r.Spec.NodeID] = disks

		if replicas, exists := reusableNodeReplicasMap[r.Spec.NodeID]; exists {
			reusableNodeReplicasMap[r.Spec.NodeID] = append(replicas, r)
		} else {
			reusableNodeReplicasMap[r.Spec.NodeID] = []*longhorn.Replica{r}
		}
	}

	// Call getDiskCandidates with ignoreFailedReplicas == true since we want the list of candidates to include disks
	// that already contain a failed replica.
	diskCandidates, _ := rcs.getDiskCandidates(availableNodesInfo, availableNodeDisksMap, replicas, volume, false, true, nil)

	var reusedReplica *longhorn.Replica
	for _, suggestDisk := range diskCandidates {
		for _, r := range reusableNodeReplicasMap[suggestDisk.NodeID] {
			if r.Spec.DiskID != suggestDisk.DiskUUID {
				continue
			}
			if reusedReplica == nil {
				reusedReplica = r
				continue
			}
			reusedReplica = GetLatestFailedReplica(reusedReplica, r)
		}
	}
	if reusedReplica == nil {
		logrus.Infof("Cannot find a reusable failed replicas for volume %v", volume.Name)
		return nil, nil
	}

	return reusedReplica, nil
}

// RequireNewReplica is used to check if creating new replica immediately is necessary **after a reusable failed replica is not found**.
// If creating new replica immediately is necessary, returns 0.
// Otherwise, returns the duration that the caller should recheck.
// A new replica needs to be created when:
//  1. the volume is a new volume (volume.Status.Robustness is Empty)
//  2. data locality is required (hardNodeAffinity is not Empty and volume.Status.Robustness is Healthy)
//  3. replica eviction happens (volume.Status.Robustness is Healthy)
//  4. there is no potential reusable replica
//  5. there is potential reusable replica but the replica replenishment wait interval is passed.
func (rcs *ReplicaScheduler) RequireNewReplica(replicas map[string]*longhorn.Replica, volume *longhorn.Volume, hardNodeAffinity string) time.Duration {
	if volume.Status.Robustness != longhorn.VolumeRobustnessDegraded {
		return 0
	}
	if hardNodeAffinity != "" {
		return 0
	}

	hasPotentiallyReusableReplica := false
	for _, r := range replicas {
		if IsPotentiallyReusableReplica(r) {
			hasPotentiallyReusableReplica = true
			break
		}
	}
	if !hasPotentiallyReusableReplica {
		return 0
	}

	// No need the check for v1 data engine since the v1 data engine can reuse failed replicas
	// for delta rebuilding although the fast replica rebuilding is not enabled.
	if types.IsDataEngineV2(volume.Spec.DataEngine) {
		fastReplicaRebuilding, err := rcs.ds.GetSettingAsBoolByDataEngine(types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
		if err != nil {
			logrus.WithError(err).Warnf("Failed to get %v setting for data engine %v, will consider it as false",
				types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
			fastReplicaRebuilding = false
		}
		if !fastReplicaRebuilding {
			logrus.Infof("Skip checking potentially reusable replicas for volume %v since setting %v for data engine %v is not enabled",
				volume.Name, types.SettingNameFastReplicaRebuildEnabled, volume.Spec.DataEngine)
			return 0
		}
	}

	timeUntilNext, timeOfNext, err := rcs.timeToReplacementReplica(volume)
	if err != nil {
		msg := "Failed to get time until replica replacement, will directly replenish a new replica"
		logrus.WithError(err).Errorf("%s", msg)
	}
	if timeUntilNext > 0 {
		// Adding another second to the checkBackDuration to avoid clock skew.
		timeUntilNext = timeUntilNext + time.Second
		logrus.Infof("Replica replenishment is delayed until %v", timeOfNext.Add(time.Second))
	}
	return timeUntilNext
}

func (rcs *ReplicaScheduler) isFailedReplicaReusable(r *longhorn.Replica, v *longhorn.Volume, nodeInfo map[string]*longhorn.Node, hardNodeAffinity string) (bool, error) {
	// All failedReusableReplicas are also potentiallyFailedReusableReplicas.
	if !IsPotentiallyReusableReplica(r) {
		return false, nil
	}

	if hardNodeAffinity != "" && r.Spec.NodeID != hardNodeAffinity {
		return false, nil
	}

	if isReady, _ := rcs.ds.CheckDataEngineImageReadiness(r.Spec.Image, r.Spec.DataEngine, r.Spec.NodeID); !isReady {
		return false, nil
	}

	allowEmptyDiskSelectorVolume, err := rcs.ds.GetSettingAsBool(types.SettingNameAllowEmptyDiskSelectorVolume)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyDiskSelectorVolume)
	}

	node, exists := nodeInfo[r.Spec.NodeID]
	if !exists {
		return false, nil
	}
	diskFound := false
	for diskName, diskStatus := range node.Status.DiskStatus {
		diskSpec, ok := node.Spec.Disks[diskName]
		if !ok {
			continue
		}

		if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).Status != longhorn.ConditionStatusTrue {
			continue
		}
		if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Status != longhorn.ConditionStatusTrue {
			// We want to reuse replica on the disk that is unschedulable due to allocated space being bigger than max allocable space but the disk is not full yet
			if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Reason != longhorn.DiskConditionReasonDiskPressure {
				continue
			}
			schedulingInfo, err := rcs.GetDiskSchedulingInfo(diskSpec, diskStatus)
			if err != nil {
				logrus.Warnf("failed to GetDiskSchedulingInfo of disk %v on node %v when checking replica %v is reusable: %v", diskName, node.Name, r.Name, err)
			}
			if !rcs.isDiskNotFull(schedulingInfo) {
				continue
			}
		}
		if diskStatus.DiskUUID == r.Spec.DiskID {
			diskFound = true
			diskSpec, exists := node.Spec.Disks[diskName]
			if !exists {
				return false, nil
			}
			if !diskSpec.AllowScheduling || diskSpec.EvictionRequested {
				return false, nil
			}
			if !types.IsSelectorsInTags(diskSpec.Tags, v.Spec.DiskSelector, allowEmptyDiskSelectorVolume) {
				return false, nil
			}
		}
	}
	if !diskFound {
		return false, nil
	}

	im, err := rcs.ds.GetInstanceManagerByInstanceRO(r)
	if err != nil {
		logrus.Errorf("Failed to get instance manager when checking replica %v is reusable: %v", r.Name, err)
		return false, nil
	}
	if im.DeletionTimestamp != nil || im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return false, nil
	}

	// For linked-clone replicas, the src replica must be healthy on the same disk.
	// RebuildingDstFinish calls repairCloneEntrypoint which needs the src replica's
	// LVS present on this node to re-create the entrypoint snapshot. If the src
	// replica is absent or unhealthy, defer reuse until it recovers.
	if r.Spec.LinkedCloneSrcReplicaName != "" {
		srcReplica, err := rcs.ds.GetReplicaRO(r.Spec.LinkedCloneSrcReplicaName)
		if err != nil {
			logrus.Warnf("Failed to get src replica %v for linked-clone replica %v: %v",
				r.Spec.LinkedCloneSrcReplicaName, r.Name, err)
			return false, nil
		}
		if srcReplica.Spec.NodeID != r.Spec.NodeID || srcReplica.Spec.DiskID != r.Spec.DiskID {
			return false, nil
		}
		if srcReplica.Spec.FailedAt != "" || srcReplica.Spec.HealthyAt == "" {
			return false, nil
		}
	}

	return true, nil
}

// IsPotentiallyReusableReplica checks if a failed replica is potentially reusable. A potentially reusable replica means
// this failed replica may be able to reuse it later but it’s not valid now due to node/disk down issue.
func IsPotentiallyReusableReplica(r *longhorn.Replica) bool {
	if r.Spec.FailedAt == "" {
		return false
	}
	if r.Spec.NodeID == "" || r.Spec.DiskID == "" {
		return false
	}
	if r.Spec.RebuildRetryCount >= FailedReplicaMaxRetryCount {
		return false
	}
	if r.Spec.EvictionRequested {
		return false
	}
	return true
}

func GetLatestFailedReplica(rs ...*longhorn.Replica) (res *longhorn.Replica) {
	if rs == nil {
		return nil
	}

	var latestFailedAt time.Time
	for _, r := range rs {
		failedAt, err := util.ParseTime(r.Spec.FailedAt)
		if err != nil {
			logrus.Errorf("Failed to check replica %v failure timestamp %v: %v", r.Name, r.Spec.FailedAt, err)
			continue
		}
		if res == nil || failedAt.After(latestFailedAt) {
			res = r
			latestFailedAt = failedAt
		}
	}
	return res
}

func (rcs *ReplicaScheduler) IsSchedulableToDisk(size int64, requiredStorage int64, info *DiskSchedulingInfo) (isSchedulable bool, message string) {
	// StorageReserved = the space is already used by 3rd party + the space will be used by 3rd party.
	// StorageAvailable = the space can be used by 3rd party or Longhorn system.
	// There is no (direct) relationship between StorageReserved and StorageAvailable.
	if info.StorageMaximum <= 0 {
		return false, "Storage Max must be greater than 0"
	}

	if info.StorageAvailable <= 0 {
		return false, "Storage Available must be greater than 0"
	}

	// Actual Space Usage Condition:
	// Ensure that after scheduling the replica, the disk still has enough available space left.
	// This prevents the disk from being completely filled.
	currentAvailable := info.StorageAvailable - requiredStorage
	minimalAvailable := int64(float64(info.StorageMaximum) * float64(info.MinimalAvailablePercentage) / 100)
	if currentAvailable <= minimalAvailable {
		return false, fmt.Sprintf(
			"Actual space usage condition failed: CurrentAvailable = %d (StorageAvailable - Required) is less than or equal to MinimalAvailable = %d (%d%% of Storage Max).",
			currentAvailable, minimalAvailable, info.MinimalAvailablePercentage,
		)
	}

	// Scheduling Space Condition:
	// Ensure that the total scheduled size (including this replica) does not exceed the allowed over-provisioning limit.
	// This prevents excessive over-commitment of the disk capacity.
	scheduledTotal := size + info.StorageScheduled
	overProvisionLimit := int64(float64(info.StorageMaximum-info.StorageReserved) * float64(info.OverProvisioningPercentage) / 100)
	if scheduledTotal > overProvisionLimit {
		return false, fmt.Sprintf(
			"Scheduling space condition failed: ScheduledTotal = %d (Size + StorageScheduled) is greater than ProvisionedLimit = %d (%d%% of StorageMax - StorageReserved). ",
			scheduledTotal, overProvisionLimit, info.OverProvisioningPercentage,
		)
	}

	return true, ""
}

func (rcs *ReplicaScheduler) ValidateDiskAvailableForExpansion(requiredBytes int64, info *DiskSchedulingInfo) error {
	if requiredBytes <= 0 {
		return nil
	}

	if info.StorageMaximum <= 0 {
		return fmt.Errorf("storage maximum must be greater than 0")
	}

	if info.StorageAvailable <= 0 {
		return fmt.Errorf("storage available must be greater than 0")
	}

	// Physical free space check
	physicalUsed := info.StorageMaximum - info.StorageAvailable - info.StorageReserved
	physicalAfter := physicalUsed + requiredBytes
	physicalLeft := info.StorageMaximum - physicalAfter
	minimalAvailable := int64(float64(info.StorageMaximum) * float64(info.MinimalAvailablePercentage) / 100)

	if physicalLeft < minimalAvailable {
		return fmt.Errorf("physical free space would drop below minimal: left=%d < minimal=%d", physicalLeft, minimalAvailable)
	}

	// Physical Over-Provisioning check
	physicalUsable := info.StorageMaximum - info.StorageReserved
	physicalLimit := int64(float64(physicalUsable) * float64(info.OverProvisioningPercentage) / 100)

	if physicalAfter > physicalLimit {
		return fmt.Errorf("expansion exceeds physical over-provisioning limit: usedAfter=%d > limit=%d", physicalAfter, physicalLimit)
	}

	return nil
}

// IsDiskEligibleForVolume validates whether a disk meets the basic eligibility
// requirements for hosting a replica of the given volume. This consolidates the
// common checks shared between the replica scheduling path and the disk-pressure
// auto-balance candidate evaluation.
//
// biDiskSelector is the backing image's DiskSelector (if any). Callers should
// fetch it once per volume evaluation via GetBackingImageRO and pass it in to
// avoid repeated lister lookups inside per-disk loops.
//
// Returns:
//   - eligible: whether the disk passes all checks.
//   - reason: an ErrorReplicaSchedule* constant categorizing the failure (empty when eligible).
//   - message: a human-readable explanation of the failure (empty when eligible).
func (rcs *ReplicaScheduler) IsDiskEligibleForVolume(diskSpec longhorn.DiskSpec, diskStatus *longhorn.DiskStatus, volume *longhorn.Volume, allowEmptyDiskSelectorVolume bool, biDiskSelector []string) (eligible bool, reason string, message string) {
	if !diskSpec.AllowScheduling || diskSpec.EvictionRequested {
		return false, longhorn.ErrorReplicaScheduleDiskUnavailable, "disk does not allow scheduling or eviction is requested"
	}

	// Validate disk type compatibility with the volume's data engine.
	isV1EngineFilesystemDisk := types.IsDataEngineV1(volume.Spec.DataEngine) && diskSpec.Type == longhorn.DiskTypeFilesystem
	isV2EngineBlockDisk := types.IsDataEngineV2(volume.Spec.DataEngine) && diskSpec.Type == longhorn.DiskTypeBlock
	isLocalEngineLVMDisk := types.IsDataEngineLocal(volume.Spec.DataEngine) && diskSpec.Type == longhorn.DiskTypeLVM
	if !isV1EngineFilesystemDisk && !isV2EngineBlockDisk && !isLocalEngineLVMDisk {
		return false, longhorn.ErrorReplicaScheduleDiskUnavailable,
			fmt.Sprintf("disk type %v is not compatible with data engine %v", diskSpec.Type, volume.Spec.DataEngine)
	}

	// A local volume allocates thick or thin LVs, and a disk's volume group
	// holds LVs of its own immutable mode only.
	if isLocalEngineLVMDisk {
		volumeMode := volume.Spec.ProvisioningMode
		diskMode := diskSpec.ProvisioningMode
		if volumeMode != diskMode {
			return false, longhorn.ErrorReplicaScheduleDiskUnavailable,
				fmt.Sprintf("a %v provisioned volume cannot use the %v provisioned disk", volumeMode, diskMode)
		}
	}

	if !datastore.IsSupportedVolumeSize(volume.Spec.DataEngine, diskStatus.FSType, volume.Spec.Size) {
		return false, longhorn.ErrorReplicaScheduleIncompatibleVolumeSize,
			fmt.Sprintf("volume size %v is not compatible with file system %v", volume.Spec.Size, diskStatus.FSType)
	}

	// Check volume disk selector tags.
	if !types.IsSelectorsInTags(diskSpec.Tags, volume.Spec.DiskSelector, allowEmptyDiskSelectorVolume) {
		return false, longhorn.ErrorReplicaScheduleTagsNotFulfilled,
			fmt.Sprintf("disk tags %v do not match volume disk selector %v", diskSpec.Tags, volume.Spec.DiskSelector)
	}

	// Check backing image disk selector tags (only when a backing image is in use).
	// Gate on volume.Spec.BackingImage rather than len(biDiskSelector) to preserve
	// the allow-empty-disk-selector-volume semantics: when a backing image has an
	// empty DiskSelector and the setting is false, disks with tags must be rejected
	// to stay consistent with backing image distribution logic.
	if volume.Spec.BackingImage != "" {
		if !types.IsSelectorsInTags(diskSpec.Tags, biDiskSelector, allowEmptyDiskSelectorVolume) {
			return false, longhorn.ErrorReplicaScheduleTagsNotFulfilled,
				fmt.Sprintf("disk tags %v do not match backing image disk selector %v", diskSpec.Tags, biDiskSelector)
		}
	}

	if failedHealthData := getFailedDiskHealthDataNames(diskStatus); len(failedHealthData) > 0 {
		details := make([]string, 0, len(failedHealthData))
		for _, name := range failedHealthData {
			healthData := diskStatus.HealthData[name]
			details = append(details, fmt.Sprintf("%v (source: %v, serial: %v)", name, healthData.Source, healthData.SerialNumber))
		}
		return false, longhorn.ErrorReplicaScheduleDiskUnhealthy,
			fmt.Sprintf("disk is unhealthy because disk health data %v reports %v, so replicas cannot be scheduled to it",
				details, longhorn.HealthDataStatusFailed)
	}

	return true, "", ""
}

// getFailedDiskHealthDataNames returns the sorted names of the disk health data
// entries reporting a failed health status. A disk is considered unhealthy when
// any of its health data entries reports a failed health status.
func getFailedDiskHealthDataNames(diskStatus *longhorn.DiskStatus) []string {
	if diskStatus == nil {
		return nil
	}

	var names []string
	for name, healthData := range diskStatus.HealthData {
		if healthData.HealthStatus == longhorn.HealthDataStatusFailed {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func (rcs *ReplicaScheduler) IsSchedulableToDiskConsiderDiskPressure(diskPressurePercentage, size, requiredStorage int64, info *DiskSchedulingInfo) bool {
	log := logrus.WithFields(logrus.Fields{
		"diskUUID":               info.DiskUUID,
		"diskPressurePercentage": diskPressurePercentage,
		"requiredStorage":        requiredStorage,
		"storageScheduled":       info.StorageScheduled,
		"storageReserved":        info.StorageReserved,
		"storageMaximum":         info.StorageMaximum,
	})

	if info.StorageMaximum <= 0 {
		log.Warnf("StorageMaximum is %v, skip evaluating new disk usage", info.StorageMaximum)
		return false
	}

	newDiskUsagePercentage := (requiredStorage + info.StorageScheduled + info.StorageReserved) * 100 / info.StorageMaximum
	log.Debugf("Evaluated new disk usage percentage after scheduling replica: %v%%", newDiskUsagePercentage)

	isSchedulableToDisk, _ := rcs.IsSchedulableToDisk(size, requiredStorage, info)
	return isSchedulableToDisk &&
		newDiskUsagePercentage < int64(diskPressurePercentage)
}

// IsDiskUnderPressure checks if the disk is under pressure based the provided
// threshold percentage.
func (rcs *ReplicaScheduler) IsDiskUnderPressure(diskPressurePercentage int64, info *DiskSchedulingInfo) bool {
	storageUnusedPercentage := int64(0)
	storageUnused := info.StorageAvailable - info.StorageReserved
	if storageUnused > 0 && info.StorageMaximum > 0 {
		storageUnusedPercentage = storageUnused * 100 / info.StorageMaximum
	}
	return storageUnusedPercentage < 100-int64(diskPressurePercentage)
}

// FilterNodesSchedulableForVolume filters nodes that are schedulable for a given volume based on the disk space.
func (rcs *ReplicaScheduler) FilterNodesSchedulableForVolume(nodes map[string]*longhorn.Node, volume *longhorn.Volume) map[string]*longhorn.Node {
	filteredNodes := map[string]*longhorn.Node{}
	for _, node := range nodes {
		isSchedulable := false

		for diskName, diskStatus := range node.Status.DiskStatus {
			diskSpec, exists := node.Spec.Disks[diskName]
			if !exists {
				continue
			}

			diskInfo, err := rcs.GetDiskSchedulingInfo(diskSpec, diskStatus)
			if err != nil {
				logrus.WithError(err).Debugf("Failed to get disk scheduling info for disk %v on node %v", diskName, node.Name)
				continue
			}

			if isSchedulableToDisk, _ := rcs.IsSchedulableToDisk(volume.Spec.Size, volume.Status.ActualSize, diskInfo); isSchedulableToDisk {
				isSchedulable = true
				break
			}
		}

		if isSchedulable {
			logrus.Tracef("Found node %v schedulable for volume %v", node.Name, volume.Name)
			filteredNodes[node.Name] = node
		}
	}

	if len(filteredNodes) == 0 {
		logrus.Debugf("Found no nodes schedulable for volume %v", volume.Name)
	}
	return filteredNodes
}

func (rcs *ReplicaScheduler) pickPreferredAttachableNodeForVolumeAttach(
	volume *longhorn.Volume,
	candidateNodes map[string]bool,
	preferredNodeID string,
) (string, error) {
	attachableNodes, err := rcs.ds.ListReadyNodesWithReadyInstanceManagerRO(volume.Spec.DataEngine)
	if err != nil {
		return "", err
	}

	chosen := ""
	for nodeID := range candidateNodes {
		if attachableNodes[nodeID] == nil {
			continue
		}
		if types.IsDataEngineV2(volume.Spec.DataEngine) {
			disabled, err := rcs.ds.IsV2DataEngineDisabledForNode(nodeID)
			if err != nil {
				logrus.WithError(err).WithField("node", nodeID).Debug("Excluding node because V2 data engine availability could not be checked")
				continue
			}
			if disabled {
				continue
			}
		}
		imageReady, err := rcs.ds.CheckDataEngineImageReadiness(volume.Spec.Image, volume.Spec.DataEngine, nodeID)
		if err != nil {
			return "", errors.Wrapf(err, "failed to check data engine image readiness on node %v", nodeID)
		}
		if !imageReady {
			continue
		}
		if nodeID == preferredNodeID {
			return preferredNodeID, nil
		}
		if chosen == "" || nodeID < chosen {
			chosen = nodeID
		}
	}
	return chosen, nil
}

func (rcs *ReplicaScheduler) GetReadyNodeForVolumeAttach(volume *longhorn.Volume, preferredNodeID string) (string, error) {
	// Fast path: unconstrained non-strict-local volume. Even here, the returned node must be
	// attachable (Ready with a running instance manager).
	if volume.Spec.DataLocality != longhorn.DataLocalityStrictLocal &&
		volume.Spec.CloneMode != longhorn.CloneModeLinkedClone &&
		len(volume.Spec.NodeSelector) == 0 &&
		len(volume.Spec.DiskSelector) == 0 &&
		len(volume.Spec.TopologyRequirement) == 0 &&
		volume.Spec.BackingImage == "" {
		allowEmptyNodeSelectorVolume, err := rcs.ds.GetSettingAsBool(types.SettingNameAllowEmptyNodeSelectorVolume)
		if err != nil {
			return "", errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyNodeSelectorVolume)
		}
		allowEmptyDiskSelectorVolume, err := rcs.ds.GetSettingAsBool(types.SettingNameAllowEmptyDiskSelectorVolume)
		if err != nil {
			return "", errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyDiskSelectorVolume)
		}
		if allowEmptyNodeSelectorVolume && allowEmptyDiskSelectorVolume {
			attachableNodes, err := rcs.ds.ListReadyNodesWithReadyInstanceManagerRO(volume.Spec.DataEngine)
			if err != nil {
				return "", err
			}
			candidateNodes := make(map[string]bool, len(attachableNodes))
			for nodeID := range attachableNodes {
				candidateNodes[nodeID] = true
			}
			return rcs.pickPreferredAttachableNodeForVolumeAttach(volume, candidateNodes, preferredNodeID)
		}
	}

	replicas, err := rcs.ds.ListVolumeReplicasRO(volume.Name)
	if err != nil {
		return "", err
	}
	// The target replica may already be placed. Only reuse a node that is currently attachable
	// (Ready with a running instance manager); a non-failed replica alone does not guarantee that.
	placedNodes := map[string]bool{}
	for _, r := range replicas {
		// Skip unscheduled, failed, or terminating replicas.
		if r.Spec.NodeID == "" || r.Spec.FailedAt != "" || r.DeletionTimestamp != nil {
			continue
		}
		placedNodes[r.Spec.NodeID] = true
	}
	if len(placedNodes) > 0 {
		reused, err := rcs.pickPreferredAttachableNodeForVolumeAttach(volume, placedNodes, preferredNodeID)
		if err != nil {
			return "", err
		}
		if reused != "" {
			return reused, nil
		}
		// For strict-local, do not move away from existing placement if it is currently unavailable.
		if volume.Spec.DataLocality == longhorn.DataLocalityStrictLocal {
			return "", nil
		}
		// For non-strict-local, fall through to candidate selection.
	}

	// No placed replica on an attachable node yet: ask scheduler for real candidates.
	// This is required for strict-local volumes as well. Before the first successful attach,
	// strict-local may have zero placed replicas because replica placement is created only
	// after attach using HardNodeAffinity = Spec.NodeID. Without this scheduling step, we
	// would have no candidate node to attach to and could stall even though valid nodes exist.
	syntheticReplica := &longhorn.Replica{
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: volume.Name,
				VolumeSize: volume.Spec.Size,
				DataEngine: volume.Spec.DataEngine,
				Image:      volume.Spec.Image,
			},
		},
	}
	diskCandidates, errs := rcs.FindDiskCandidates(syntheticReplica, replicas, volume)
	if len(diskCandidates) == 0 {
		// Propagate genuine datastore/client failures.
		if clientErrs := errs[longhorn.ErrorReplicaScheduleLonghornClientOperationFailed]; len(clientErrs) > 0 {
			return "", fmt.Errorf("failed to find a schedulable node for clone attachment of volume %v: %v", volume.Name, errs.Error())
		}
		// Ordinary no-candidate placement: return empty node so caller can clean stale tickets.
		if reasons := errs.JoinReasons(); reasons != "" {
			logrus.Debugf("No schedulable node for clone attachment of volume %v: %v", volume.Name, reasons)
		}
		return "", nil
	}
	candidateNodes := map[string]bool{}
	for _, disk := range diskCandidates {
		candidateNodes[disk.NodeID] = true
	}
	return rcs.pickPreferredAttachableNodeForVolumeAttach(volume, candidateNodes, preferredNodeID)
}

func (rcs *ReplicaScheduler) isDiskNotFull(info *DiskSchedulingInfo) bool {
	// StorageAvailable = the space can be used by 3rd party or Longhorn system.
	return info.StorageMaximum > 0 && info.StorageAvailable > 0 &&
		info.StorageAvailable > int64(float64(info.StorageMaximum)*float64(info.MinimalAvailablePercentage)/100)
}

func (rcs *ReplicaScheduler) GetDiskSchedulingInfo(disk longhorn.DiskSpec, diskStatus *longhorn.DiskStatus) (*DiskSchedulingInfo, error) {
	// get StorageOverProvisioningPercentage and StorageMinimalAvailablePercentage settings
	overProvisioningPercentage, err := rcs.ds.GetSettingAsInt(types.SettingNameStorageOverProvisioningPercentage)
	if err != nil {
		return nil, err
	}
	minimalAvailablePercentage, err := rcs.ds.GetSettingAsInt(types.SettingNameStorageMinimalAvailablePercentage)
	if err != nil {
		return nil, err
	}
	// A thick LVM disk fully allocates every LV, so over-provisioning beyond
	// its real capacity can never be satisfied.
	if disk.Type == longhorn.DiskTypeLVM && disk.ProvisioningMode == longhorn.ProvisioningModeThick && overProvisioningPercentage > 100 {
		logrus.Debugf("Capping the over-provisioning percentage from %v to 100 for thick LVM disk %v", overProvisioningPercentage, diskStatus.DiskUUID)
		overProvisioningPercentage = 100
	}
	info := &DiskSchedulingInfo{
		DiskUUID:                   diskStatus.DiskUUID,
		StorageAvailable:           diskStatus.StorageAvailable,
		StorageScheduled:           diskStatus.StorageScheduled,
		StorageReserved:            disk.StorageReserved,
		StorageMaximum:             diskStatus.StorageMaximum,
		OverProvisioningPercentage: overProvisioningPercentage,
		MinimalAvailablePercentage: minimalAvailablePercentage,
	}
	return info, nil
}

func (rcs *ReplicaScheduler) CheckReplicasSizeExpansion(v *longhorn.Volume, oldSize, newSize int64) (diskScheduleMultiError multierr.MultiError, err error) {
	defer func() {
		err = errors.Wrapf(err, "error while CheckReplicasSizeExpansion for volume %v", v.Name)
	}()

	replicas, err := rcs.ds.ListVolumeReplicas(v.Name)
	if err != nil {
		return nil, err
	}
	diskIDToReplicaCount := map[string]int64{}
	diskIDToDiskInfo := map[string]*DiskSchedulingInfo{}
	for _, r := range replicas {
		if r.Spec.NodeID == "" {
			continue
		}
		node, err := rcs.ds.GetNode(r.Spec.NodeID)
		if err != nil {
			return nil, err
		}
		diskSpec, diskStatus, ok := findDiskSpecAndDiskStatusInNode(r.Spec.DiskID, node)
		if !ok {
			msg := fmt.Errorf("failed to find disk %v in node %v", r.Spec.DiskID, node.Name)
			errs := multierr.NewMultiError()
			errs.Append(longhorn.ErrorReplicaScheduleDiskNotFound, fmt.Errorf("failed to find disk %v in node %v", r.Spec.DiskID, node.Name))
			return errs, msg
		}
		diskInfo, err := rcs.GetDiskSchedulingInfo(diskSpec, &diskStatus)
		if err != nil {
			msg := errors.Wrapf(err, "failed to get disk scheduling info for disk %v on node %v", r.Spec.DiskID, node.Name)
			errs := multierr.NewMultiError()
			errs.Append(longhorn.ErrorReplicaScheduleLonghornClientOperationFailed, fmt.Errorf("failed to get disk scheduling info for disk %v on node %v: %v", r.Spec.DiskID, node.Name, err))
			return errs, msg
		}
		diskIDToDiskInfo[r.Spec.DiskID] = diskInfo
		diskIDToReplicaCount[r.Spec.DiskID] = diskIDToReplicaCount[r.Spec.DiskID] + 1
	}

	expandingSize := newSize - oldSize
	for diskID, diskInfo := range diskIDToDiskInfo {
		requestingSizeExpansionOnDisk := expandingSize * diskIDToReplicaCount[diskID]

		// Check actual disk availability for expansion (real storage usage).
		// This ensures the disk has enough *physical* free space after expansion,
		if err := rcs.ValidateDiskAvailableForExpansion(requestingSizeExpansionOnDisk, diskInfo); err != nil {
			msg := errors.Wrapf(err, "disk %v does not have sufficient physical space for expansion", diskID)
			errs := multierr.NewMultiError()
			errs.Append(longhorn.ErrorReplicaScheduleInsufficientStorage, msg)
			return errs, msg
		}

		// Check scheduling constraints if the disk can schedule the size expansion
		// Note: requiredStorage = 0 is intentional. This makes IsSchedulableToDisk perform only scheduling checks
		if isSchedulableToDisk, reason := rcs.IsSchedulableToDisk(requestingSizeExpansionOnDisk, 0, diskInfo); !isSchedulableToDisk {
			msg := fmt.Errorf("cannot schedule %v more bytes to disk %v with %+v; %s", requestingSizeExpansionOnDisk, diskID, diskInfo, reason)
			errs := multierr.NewMultiError()
			errs.Append(longhorn.ErrorReplicaScheduleInsufficientStorage, fmt.Errorf("cannot schedule %v more bytes to disk %v with %+v: %s", requestingSizeExpansionOnDisk, diskID, diskInfo, reason))
			return errs, msg
		}
	}
	return nil, nil
}

func findDiskSpecAndDiskStatusInNode(diskUUID string, node *longhorn.Node) (longhorn.DiskSpec, longhorn.DiskStatus, bool) {
	for diskName, diskStatus := range node.Status.DiskStatus {
		if diskStatus.DiskUUID == diskUUID {
			diskSpec := node.Spec.Disks[diskName]
			return diskSpec, *diskStatus, true
		}
	}
	return longhorn.DiskSpec{}, longhorn.DiskStatus{}, false
}

// getCurrentNodesAndZones returns the nodes and zones a replica is already scheduled to.
//   - Some callers do not consider a node or zone to be used if it contains a failed replica.
//     ignoreFailedReplicas == true supports this use case.
//   - Otherwise, getCurrentNodesAndZones does not consider a node or zone to be occupied by a failed replica that can
//     no longer be used or is likely actively being replaced. This makes nodes and zones with useless replicas
//     available for scheduling.
//   - A healthy replica on a node outside nodeInfo (e.g. the candidates were narrowed by a hard node affinity, or the
//     node is cordoned or not ready) still occupies its zone. allNodeInfo resolves the zone of such replicas.
//     Failed and evicting replicas on such nodes are not counted, so that a replica evicted from an unschedulable
//     node can still move to another node in the same zone.
func getCurrentNodesAndZones(replicas map[string]*longhorn.Replica, nodeInfo, allNodeInfo map[string]*longhorn.Node,
	ignoreFailedReplicas, creatingNewReplicasForReplenishment bool) (map[string]*longhorn.Node,
	map[string]bool, map[string]bool, map[string]bool) {
	usedNodes := map[string]*longhorn.Node{}
	usedZones := map[string]bool{}
	onlyEvictingNodes := map[string]bool{}
	onlyEvictingZones := map[string]bool{}

	for _, r := range replicas {
		if r.Spec.NodeID == "" {
			continue
		}
		if r.DeletionTimestamp != nil {
			continue
		}
		if r.Spec.FailedAt != "" {
			if ignoreFailedReplicas {
				continue
			}
			if !IsPotentiallyReusableReplica(r) {
				continue // This replica can never be used again, so it does not count in scheduling decisions.
			}
			if creatingNewReplicasForReplenishment {
				continue // Maybe this replica can be used again, but it is being actively replaced anyway.
			}
		}

		if node, ok := nodeInfo[r.Spec.NodeID]; ok {
			if isReplicaEvictionStillRequested(r, node) {
				if _, ok := usedNodes[r.Spec.NodeID]; !ok {
					// This is an evicting replica on a thus far unused node. We won't change this again unless we
					// find a non-evicting replica on this node.
					onlyEvictingNodes[node.Name] = true
				}
				if used := usedZones[node.Status.Zone]; !used {
					// This is an evicting replica in a thus far unused zone. We won't change this again unless we
					// find a non-evicting replica in this zone.
					onlyEvictingZones[node.Status.Zone] = true
				}
			} else {
				// There is now at least one replica on this node and in this zone that is not evicting.
				onlyEvictingNodes[node.Name] = false
				onlyEvictingZones[node.Status.Zone] = false
			}

			usedNodes[node.Name] = node
			// For empty zone label, we treat them as one zone.
			usedZones[node.Status.Zone] = true
			continue
		}

		if r.Spec.FailedAt != "" || r.Spec.EvictionRequested {
			continue
		}
		if node, ok := allNodeInfo[r.Spec.NodeID]; ok {
			onlyEvictingZones[node.Status.Zone] = false
			usedZones[node.Status.Zone] = true
		}
	}

	return usedNodes, usedZones, onlyEvictingNodes, onlyEvictingZones
}

// isReplicaEvictionStillRequested returns true only if the replica is flagged for eviction and its node or disk still
// requests eviction. The node controller clears replica.Spec.EvictionRequested asynchronously, so the flag can be
// stale right after an eviction is cancelled. Trusting a stale flag would let the scheduler reuse the node, and even
// the same disk, for a new replica despite hard node anti-affinity.
// Ref: https://github.com/longhorn/longhorn/issues/14208
func isReplicaEvictionStillRequested(r *longhorn.Replica, node *longhorn.Node) bool {
	if !r.Spec.EvictionRequested {
		return false
	}
	if node.Spec.EvictionRequested {
		return true
	}
	for diskName, diskStatus := range node.Status.DiskStatus {
		if diskStatus == nil || diskStatus.DiskUUID != r.Spec.DiskID {
			continue
		}
		return node.Spec.Disks[diskName].EvictionRequested
	}
	return false
}

// timeToReplacementReplica returns the amount of time until Longhorn should create a new replica for a degraded volume,
// even if there are potentially reusable failed replicas. It returns 0 if replica-replenishment-wait-interval has
// elapsed and a new replica is needed right now.
func (rcs *ReplicaScheduler) timeToReplacementReplica(volume *longhorn.Volume) (time.Duration, time.Time, error) {
	settingValue, err := rcs.ds.GetSettingAsInt(types.SettingNameReplicaReplenishmentWaitInterval)
	if err != nil {
		err = errors.Wrapf(err, "failed to get setting ReplicaReplenishmentWaitInterval")
		return 0, time.Time{}, err
	}
	waitInterval := time.Duration(settingValue) * time.Second

	lastDegradedAt, err := util.ParseTime(volume.Status.LastDegradedAt)
	if err != nil {
		err = errors.Wrapf(err, "failed to parse last degraded timestamp %v", volume.Status.LastDegradedAt)
		return 0, time.Time{}, err
	}

	now := rcs.nowHandler()
	timeOfNext := lastDegradedAt.Add(waitInterval)
	if now.After(timeOfNext) {
		// A replacement replica is needed now.
		return 0, time.Time{}, nil
	}

	return timeOfNext.Sub(now), timeOfNext, nil
}
