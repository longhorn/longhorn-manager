package monitor

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/jinzhu/copier"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/longhorn/go-common-libs/multierr"

	lhtypes "github.com/longhorn/go-common-libs/types"
	spdkdisk "github.com/longhorn/longhorn-spdk-engine/pkg/spdk"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	DiskMonitorSyncPeriod = 30 * time.Second

	// HealthDataUpdateInterval defines how often health data should be collected
	// Health data changes slowly, so we don't need to check as frequently as other metrics
	HealthDataUpdateInterval = 10 * time.Minute

	volumeMetaData = "volume.meta"

	diskMessageMaxLength = 1024
)

type DiskServiceClient struct {
	c   *engineapi.DiskService
	err error
}

type DiskMonitor struct {
	*baseMonitor

	nodeName        string
	checkVolumeMeta bool

	collectedDataLock sync.RWMutex
	collectedData     map[string]*CollectedDiskInfo

	syncCallback func(key string)

	getDiskStatHandler          GetDiskStatHandler
	getDiskHealthHandler        GetDiskHealthHandler
	getDiskConfigHandler        GetDiskConfigHandler
	generateDiskConfigHandler   GenerateDiskConfigHandler
	getReplicaDataStoresHandler GetReplicaDataStoresHandler
	resolveHostDeviceNumbers    HostDeviceNumbersResolver
}

type CollectedDiskInfo struct {
	Path                      string
	NodeOrDiskEvicted         bool
	DiskStat                  *lhtypes.DiskStat
	DiskName                  string
	DiskUUID                  string
	DiskDriver                longhorn.DiskDriver
	Condition                 *longhorn.Condition
	OrphanedReplicaDataStores map[string]string
	InstanceManagerName       string
	HealthData                map[string]longhorn.HealthData
	HealthDataLastCollectedAt time.Time
	// HealthDataCondition is the result of the latest health data collection. It is
	// nil when no collection has been attempted.
	HealthDataCondition *longhorn.Condition
}

type GetDiskStatHandler func(longhorn.DiskType, string, string, longhorn.DiskDriver, *DiskServiceClient) (*lhtypes.DiskStat, error)
type GetDiskHealthHandler func(longhorn.DiskType, string, string, longhorn.DiskDriver, time.Time, *DiskServiceClient, logrus.FieldLogger) (map[string]longhorn.HealthData, time.Time, error)
type GetDiskConfigHandler func(longhorn.DiskType, string, string, longhorn.DiskDriver, *DiskServiceClient) (*util.DiskConfig, error)
type GenerateDiskConfigHandler func(longhorn.DiskType, string, string, string, string, longhorn.ProvisioningMode, *DiskServiceClient, *datastore.DataStore) (*util.DiskConfig, error)
type GetReplicaDataStoresHandler func(longhorn.DiskType, *longhorn.Node, string, string, string, string, *DiskServiceClient) (map[string]string, error)

func NewDiskMonitor(logger logrus.FieldLogger, ds *datastore.DataStore, nodeName string, syncCallback func(key string)) (*DiskMonitor, error) {
	ctx, quit := context.WithCancel(context.Background())

	m := &DiskMonitor{
		baseMonitor: newBaseMonitor(ctx, quit, logger, ds, DiskMonitorSyncPeriod),

		nodeName:        nodeName,
		checkVolumeMeta: true,

		collectedDataLock: sync.RWMutex{},
		collectedData:     make(map[string]*CollectedDiskInfo, 0),

		syncCallback: syncCallback,

		getDiskStatHandler:          getDiskStat,
		getDiskHealthHandler:        getDiskHealth,
		getDiskConfigHandler:        getDiskConfig,
		generateDiskConfigHandler:   generateDiskConfig,
		getReplicaDataStoresHandler: getReplicaDataStores,
		resolveHostDeviceNumbers:    resolveHostDeviceNumbers,
	}

	go m.Start()

	return m, nil
}

func (m *DiskMonitor) Start() {
	if err := wait.PollUntilContextCancel(m.ctx, m.syncPeriod, false, func(context.Context) (bool, error) {
		if err := m.run(struct{}{}); err != nil {
			m.logger.WithError(err).Error("Stopped monitoring disks")
		}
		return false, nil
	}); err != nil {
		if errors.Is(err, context.Canceled) {
			m.logger.WithError(err).Warn("Disk monitor is stopped")
		} else {
			m.logger.WithError(err).Error("Failed to start disk monitor")
		}
	}
}

func (m *DiskMonitor) Stop() {
	m.quit()
}

func (m *DiskMonitor) RunOnce() error {
	return m.run(struct{}{})
}

func (m *DiskMonitor) UpdateConfiguration(map[string]interface{}) error {
	return nil
}

func (m *DiskMonitor) GetCollectedData() (interface{}, error) {
	m.collectedDataLock.RLock()
	defer m.collectedDataLock.RUnlock()

	data := make(map[string]*CollectedDiskInfo, 0)
	if err := copier.CopyWithOption(&data, &m.collectedData, copier.Option{IgnoreEmpty: true, DeepCopy: true}); err != nil {
		return data, errors.Wrap(err, "failed to copy node monitor collected data")
	}

	return data, nil
}

func (m *DiskMonitor) run(value interface{}) error {
	node, err := m.ds.GetNode(m.nodeName)
	if err != nil {
		return errors.Wrapf(err, "failed to get longhorn node %v", m.nodeName)
	}

	if node.DeletionTimestamp != nil {
		logrus.Infof("Skipping disk monitoring for node %v: node is being deleted", m.nodeName)
		return nil
	}

	collectedData := m.collectDiskData(node)
	if !reflect.DeepEqual(m.collectedData, collectedData) {
		func() {
			m.collectedDataLock.Lock()
			defer m.collectedDataLock.Unlock()
			m.collectedData = collectedData
		}()

		key := node.Namespace + "/" + m.nodeName
		m.syncCallback(key)
	}

	return nil
}

func (m *DiskMonitor) getRunningInstanceManagerRO(dataEngine longhorn.DataEngineType) (*longhorn.InstanceManager, error) {
	switch dataEngine {
	case longhorn.DataEngineTypeV1:
		return m.ds.GetDefaultInstanceManagerByNodeRO(m.nodeName, dataEngine)
	case longhorn.DataEngineTypeV2, longhorn.DataEngineTypeLocal:
		im, err := m.ds.GetDefaultInstanceManagerByNodeRO(m.nodeName, dataEngine)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get default instance manager for node %v", m.nodeName)
		}
		if im.Status.CurrentState == longhorn.InstanceManagerStateRunning {
			return im, nil
		}
		ims, err := m.ds.ListInstanceManagersByNodeRO(m.nodeName, longhorn.InstanceManagerTypeAllInOne, dataEngine)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to list instance managers for node %v", m.nodeName)
		}
		for _, im := range ims {
			if im.Status.CurrentState == longhorn.InstanceManagerStateRunning {
				return im, nil
			}
		}
		return nil, fmt.Errorf("failed to find running instance manager for node %v", m.nodeName)
	}
	return nil, fmt.Errorf("unknown data engine %v", dataEngine)
}

func (m *DiskMonitor) newDiskServiceClients() map[longhorn.DataEngineType]*DiskServiceClient {
	clients := map[longhorn.DataEngineType]*DiskServiceClient{}

	dataEngines := m.ds.GetDataEngines()

	for dataEngine := range dataEngines {
		// so we can skip it for now.
		if types.IsDataEngineV1(dataEngine) {
			continue
		}

		var client *engineapi.DiskService

		im, err := m.getRunningInstanceManagerRO(dataEngine)
		if err == nil {
			client, err = engineapi.NewDiskServiceClient(im, m.logger)
		}

		clients[dataEngine] = &DiskServiceClient{
			c:   client,
			err: err,
		}
	}

	return clients
}

func (m *DiskMonitor) closeDiskServiceClients(clients map[longhorn.DataEngineType]*DiskServiceClient) {
	for _, client := range clients {
		if client.c != nil {
			client.c.Close()
			client.c = nil
		}
	}
}

// Collect disk data and generate disk UUID blindly.
func (m *DiskMonitor) collectDiskData(node *longhorn.Node) map[string]*CollectedDiskInfo {
	diskInfoMap := make(map[string]*CollectedDiskInfo, 0)

	monitorDiskHealth := true
	if enabled, err := m.ds.GetSettingAsBool(types.SettingNameNodeDiskHealthMonitoring); err != nil {
		m.logger.WithError(err).Warn("Failed to get node disk health monitoring setting, defaulting to enabled")
	} else {
		monitorDiskHealth = enabled
	}

	diskServiceClients := m.newDiskServiceClients()
	defer func() {
		m.closeDiskServiceClients(diskServiceClients)
	}()

	for diskName, disk := range node.Spec.Disks {
		dataEngine := util.GetDataEngineForDiskType(disk.Type)
		diskServiceClient := diskServiceClients[dataEngine]
		orphanedReplicaDataStores := map[string]string{}
		nodeOrDiskEvicted := isNodeOrDiskEvicted(node, disk)

		diskDriver := longhorn.DiskDriverNone
		recordedDiskUUID := ""
		if node.Status.DiskStatus != nil {
			if diskStatus, ok := node.Status.DiskStatus[diskName]; ok && diskStatus != nil {
				diskDriver = diskStatus.DiskDriver
				recordedDiskUUID = diskStatus.DiskUUID
			}
		}
		// The recorded driver wins over the spec so that a re-creation reuses the
		// driver that was already resolved for this disk.
		requestedDiskDriver := disk.DiskDriver
		if diskDriver != longhorn.DiskDriverNone {
			requestedDiskDriver = diskDriver
		}

		instanceManagerName := ""
		errs := multierr.NewMultiError()
		errReason := ""

		if diskServiceClient == nil {
			if types.IsDataEngineV2(dataEngine) || types.IsDataEngineLocal(dataEngine) {
				errs.Append("errors", fmt.Errorf("data engine is disabled"))
				errReason = string(longhorn.DiskConditionReasonDiskServiceUnreachable)
			} else {
				// TODO: disk service is currently not used by filesystem-type disk for v1 data engine.
				if im, err := m.ds.GetDefaultInstanceManagerByNodeRO(m.nodeName, dataEngine); err != nil {
					errs.Append("errors", err)
					errReason = string(longhorn.DiskConditionReasonDiskServiceUnreachable)
				} else {
					instanceManagerName = im.Name
				}
			}
		} else if diskServiceClient.err != nil {
			errs.Append("errors", diskServiceClient.err)
			errReason = string(longhorn.DiskConditionReasonDiskServiceUnreachable)
		} else {
			instanceManagerName = diskServiceClient.c.GetInstanceManagerName()
		}

		diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
			orphanedReplicaDataStores, instanceManagerName, errReason, errs.Error())

		diskConfig, err := m.getDiskConfigHandler(disk.Type, diskName, disk.Path, diskDriver, diskServiceClient)
		if err != nil {
			if !types.ErrorIsNotFound(err) {
				errs.Append("errors", errors.Wrap(err, "failed to get disk config"))

				diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
					orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo),
					fmt.Sprintf("Disk %v(%v) on node %v is not ready: %v", diskName, disk.Path, node.Name, errs.Error()))
				continue
			}

			// A filesystem-type disk with a recorded UUID already has a disk config, so a missing one means the
			// data path is not mounted yet or the disk was replaced. Generating a config here would write it to
			// whatever is behind the path, such as the root filesystem, under a new UUID.
			if disk.Type == longhorn.DiskTypeFilesystem && recordedDiskUUID != "" {
				diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
					orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonDiskFilesystemChanged),
					fmt.Sprintf("Disk %v(%v) on node %v is not ready: failed to find the disk config file while disk UUID %v is recorded", diskName, disk.Path, node.Name, recordedDiskUUID))
				continue
			}

			// The webhook's duplicate device check compares path strings only;
			// resolve the real devices on the host before creating anything on
			// them, so an aliased path cannot hand one device to two disks.
			if ownershipErr := verifyDiskDeviceOwnership(node.Spec.Disks, diskName, m.resolveHostDeviceNumbers); ownershipErr != nil {
				errs.Append("errors", ownershipErr)
				diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
					orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo),
					fmt.Sprintf("Disk %v(%v) on node %v is not ready: %v", diskName, disk.Path, node.Name, errs.Error()))
				continue
			}

			// Filesystem-type disk
			//   Blindly check or generate disk config.
			//   The handling of all disks containing the same fsid will be done in NodeController.
			// Block-type disk
			//   Create a bdev lvstore
			diskConfig, err = m.generateDiskConfigHandler(disk.Type, diskName, recordedDiskUUID, disk.Path, string(requestedDiskDriver), disk.ProvisioningMode, diskServiceClient, m.ds)
			if err != nil {
				errs.Append("errors", errors.Wrap(err, "failed to generate disk config"))

				diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
					orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo),
					fmt.Sprintf("Disk %v(%v) on node %v is not ready: %v", diskName, disk.Path, node.Name, errs.Error()))
				continue
			}
		} else if disk.Type == longhorn.DiskTypeBlock && diskConfig.State == string(spdkdisk.DiskStateError) {
			// The disk service keeps a failed disk in the error state until it is asked
			// to create it again, so retry here instead of waiting for an instance
			// manager restart.
			m.logger.Warnf("Retrying the creation of disk %v(%v) on node %v after a previous failure: %v",
				diskName, disk.Path, node.Name, diskConfig.Message)

			previousMessage := diskConfig.Message

			var retriedDiskConfig *util.DiskConfig
			retryErr := verifyDiskDeviceOwnership(node.Spec.Disks, diskName, m.resolveHostDeviceNumbers)
			if retryErr == nil {
				retriedDiskConfig, retryErr = m.generateDiskConfigHandler(disk.Type, diskName, recordedDiskUUID, disk.Path, string(requestedDiskDriver), disk.ProvisioningMode, diskServiceClient, m.ds)
			}
			if retryErr != nil {
				errs.Append("errors", errors.Wrap(retryErr, "failed to retry disk creation"))
			} else {
				diskConfig = retriedDiskConfig
				// A retried disk restarts from the creating state with no message, so keep
				// reporting the previous failure until the retry reaches a conclusion.
				if diskConfig.Message == "" {
					diskConfig.Message = previousMessage
				}
			}
		}

		if diskConfig.State != string(spdkdisk.DiskStateReady) {
			if diskConfig.Message != "" {
				errs.Append("errors", fmt.Errorf("disk is not in ready state, current state: %v, message: %v", diskConfig.State, truncateDiskMessage(diskConfig.Message)))
			} else {
				errs.Append("errors", fmt.Errorf("disk is not in ready state, current state: %v", diskConfig.State))
			}

			diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
				orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo),
				fmt.Sprintf("Disk %v(%v) on node %v is not ready: %v", diskName, disk.Path, node.Name, errs.Error()))
			continue
		}

		stat, err := m.getDiskStatHandler(disk.Type, diskName, disk.Path, diskDriver, diskServiceClient)
		if err != nil {
			errs.Append("errors", errors.Wrap(err, "failed to get disk stat"))

			diskInfoMap[diskName] = NewDiskInfo(diskName, recordedDiskUUID, disk.Path, requestedDiskDriver, nodeOrDiskEvicted, nil,
				orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo),
				fmt.Sprintf("Disk %v(%v) on node %v is not ready: %v", diskName, disk.Path, node.Name, errs.Error()))
			continue
		}

		// The replica data stores only feed orphan detection, so failing to list them must neither skip the disk,
		// which would publish the placeholder entry without a disk stat, nor report a disk with a valid config and
		// stat as not ready. The orphaned set is left nil so that the node controller keeps the existing orphans.
		replicaDataStores, err := m.getReplicaDataStoresHandler(disk.Type, node, diskName, diskConfig.DiskUUID, disk.Path, string(disk.DiskDriver), diskServiceClient)
		if err != nil {
			m.logger.WithError(err).Warnf("Failed to get replica data stores for disk %v(%v) on node %v", diskName, disk.Path, node.Name)
			orphanedReplicaDataStores = nil
		} else if replicaDataStores == nil {
			// The replica data stores are unknown, for example because the saved disk status is not ready yet.
			orphanedReplicaDataStores = nil
		} else if orphanedReplicaDataStores, err = m.getOrphanedReplicaDataStores(disk.Type, diskConfig.DiskUUID, disk.Path, replicaDataStores); err != nil {
			m.logger.WithError(err).Warnf("Failed to get orphaned replica data stores for disk %v(%v) on node %v", diskName, disk.Path, node.Name)
			orphanedReplicaDataStores = nil
		}

		diskInfoMap[diskName] = NewDiskInfo(diskConfig.DiskName, diskConfig.DiskUUID, disk.Path, diskConfig.DiskDriver, nodeOrDiskEvicted, stat,
			orphanedReplicaDataStores, instanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo), "")

		previousHealthDataCondition := types.GetCondition(nil, longhorn.DiskConditionTypeHealthDataCollected)
		if node.Status.DiskStatus != nil {
			if diskStatus, ok := node.Status.DiskStatus[diskName]; ok && diskStatus != nil {
				// Preserve existing health data to avoid losing it between collection intervals
				diskInfoMap[diskName].HealthData = diskStatus.HealthData
				diskInfoMap[diskName].HealthDataLastCollectedAt = diskStatus.HealthDataLastCollectedAt.Time
				previousHealthDataCondition = types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeHealthDataCollected)
				if monitorDiskHealth && previousHealthDataCondition.Status != longhorn.ConditionStatusUnknown {
					// Timestamps are maintained by the controller, not collection results.
					previousHealthDataCondition.LastProbeTime = ""
					previousHealthDataCondition.LastTransitionTime = ""
					diskInfoMap[diskName].HealthDataCondition = &previousHealthDataCondition
				}
			}
		}

		if monitorDiskHealth {
			lastCollectedAt := diskInfoMap[diskName].HealthDataLastCollectedAt
			healthData, collectedAt, err := m.getDiskHealthHandler(disk.Type, diskName, disk.Path, diskConfig.DiskDriver, lastCollectedAt, diskServiceClient, m.logger)
			if err != nil {
				// Only warn on the first failure. The failure is recorded in the disk
				// condition, so the subsequent ones would just flood the log.
				log := m.logger.WithError(err)
				if previousHealthDataCondition.Status == longhorn.ConditionStatusFalse {
					log.Debugf("Failed to get disk health for disk %v(%v) on node %v", diskName, disk.Path, node.Name)
				} else {
					log.Warnf("Failed to get disk health for disk %v(%v) on node %v", diskName, disk.Path, node.Name)
				}
				diskInfoMap[diskName].HealthDataCondition = &longhorn.Condition{
					Type:    longhorn.DiskConditionTypeHealthDataCollected,
					Status:  longhorn.ConditionStatusFalse,
					Reason:  longhorn.DiskConditionReasonHealthDataCollectionFailed,
					Message: fmt.Sprintf("Failed to collect health data for disk %v(%v) on node %v: %v", diskName, disk.Path, node.Name, truncateDiskMessage(err.Error())),
				}
			} else {
				if healthData != nil {
					diskInfoMap[diskName].HealthData = healthData
				}
				// The handler returns the last collection time when the collection is skipped.
				if !collectedAt.Equal(lastCollectedAt) {
					diskInfoMap[diskName].HealthDataCondition = &longhorn.Condition{
						Type:    longhorn.DiskConditionTypeHealthDataCollected,
						Status:  longhorn.ConditionStatusTrue,
						Message: fmt.Sprintf("Health data for disk %v(%v) on node %v is collected", diskName, disk.Path, node.Name),
					}
				}
			}

			diskInfoMap[diskName].HealthDataLastCollectedAt = collectedAt
		}
	}

	return diskInfoMap
}

func isNodeOrDiskEvicted(node *longhorn.Node, disk longhorn.DiskSpec) bool {
	return node.Spec.EvictionRequested || disk.EvictionRequested
}

// truncateDiskMessage bounds a message reported by the disk service, since it
// ends up in the node CR and may embed arbitrary command output.
func truncateDiskMessage(message string) string {
	if len(message) <= diskMessageMaxLength {
		return message
	}
	// Cutting on a byte boundary can split a rune and produce invalid UTF-8,
	// which the API server rejects.
	return strings.ToValidUTF8(message[:diskMessageMaxLength], "") + "..."
}

func getReplicaDataStores(diskType longhorn.DiskType, node *longhorn.Node, diskName, diskUUID, diskPath, diskDriver string, client *DiskServiceClient) (map[string]string, error) {
	switch diskType {
	case longhorn.DiskTypeFilesystem:
		return getReplicaDirectoryNames(node, diskName, diskUUID, diskPath)
	case longhorn.DiskTypeBlock:
		// Until the node status with the disk Ready is saved, other controllers can still read the old disk status and
		// make wrong decisions about an orphan created from this disk. Report the data stores as unknown (nil), not
		// empty, so that the existing orphans of the disk are not removed as missing.
		if !canCollectDiskData(node, diskName, diskUUID, diskPath) {
			return nil, nil
		}
		return getSpdkReplicaInstanceNames(client, string(diskType), diskName, diskUUID, diskDriver)
	case longhorn.DiskTypeLVM:
		// TODO: Discover replica LVs so abandoned local replica data can be
		// detected and managed as Longhorn orphan data.
		return map[string]string{}, nil
	default:
		return nil, fmt.Errorf("unknown disk type %v", diskType)
	}
}

func getReplicaDirectoryNames(node *longhorn.Node, diskName, diskUUID, diskPath string) (map[string]string, error) {
	if !canCollectDiskData(node, diskName, diskUUID, diskPath) {
		return map[string]string{}, nil
	}

	possibleReplicaDirectoryNames, err := util.GetPossibleReplicaDirectoryNames(diskPath)
	if err != nil {
		logrus.WithError(err).Errorf("Failed to get possible replica directories in disk %v on node %v", diskPath, node.Name)
		return map[string]string{}, nil
	}

	return possibleReplicaDirectoryNames, nil
}

func canCollectDiskData(node *longhorn.Node, diskName, diskUUID, diskPath string) bool {
	return !node.Spec.EvictionRequested &&
		!node.Spec.Disks[diskName].EvictionRequested &&
		node.Spec.Disks[diskName].Path == diskPath &&
		node.Status.DiskStatus != nil &&
		node.Status.DiskStatus[diskName] != nil &&
		node.Status.DiskStatus[diskName].DiskUUID == diskUUID &&
		types.GetCondition(node.Status.DiskStatus[diskName].Conditions, longhorn.DiskConditionTypeReady).Status == longhorn.ConditionStatusTrue
}

func NewDiskInfo(diskName, diskUUID, diskPath string, diskDriver longhorn.DiskDriver, nodeOrDiskEvicted bool, stat *lhtypes.DiskStat,
	orphanedReplicaDataStores map[string]string, instanceManagerName string, errorReason, errorMessage string) *CollectedDiskInfo {
	diskInfo := &CollectedDiskInfo{
		DiskName:                  diskName,
		DiskUUID:                  diskUUID,
		Path:                      diskPath,
		NodeOrDiskEvicted:         nodeOrDiskEvicted,
		DiskDriver:                diskDriver,
		DiskStat:                  stat,
		OrphanedReplicaDataStores: orphanedReplicaDataStores,
		InstanceManagerName:       instanceManagerName,
	}

	if errorMessage != "" {
		diskInfo.Condition = &longhorn.Condition{
			Type:    longhorn.DiskConditionTypeError,
			Status:  longhorn.ConditionStatusFalse,
			Reason:  errorReason,
			Message: errorMessage,
		}
	}

	return diskInfo
}

func (m *DiskMonitor) getOrphanedReplicaDataStores(diskType longhorn.DiskType, diskUUID, diskPath string, replicaDataStores map[string]string) (map[string]string, error) {
	switch diskType {
	case longhorn.DiskTypeFilesystem:
		return m.getOrphanedReplicaDirectoryNames(diskUUID, diskPath, replicaDataStores)
	case longhorn.DiskTypeBlock:
		return m.getOrphanedReplicaLvolNames(replicaDataStores)
	case longhorn.DiskTypeLVM:
		// TODO: Identify local replica LVs without matching Replica CRs after
		// local replica data-store discovery is implemented.
		return map[string]string{}, nil
	default:
		return nil, fmt.Errorf("unknown disk type %v", diskType)
	}
}

func (m *DiskMonitor) getOrphanedReplicaLvolNames(replicaDataStores map[string]string) (map[string]string, error) {
	if len(replicaDataStores) == 0 {
		return map[string]string{}, nil
	}

	for name := range replicaDataStores {
		_, err := m.ds.GetReplica(name)
		if err == nil || !datastore.ErrorIsNotFound(err) || name == "" {
			delete(replicaDataStores, name)
		}
	}

	return replicaDataStores, nil
}

func (m *DiskMonitor) getOrphanedReplicaDirectoryNames(diskUUID, diskPath string, replicaDataStores map[string]string) (map[string]string, error) {
	if len(replicaDataStores) == 0 {
		return map[string]string{}, nil
	}

	// Find out the orphaned directories by checking with replica CRs
	replicas, err := m.ds.ListReplicasByDiskUUID(diskUUID)
	if err != nil {
		m.logger.WithError(err).Errorf("Failed to list replicas for disk UUID %v", diskUUID)
		return map[string]string{}, nil
	}

	for _, replica := range replicas {
		if replica.Spec.DiskPath == diskPath {
			delete(replicaDataStores, replica.Spec.DataDirectoryName)
		}
	}

	if m.checkVolumeMeta {
		for name := range replicaDataStores {
			if err := isVolumeMetaFileExist(diskPath, name); err != nil {
				delete(replicaDataStores, name)
			}
		}
	}

	return replicaDataStores, nil
}

func isVolumeMetaFileExist(diskPath, replicaDirectoryName string) error {
	path := filepath.Join(diskPath, "replicas", replicaDirectoryName, volumeMetaData)
	_, err := util.GetVolumeMeta(path)
	return err
}

func GetDiskNamesFromDiskMap(diskInfoMap map[string]*CollectedDiskInfo) []string {
	disks := []string{}
	for diskName := range diskInfoMap {
		disks = append(disks, diskName)
	}
	return disks
}
