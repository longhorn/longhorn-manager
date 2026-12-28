package monitor

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	lhns "github.com/longhorn/go-common-libs/ns"
	lhtypes "github.com/longhorn/go-common-libs/types"

	imapi "github.com/longhorn/longhorn-instance-manager/pkg/api"
	spdkdisk "github.com/longhorn/longhorn-spdk-engine/pkg/spdk"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	defaultBlockSize      = 512
	uuidGenerationRetries = 20
)

// GetDiskStat returns the disk stat of the given directory
func getDiskStat(diskType longhorn.DiskType, diskName, diskPath string, diskDriver longhorn.DiskDriver, client *DiskServiceClient) (stat *lhtypes.DiskStat, err error) {
	switch diskType {
	case longhorn.DiskTypeFilesystem:
		return lhns.GetDiskStat(diskPath)
	case longhorn.DiskTypeBlock, longhorn.DiskTypeLVM:
		return getDiskServiceDiskStat(client, diskType, diskName, diskPath, diskDriver)
	default:
		return nil, fmt.Errorf("unknown disk type %v", diskType)
	}
}

func getDiskServiceDiskStat(client *DiskServiceClient, diskType longhorn.DiskType, diskName, diskPath string, diskDriver longhorn.DiskDriver) (stat *lhtypes.DiskStat, err error) {
	if client == nil || client.c == nil {
		return nil, errors.New("disk service client is nil")
	}

	info, err := client.c.DiskGet(string(diskType), diskName, diskPath, string(diskDriver))
	if err != nil {
		return nil, err
	}

	return &lhtypes.DiskStat{
		DiskID:           info.ID,
		Name:             info.Name,
		Path:             info.Path,
		Type:             info.Type,
		Driver:           lhtypes.DiskDriver(info.Driver),
		TotalBlocks:      info.TotalBlocks,
		FreeBlocks:       info.FreeBlocks,
		BlockSize:        info.BlockSize,
		StorageMaximum:   info.TotalSize,
		StorageAvailable: info.FreeSize,
	}, nil
}

func getDiskHealth(diskType longhorn.DiskType, diskName, diskPath string, diskDriver longhorn.DiskDriver, lastCollectedAt time.Time, client *DiskServiceClient, logger logrus.FieldLogger) (map[string]longhorn.HealthData, time.Time, error) {
	// Skip if health data was collected recently.
	if time.Since(lastCollectedAt) < HealthDataUpdateInterval {
		return nil, lastCollectedAt, nil
	}

	logger.WithField("diskType", diskType).Debugf("Collecting health data for disk %s", diskName)

	var err error
	var healthData map[string]longhorn.HealthData

	switch diskType {
	case longhorn.DiskTypeFilesystem:
		healthData, err = getHealthDataFromMountPath(diskName, diskPath, logger)
	case longhorn.DiskTypeBlock:
		healthData, err = getBlockDiskHealth(diskName, diskPath, diskDriver, client, logger)
	case longhorn.DiskTypeLVM:
		healthData, err = getLVMDiskHealth(diskName, diskPath, logger)
	default:
		healthData = nil
		err = fmt.Errorf("unknown disk type %v", diskType)
	}

	// Second precision, matching the value decoded from the Node CR.
	return healthData, time.Now().Truncate(time.Second), err
}

func getBlockDiskHealth(diskName, diskPath string, diskDriver longhorn.DiskDriver, client *DiskServiceClient, logger logrus.FieldLogger) (map[string]longhorn.HealthData, error) {
	switch diskDriver {
	case longhorn.DiskDriverAio:
		// AIO driver doesn't claim device exclusively, so smartctl can access it directly
		return getHealthDataFromBlockDevice(diskName, diskPath, logger)
	case longhorn.DiskDriverNvme:
		// NVME driver claims device exclusively, use SPDK health info instead
		if client == nil || client.c == nil {
			return nil, errors.New("disk service client is nil")
		}
		return getHealthDataFromControllerHealthInfo(diskName, diskPath, client.c, logger)
	default:
		return nil, fmt.Errorf("unknown block disk driver %v", diskDriver)
	}
}

func getHealthDataFromMountPath(diskName, diskPath string, logger logrus.FieldLogger) (map[string]longhorn.HealthData, error) {
	// Collect SMART data - resolves mount path to physical device(s)
	healthData, err := util.CollectHealthDataFromMountPath(diskPath, diskName, logger)
	if err != nil {
		return nil, err
	}

	return healthData, nil
}

func getHealthDataFromBlockDevice(diskName, diskPath string, logger logrus.FieldLogger) (map[string]longhorn.HealthData, error) {
	// Collect health data directly from the block device without mount path resolution
	healthData, err := util.CollectHealthDataForBlockDevice(diskPath, diskName, logger)
	if err != nil {
		return nil, err
	}

	return healthData, nil
}

// getLVMDiskHealth collects the health of every block device of a local data
// engine disk.
func getLVMDiskHealth(diskName, diskPath string, logger logrus.FieldLogger) (map[string]longhorn.HealthData, error) {
	return util.CollectHealthDataForBlockDevices(types.SplitLVMDiskPath(diskPath), diskName, logger)
}

type diskHealthClient interface {
	DiskHealthGet(diskType, diskName, diskPath, diskDriver string) (*imapi.DiskHealth, error)
}

func getHealthDataFromControllerHealthInfo(diskName, diskPath string, client diskHealthClient, logger logrus.FieldLogger) (map[string]longhorn.HealthData, error) {
	if client == nil {
		return nil, errors.New("disk service client is nil")
	}

	log := logger.WithFields(logrus.Fields{
		"diskName": diskName,
		"diskPath": diskPath,
	})
	log.Debugf("Collecting controller health info for NVME disk")

	// Get health data from SPDK via disk service
	health, err := client.DiskHealthGet(string(longhorn.DiskTypeBlock), diskName, diskPath, string(longhorn.DiskDriverNvme))
	if err != nil {
		log.WithError(err).Debugf("Failed to get controller health info")
		return nil, err
	}

	// Map SPDK NVMe health data to SmartData format
	// Clamp temperature to non-negative and drop fractional part for schema compatibility
	temp := health.TemperatureCelsius
	if temp < 0 {
		temp = 0
	}
	healthData := map[string]longhorn.HealthData{
		diskName: {
			Source:          longhorn.HealthDataSourceSPDK,
			ModelName:       health.ModelNumber,
			SerialNumber:    health.SerialNumber,
			FirmwareVersion: health.FirmwareRevision,
			DiskName:        diskName,
			DiskType:        "nvme",
			Temperature:     uint8(temp),
			HealthStatus:    determineHealthStatus(health),
			Attributes:      convertNvmeHealthToAttributes(health),
		},
	}

	return healthData, nil
}

// determineHealthStatus evaluates NVMe health data to determine overall health status
func determineHealthStatus(health *imapi.DiskHealth) longhorn.HealthDataHealthStatus {
	// Critical warning bits indicate various health issues
	if health.CriticalWarning != 0 {
		return longhorn.HealthDataStatusFailed
	}

	// Check available spare threshold
	if health.AvailableSparePercentage < health.AvailableSpareThresholdPercentage {
		return longhorn.HealthDataStatusFailed
	}

	// Check media errors
	if health.MediaErrors > 0 {
		return longhorn.HealthDataStatusWarning
	}

	return longhorn.HealthDataStatusPassed
}

// convertNvmeHealthToAttributes converts NVMe health metrics to SMART attribute format
func convertNvmeHealthToAttributes(health *imapi.DiskHealth) []*longhorn.HealthAttribute {
	// TemperatureCelsius from SPDK is a float64 and may be negative when unavailable.
	// The CRD schema expects an integer (int64) encoded value for RawValue. Casting a
	// negative float directly to uint64 would overflow into a huge 1844.. number, which
	// then fails Kubernetes validation (reported as type number vs integer). We clamp
	// negatives to 0 and truncate fractional values toward zero.
	tempVal := health.TemperatureCelsius
	if tempVal < 0 {
		tempVal = 0
	}
	temperatureCelsius := uint64(tempVal)

	logrus.Infof("Converting NVMe health data to SMART attributes: %+v", health)

	attributes := []*longhorn.HealthAttribute{
		{
			Name:     "Critical Warning",
			RawValue: uint64(health.CriticalWarning),
		},
		{
			Name:     "Temperature Celsius",
			RawValue: temperatureCelsius,
			RawString: func() string {
				if health.TemperatureCelsius < 0 {
					return "unknown"
				}
				// We intentionally drop any fractional part.
				return fmt.Sprintf("%d Celsius", temperatureCelsius)
			}(),
		},
		{
			Name:     "Available Spare Percentage",
			RawValue: uint64(health.AvailableSparePercentage),
		},
		{
			Name:     "Available Spare Threshold Percentage",
			RawValue: uint64(health.AvailableSpareThresholdPercentage),
		},
		{
			Name:     "Percentage Used",
			RawValue: uint64(health.PercentageUsed),
		},
		{
			Name:     "Data Units Read",
			RawValue: health.DataUnitsRead,
		},
		{
			Name:     "Data Units Written",
			RawValue: health.DataUnitsWritten,
		},
		{
			Name:     "Host Read Commands",
			RawValue: health.HostReadCommands,
		},
		{
			Name:     "Host Write Commands",
			RawValue: health.HostWriteCommands,
		},
		{
			Name:     "Controller Busy Time",
			RawValue: health.ControllerBusyTime,
		},
		{
			Name:     "Power Cycles",
			RawValue: health.PowerCycles,
		},
		{
			Name:     "Power On Hours",
			RawValue: health.PowerOnHours,
		},
		{
			Name:     "Unsafe Shutdowns",
			RawValue: health.UnsafeShutdowns,
		},
		{
			Name:     "Media Errors",
			RawValue: health.MediaErrors,
		},
		{
			Name:     "Number of Error Log Entries",
			RawValue: health.NumErrLogEntries,
		},
		{
			Name:     "Warning Temperature Time Minutes",
			RawValue: health.WarningTemperatureTimeMinutes,
		},
		{
			Name:     "Critical Composite Temperature Time Minutes",
			RawValue: health.CriticalCompositeTemperatureTimeMinutes,
		},
	}

	return attributes
}

// getDiskConfig returns the disk config of the given directory
func getDiskConfig(diskType longhorn.DiskType, diskName, diskPath string, diskDriver longhorn.DiskDriver, client *DiskServiceClient) (*util.DiskConfig, error) {
	switch diskType {
	case longhorn.DiskTypeFilesystem:
		return getFilesystemTypeDiskConfig(diskPath)
	case longhorn.DiskTypeBlock, longhorn.DiskTypeLVM:
		return getDiskServiceDiskConfig(client, diskType, diskName, diskPath, diskDriver)
	default:
		return nil, fmt.Errorf("unknown disk type %v", diskType)
	}
}

func getFilesystemTypeDiskConfig(path string) (*util.DiskConfig, error) {
	var err error
	defer func() {
		err = errors.Wrapf(err, "failed to get disk config for %v", path)
	}()

	diskCfgFilePath := filepath.Join(path, util.DiskConfigFile)
	output, err := lhns.ReadFileContent(diskCfgFilePath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to read host disk config file %v", util.DiskConfigFile)
	}

	cfg := &util.DiskConfig{}
	if err := json.Unmarshal([]byte(output), cfg); err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal host %v content: %v", diskCfgFilePath, output)
	}

	// Filesystem type disk is always ready if the config file exists
	cfg.State = string(spdkdisk.DiskStateReady)

	return cfg, nil
}

func getDiskServiceDiskConfig(client *DiskServiceClient, diskType longhorn.DiskType, diskName, diskPath string, diskDriver longhorn.DiskDriver) (config *util.DiskConfig, err error) {
	if client == nil || client.c == nil {
		return nil, errors.New("disk service client is nil")
	}

	info, err := client.c.DiskGet(string(diskType), diskName, diskPath, string(diskDriver))
	if err != nil {
		if grpcstatus.Code(err) == grpccodes.NotFound {
			return nil, errors.Wrapf(err, "cannot find disk info")
		}
		return nil, err
	}

	getDiskName := func() string {
		if info.Name != "" {
			return info.Name
		}
		return diskName
	}

	return &util.DiskConfig{
		DiskName:   getDiskName(),
		DiskUUID:   info.UUID,
		DiskDriver: longhorn.DiskDriver(info.Driver),
		State:      info.State,
		Message:    info.Message,
	}, nil
}

// GenerateDiskConfig generates a disk config for the given directory
func generateDiskConfig(diskType longhorn.DiskType, diskName, diskUUID, diskPath, diskDriver string, provisioningMode longhorn.ProvisioningMode, client *DiskServiceClient, ds *datastore.DataStore) (*util.DiskConfig, error) {
	switch diskType {
	case longhorn.DiskTypeFilesystem:
		return generateFilesystemTypeDiskConfig(diskName, diskPath, ds)
	case longhorn.DiskTypeBlock, longhorn.DiskTypeLVM:
		return generateDiskServiceDiskConfig(client, diskType, diskName, diskUUID, diskPath, diskDriver, provisioningMode, defaultBlockSize)
	default:
		return nil, fmt.Errorf("unknown disk type %v", diskType)
	}
}

func generateFilesystemTypeDiskConfig(diskName, diskPath string, ds *datastore.DataStore) (*util.DiskConfig, error) {
	var err error
	defer func() {
		err = errors.Wrapf(err, "failed to generate disk config for %v", diskPath)
	}()

	allDiskUUIDFirstFourCharSet, err := ds.GetAllDiskUUIDFirstFourChar()
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get all diskUUIDs first four char set")
	}

	uuid, err := generateUniqueFirstFourCharUUID(allDiskUUIDFirstFourCharSet)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to generate unique disk UUID")
	}

	cfg := &util.DiskConfig{
		DiskName: diskName,
		DiskUUID: uuid,
		State:    string(spdkdisk.DiskStateReady),
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to marshal %+v", cfg)
	}

	diskCfgFilePath := filepath.Join(diskPath, util.DiskConfigFile)
	if _, err := lhns.GetFileInfo(diskCfgFilePath); err == nil {
		return nil, errors.Wrapf(err, "disk cfg on %v exists, cannot override", diskCfgFilePath)
	}

	defer func() {
		if err != nil {
			if derr := lhns.DeletePath(diskCfgFilePath); derr != nil {
				err = errors.Wrapf(err, "cleaning up disk config file %v failed with error: %v", diskCfgFilePath, derr)
			}
		}
	}()

	if err := lhns.WriteFile(diskCfgFilePath, string(encoded)); err != nil {
		return nil, err
	}

	if _, err := lhns.CreateDirectory(filepath.Join(diskPath, util.ReplicaDirectory), time.Now()); err != nil {
		return nil, errors.Wrapf(err, "failed to create replica subdirectory %v", diskPath)
	}

	if err := lhns.SyncFile(diskCfgFilePath); err != nil {
		return nil, err
	}

	// Syncing the file does not persist its entry in the parent directory. The recorded disk UUID is later used to
	// tell an unmounted or replaced disk from a new one, so make sure the config file and the replica subdirectory
	// are not lost after a crash once the UUID is reported.
	if _, err = lhns.RunFunc(func() (interface{}, error) {
		return nil, syncDirectory(diskPath)
	}, 0); err != nil {
		return nil, errors.Wrapf(err, "failed to sync disk path %v", diskPath)
	}

	return cfg, nil
}

// syncDirectory flushes the directory entries of the given directory to the disk.
func syncDirectory(dirPath string) error {
	dir, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	defer func() {
		if errClose := dir.Close(); errClose != nil {
			logrus.WithError(errClose).Warnf("Failed to close directory %v", dirPath)
		}
	}()

	return dir.Sync()
}

func generateDiskServiceDiskConfig(client *DiskServiceClient, diskType longhorn.DiskType, diskName, diskUUID, diskPath, diskDriver string, provisioningMode longhorn.ProvisioningMode, blockSize int64) (*util.DiskConfig, error) {
	if client == nil || client.c == nil {
		return nil, errors.New("disk service client is nil")
	}

	info, err := client.c.DiskCreate(string(diskType), diskName, diskUUID, diskPath, diskDriver, blockSize, string(provisioningMode))
	if err != nil {
		return nil, err
	}

	getDiskName := func() string {
		if info.Name != "" {
			return info.Name
		}
		return diskName
	}

	return &util.DiskConfig{
		DiskName:   getDiskName(),
		DiskUUID:   info.UUID,
		DiskDriver: longhorn.DiskDriver(info.Driver),
		State:      info.State,
		Message:    info.Message,
	}, nil
}

// DeleteDisk deletes the disk with the given name, uuid, path and driver
func DeleteDisk(diskType longhorn.DiskType, diskName, diskUUID, diskPath, diskDriver string, client *engineapi.DiskService) error {
	if client == nil {
		return errors.New("disk service client is nil")
	}

	// An lvm disk without a UUID never created its volume group, so there is
	// nothing to release, and deleting by path alone is dangerous: an aliased
	// path, e.g. a symlink to another disk's device, resolves to that disk's
	// volume group and would destroy it.
	if diskType == longhorn.DiskTypeLVM && diskUUID == "" {
		return nil
	}

	return client.DiskDelete(string(diskType), diskName, diskUUID, diskPath, diskDriver)
}

// getSpdkReplicaInstanceNames returns the replica lvol names of the given disk
func getSpdkReplicaInstanceNames(client *DiskServiceClient, diskType, diskName, diskUUID, diskDriver string) (map[string]string, error) {
	if client == nil || client.c == nil {
		return nil, errors.New("disk service client is nil")
	}

	instances, err := client.c.DiskReplicaInstanceList(diskType, diskName, diskUUID, diskDriver)
	if err != nil {
		return nil, err
	}

	instanceNames := map[string]string{}
	for name := range instances {
		instanceNames[name] = name
	}

	return instanceNames, nil
}

// HostDeviceNumbersResolver resolves each given path to the device numbers of
// the block device it names on the host, following symlinks. A path that does
// not name a block device is left out of the result.
type HostDeviceNumbersResolver func(paths []string) (map[string]uint64, error)

func resolveHostDeviceNumbers(paths []string) (map[string]uint64, error) {
	rawResult, err := lhns.RunFunc(func() (interface{}, error) {
		resolved := map[string]uint64{}
		for _, path := range paths {
			var stat unix.Stat_t
			if err := unix.Stat(path, &stat); err != nil {
				// A path that does not resolve claims no device; creating the
				// disk surfaces the problem itself.
				continue
			}
			if stat.Mode&unix.S_IFMT != unix.S_IFBLK {
				continue
			}
			resolved[path] = uint64(stat.Rdev)
		}
		return resolved, nil
	}, 0)
	if err != nil {
		return nil, err
	}
	resolved, ok := rawResult.(map[string]uint64)
	if !ok {
		return nil, fmt.Errorf("unexpected host device resolution result %T", rawResult)
	}
	return resolved, nil
}

// diskClaimedDevicePaths returns the block device paths a disk claims: the
// path itself for a block disk, each path element for an lvm disk. A
// filesystem disk's path is a directory, not a device.
func diskClaimedDevicePaths(disk longhorn.DiskSpec) []string {
	switch disk.Type {
	case longhorn.DiskTypeBlock:
		return []string{disk.Path}
	case longhorn.DiskTypeLVM:
		return types.SplitLVMDiskPath(disk.Path)
	default:
		return nil
	}
}

// verifyDiskDeviceOwnership refuses to create a disk whose block devices
// another disk of the node already claims under any path spelling. The
// admission webhook compares path strings only, since it cannot see the
// node's /dev, so an alias such as a /dev/disk/by-id link passes it; creating
// the disk would then overwrite the other disk's data in place, e.g. the SPDK
// blobstore of a v2 block disk.
func verifyDiskDeviceOwnership(disks map[string]longhorn.DiskSpec, diskName string, resolve HostDeviceNumbersResolver) error {
	candidates := diskClaimedDevicePaths(disks[diskName])
	if len(candidates) == 0 {
		return nil
	}

	var paths []string
	owners := map[string]string{}
	for name, disk := range disks {
		for _, path := range diskClaimedDevicePaths(disk) {
			paths = append(paths, path)
			if name != diskName {
				owners[path] = name
			}
		}
	}
	resolved, err := resolve(paths)
	if err != nil {
		return errors.Wrap(err, "failed to resolve the node's disk devices")
	}

	claimedBy := map[uint64]string{}
	for path, owner := range owners {
		if device, ok := resolved[path]; ok {
			claimedBy[device] = fmt.Sprintf("%v (%v)", owner, path)
		}
	}
	seen := map[uint64]string{}
	for _, path := range candidates {
		device, ok := resolved[path]
		if !ok {
			continue
		}
		if owner, taken := claimedBy[device]; taken {
			return fmt.Errorf("device %v of disk %v is already used by disk %v", path, diskName, owner)
		}
		if previous, listed := seen[device]; listed && previous != path {
			return fmt.Errorf("disk %v lists the same device twice, as %v and %v", diskName, previous, path)
		}
		seen[device] = path
	}
	return nil
}

func generateUniqueFirstFourCharUUID(allDiskUUIDFirstFourCharSet map[string]bool) (string, error) {
	for i := 0; i < uuidGenerationRetries; i++ {
		uuid := util.UUID()
		prefix := uuid[:4]
		if !allDiskUUIDFirstFourCharSet[prefix] {
			return uuid, nil
		}
	}
	return "", fmt.Errorf("failed to generate UUID with unique prefix after %v attempts", uuidGenerationRetries)
}
