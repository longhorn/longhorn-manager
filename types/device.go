package types

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"

	lhns "github.com/longhorn/go-common-libs/ns"
)

func GetDeviceTypeOf(mountPath string) (string, error) {
	result, err := lhns.RunFunc(func() (any, error) {
		resolvedPath, err := filepath.EvalSymlinks(mountPath)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to resolve disk path %s", mountPath)
		}
		// /proc/mounts follows the main thread, which remains in the container.
		return getDevicePathOf(resolvedPath, "/proc/thread-self/mounts")
	}, 0)
	if err != nil {
		return "", err
	}

	devicePath, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("unexpected device path result for %s: %T", mountPath, result)
	}
	return GetBlockDeviceType(devicePath)
}

func getDevicePathOf(mountPath, procMountPath string) (string, error) {
	content, err := os.ReadFile(procMountPath)
	if err != nil {
		return "", errors.Wrapf(err, "failed to read mount file %s", procMountPath)
	}

	mountPath = filepath.Clean(mountPath)
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	devicePath := ""
	longestMountPointLength := 0
	for _, line := range strings.Split(string(content), "\n") {
		// device mountpoint filesystemtype options dump pass
		fields := strings.FieldsFunc(line, func(r rune) bool {
			return r == ' ' || r == '\t'
		})
		if len(fields) < 2 {
			continue
		}
		mountPoint := filepath.Clean(unescape.Replace(fields[1]))
		if mountPath != mountPoint && !strings.HasPrefix(mountPath, strings.TrimSuffix(mountPoint, "/")+"/") {
			continue
		}
		if len(mountPoint) > longestMountPointLength {
			// Classify the mounted device itself, including RAID and LVM devices.
			devicePath = unescape.Replace(fields[0])
			longestMountPointLength = len(mountPoint)
		}
	}
	if devicePath == "" {
		return "", fmt.Errorf("cannot find device path of %v", mountPath)
	}
	return devicePath, nil
}

func GetBlockDeviceType(devicePath string) (string, error) {
	// Check if device rotational file exist
	deviceID := filepath.Base(devicePath)
	rotationalPath := fmt.Sprintf("/sys/block/%s/queue/rotational", deviceID)
	_, err := os.Stat(rotationalPath)
	if err != nil {
		if os.IsNotExist(err) {
			deviceName := filepath.Base(devicePath)
			linkPath := fmt.Sprintf("/sys/class/block/%s/..", deviceName)
			// Use filepath.EvalSymlinks() to resolve the symbolic link
			// Returned parentPath looks like /sys/devices/pci0000:00/0000:00:1d.0/0000:3d:00.0/nvme/nvme0/nvme0n1
			parentDevicePath, err := filepath.EvalSymlinks(linkPath)
			if err != nil {
				return "", err
			}

			// Try to get the device type of the parent device
			return GetBlockDeviceType(parentDevicePath)

		}
		return "", errors.Wrapf(err, "failed to get %v file information", rotationalPath)
	}

	// Read the contents of the partition rational file.
	contents, err := os.ReadFile(rotationalPath)
	if err != nil {
		return "", err
	}

	// Convert the byte slice to a string and trim any whitespace.
	content := strings.TrimSpace(string(contents))
	switch content {
	case "0":
		if strings.HasPrefix(strings.ToLower(deviceID), "nvme") {
			return "NVMe", nil
		}
		return "SSD", nil
	case "1":
		return "HDD", nil
	default:
		return "", fmt.Errorf("unexpected content in %v: %v", rotationalPath, content)
	}
}
