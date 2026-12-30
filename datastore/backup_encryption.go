package datastore

import (
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/cockroachdb/errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	btypes "github.com/longhorn/backupstore/types"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const backupEncryptionKeySize = 32

// ResolveBackupEncryptionSecret returns the intended backup encryption Secret: the volume's
// own Secret takes precedence over the global setting. An empty result means no encryption.
func ResolveBackupEncryptionSecret(volumeSecret, globalSecret string) string {
	if volumeSecret != "" {
		return volumeSecret
	}
	return globalSecret
}

// GetGlobalBackupEncryptionSecret returns the backup-encryption-secret setting. Unlike
// GetSettingValueExisted it accepts the empty default, which means encryption is off.
func (s *DataStore) GetGlobalBackupEncryptionSecret() (string, error) {
	setting, err := s.GetSettingWithAutoFillingRO(types.SettingNameBackupEncryptionSecret)
	if err != nil {
		return "", err
	}
	return setting.Value, nil
}

// GetBackupEncryptionCredential loads and validates the backup encryption Secret, and returns
// the request-scoped credential entries for the backup process. Errors name the Secret but
// never include key material. A missing Secret keeps apierrors.IsNotFound on errors.Cause.
func (s *DataStore) GetBackupEncryptionCredential(secretName string) (map[string]string, error) {
	secret, err := s.GetSecretRO(s.namespace, secretName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errors.Wrapf(err, "backup encryption secret %q was not found", secretName)
		}
		return nil, errors.Wrapf(err, "failed to get backup encryption secret %q", secretName)
	}

	encodedKey := strings.TrimSpace(string(secret.Data[types.BackupEncryptionKeyField]))
	key, err := base64.StdEncoding.DecodeString(encodedKey)
	if err != nil || len(key) != backupEncryptionKeySize {
		return nil, fmt.Errorf("invalid backup encryption key in secret %q", secretName)
	}

	return map[string]string{
		btypes.BackupEncryptionSecret: secretName,
		btypes.BackupEncryptionKey:    encodedKey,
	}, nil
}

// GetEstablishedBackupEncryptionSecret reports the encryption state already established for
// a volume's backups in a backup target, read from the Backup CRs synchronized from that
// target. A backup that is not synchronized yet reports the Secret in its spec, because its
// status does not have the Secret from the backup target.
func (s *DataStore) GetEstablishedBackupEncryptionSecret(backupTargetName, volumeName string) (secretName string, established bool, err error) {
	backups, err := s.ListBackupsWithBackupVolumeName(backupTargetName, volumeName)
	if err != nil {
		return "", false, err
	}
	for _, backup := range backups {
		if backup.Status.State == longhorn.BackupStateCompleted && !backup.Status.LastSyncedAt.IsZero() {
			return backup.Status.BackupEncryptionSecret, true, nil
		}
	}
	// A backup created in this cluster fixes the state as soon as it is requested, unless it fails.
	for _, backup := range backups {
		if backup.Spec.SnapshotName != "" && backup.Status.State != longhorn.BackupStateError && backup.Status.State != longhorn.BackupStateUnknown {
			return backup.Spec.BackupEncryptionSecret, true, nil
		}
	}
	// The backup target keeps the Secret of an encrypted chain even when it has no completed backup.
	backupVolume, err := s.GetBackupVolumeByBackupTargetAndVolumeRO(backupTargetName, volumeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, err
	}
	if backupVolume.Status.BackupEncryptionSecret != "" {
		return backupVolume.Status.BackupEncryptionSecret, true, nil
	}
	return "", false, nil
}

// GetEffectiveBackupEncryptionSecret resolves the Secret a new backup of the volume must use,
// reconciled with the volume's established state in the backup target:
//   - established unencrypted: the backup stays unencrypted whatever the configuration;
//   - established encrypted: the configuration must still resolve to the same Secret;
//   - no history yet: the resolved Secret establishes the state.
func (s *DataStore) GetEffectiveBackupEncryptionSecret(volume *longhorn.Volume, backupTargetName string) (string, error) {
	globalSecret, err := s.GetGlobalBackupEncryptionSecret()
	if err != nil {
		return "", err
	}
	intended := ResolveBackupEncryptionSecret(volume.Spec.BackupEncryptionSecret, globalSecret)

	established, ok, err := s.GetEstablishedBackupEncryptionSecret(backupTargetName, volume.Name)
	if err != nil {
		return "", errors.Wrapf(err, "failed to get the backup encryption state of volume %v", volume.Name)
	}
	if !ok {
		return intended, nil
	}
	if established == "" {
		if volume.Spec.BackupEncryptionSecret != "" {
			return "", fmt.Errorf("backup encryption secret for volume %q cannot change from unencrypted", volume.Name)
		}
		return "", nil
	}
	if intended != established {
		return "", fmt.Errorf("backup encryption secret for volume %q cannot change from %q", volume.Name, established)
	}
	return established, nil
}
