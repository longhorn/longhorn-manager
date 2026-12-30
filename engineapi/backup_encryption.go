package engineapi

import (
	"fmt"

	"github.com/cockroachdb/errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	btypes "github.com/longhorn/backupstore/types"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	// MinCLIAPIVersionForBackupEncryption is the minimum engine CLI API version whose replica
	// encrypts backups. Version 13 added --ip-family; version 14 adds client-side backup
	// encryption. An older v1 engine would ignore the key and write plaintext.
	MinCLIAPIVersionForBackupEncryption = 14
)

// BuildBackupRequestCredential returns a new credential map for a single backup request,
// combining the backup target credential with the encryption entries from encryptionSecretName.
// If encryptionSecretName is empty, it returns a plain copy of targetCredential.
// targetCredential is never mutated, so encryption entries do not leak into the shared map.
func BuildBackupRequestCredential(ds *datastore.DataStore, targetCredential map[string]string, encryptionSecretName string) (map[string]string, error) {
	merged := make(map[string]string, len(targetCredential)+2)
	for k, v := range targetCredential {
		merged[k] = v
	}
	if encryptionSecretName == "" {
		return merged, nil
	}
	encryption, err := ds.GetBackupEncryptionCredential(encryptionSecretName)
	if err != nil {
		return nil, err
	}
	for k, v := range encryption {
		merged[k] = v
	}
	return merged, nil
}

// BuildRestoreRequestCredential is like BuildBackupRequestCredential, but for restoring a backup:
// if the encryption secret does not exist, the error states that the backup requires it.
func BuildRestoreRequestCredential(ds *datastore.DataStore, targetCredential map[string]string, encryptionSecretName string) (map[string]string, error) {
	merged, err := BuildBackupRequestCredential(ds, targetCredential, encryptionSecretName)
	if err != nil && apierrors.IsNotFound(errors.Cause(err)) {
		return nil, fmt.Errorf("required backup encryption secret %q is unavailable", encryptionSecretName)
	}
	return merged, err
}

// CheckEngineSupportsBackupEncryption fails closed when an encrypted backup or restore would
// run on a v1 engine image that cannot encrypt, instead of silently writing plaintext.
func CheckEngineSupportsBackupEncryption(cliAPIVersion int, dataEngine longhorn.DataEngineType, image string) error {
	if !types.IsDataEngineV1(dataEngine) || cliAPIVersion >= MinCLIAPIVersionForBackupEncryption {
		return nil
	}
	return fmt.Errorf("engine image %v does not support backup encryption (CLI API version %v, need %v); upgrade the volume engine image first",
		image, cliAPIVersion, MinCLIAPIVersionForBackupEncryption)
}

// getBackupEncryptionEnv returns the request-scoped encryption entries for the instance
// manager proxy. They are sent for every backup target type, including NFS.
func getBackupEncryptionEnv(credential map[string]string, proxyAPIVersion int) ([]string, error) {
	secretName := credential[btypes.BackupEncryptionSecret]
	if secretName == "" {
		return nil, nil
	}
	if proxyAPIVersion < MinProxyAPIVersionForBackupEncryption {
		return nil, fmt.Errorf("instance manager does not support backup encryption (proxy API version %v, need %v); upgrade the instance manager first",
			proxyAPIVersion, MinProxyAPIVersionForBackupEncryption)
	}
	return []string{
		fmt.Sprintf("%s=%s", btypes.BackupEncryptionSecret, secretName),
		fmt.Sprintf("%s=%s", btypes.BackupEncryptionKey, credential[btypes.BackupEncryptionKey]),
	}, nil
}

// CheckVolumeInstanceManagersSupportBackupEncryption fails closed when a v2 backup or restore
// would run on an instance manager that ignores the encryption credential.
// Failed replicas are skipped: a degraded volume can still back up from the replicas
// the engine is using, and those replicas' instance managers must support encryption.
func CheckVolumeInstanceManagersSupportBackupEncryption(ds *datastore.DataStore, volume *longhorn.Volume, engine *longhorn.Engine) error {
	if !types.IsDataEngineV2(volume.Spec.DataEngine) {
		return nil
	}

	imNames := map[string]struct{}{}
	if engine != nil && engine.Status.InstanceManagerName != "" {
		imNames[engine.Status.InstanceManagerName] = struct{}{}
	}

	replicas, err := ds.ListVolumeReplicasRO(volume.Name)
	if err != nil {
		return err
	}
	for _, replica := range replicas {
		if !replicaUsedByEngine(engine, replica) {
			continue
		}
		if replica.Status.InstanceManagerName == "" {
			return fmt.Errorf("replica %v has no instance manager", replica.Name)
		}
		imNames[replica.Status.InstanceManagerName] = struct{}{}
	}

	var versions []int
	for name := range imNames {
		im, err := ds.GetInstanceManagerRO(name)
		if err != nil {
			return err
		}
		if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
			return fmt.Errorf("instance manager %v is not running", name)
		}
		versions = append(versions, im.Status.ProxyAPIVersion)
	}
	return checkProxyAPIVersionsSupportBackupEncryption(versions)
}

func replicaUsedByEngine(engine *longhorn.Engine, replica *longhorn.Replica) bool {
	if engine == nil || replica.Spec.FailedAt != "" {
		return false
	}
	mode, ok := engine.Status.ReplicaModeMap[replica.Name]
	return ok && mode != longhorn.ReplicaModeERR
}

func checkProxyAPIVersionsSupportBackupEncryption(versions []int) error {
	for _, version := range versions {
		if version < MinProxyAPIVersionForBackupEncryption {
			return fmt.Errorf("instance manager does not support backup encryption (proxy API version %v, need %v); upgrade the instance manager first",
				version, MinProxyAPIVersionForBackupEncryption)
		}
	}
	return nil
}
