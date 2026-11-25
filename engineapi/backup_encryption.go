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
	// encrypts backups. An older v1 engine would ignore the key and write plaintext.
	MinCLIAPIVersionForBackupEncryption = 13
)

// WithBackupEncryptionCredential returns a copy of the backup target credential with the
// request-scoped encryption entries of secretName. The shared target credential map is never
// mutated, so one volume's key can never reach another volume's request.
func WithBackupEncryptionCredential(ds *datastore.DataStore, credential map[string]string, secretName string) (map[string]string, error) {
	merged := make(map[string]string, len(credential)+2)
	for k, v := range credential {
		merged[k] = v
	}
	if secretName == "" {
		return merged, nil
	}
	encryption, err := ds.GetBackupEncryptionCredential(secretName)
	if err != nil {
		return nil, err
	}
	for k, v := range encryption {
		merged[k] = v
	}
	return merged, nil
}

// WithBackupRestoreEncryptionCredential is WithBackupEncryptionCredential for a restore, which
// reports a missing Secret as the Secret the backup requires.
func WithBackupRestoreEncryptionCredential(ds *datastore.DataStore, credential map[string]string, secretName string) (map[string]string, error) {
	merged, err := WithBackupEncryptionCredential(ds, credential, secretName)
	if err != nil && apierrors.IsNotFound(errors.Cause(err)) {
		return nil, fmt.Errorf("required backup encryption secret %q is unavailable", secretName)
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
