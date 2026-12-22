package engineapi

import (
	"strings"
	"testing"

	btypes "github.com/longhorn/backupstore/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func TestGetBackupEncryptionEnv(t *testing.T) {
	encrypted := map[string]string{
		btypes.BackupEncryptionSecret: "secret-a",
		btypes.BackupEncryptionKey:    "a2V5",
	}

	envs, err := getBackupEncryptionEnv(map[string]string{}, MinProxyAPIVersionForBackupEncryption-1)
	if err != nil || len(envs) != 0 {
		t.Fatalf("an unencrypted request must add nothing, even on an old proxy: envs=%v err=%v", envs, err)
	}

	if _, err := getBackupEncryptionEnv(encrypted, MinProxyAPIVersionForBackupEncryption-1); err == nil {
		t.Fatal("an encrypted request on an old proxy must fail closed")
	} else if strings.Contains(err.Error(), "a2V5") {
		t.Fatal("error must not contain key material")
	}

	envs, err = getBackupEncryptionEnv(encrypted, MinProxyAPIVersionForBackupEncryption)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		btypes.BackupEncryptionSecret + "=secret-a",
		btypes.BackupEncryptionKey + "=a2V5",
	}
	if strings.Join(envs, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v, want %v", envs, want)
	}
}

func TestCheckEngineSupportsBackupEncryption(t *testing.T) {
	if err := CheckEngineSupportsBackupEncryption(MinCLIAPIVersionForBackupEncryption-1, longhorn.DataEngineTypeV1, "img"); err == nil {
		t.Fatal("an old v1 engine image must be rejected instead of writing plaintext")
	}
	if err := CheckEngineSupportsBackupEncryption(MinCLIAPIVersionForBackupEncryption, longhorn.DataEngineTypeV1, "img"); err != nil {
		t.Fatal(err)
	}
	if err := CheckEngineSupportsBackupEncryption(0, longhorn.DataEngineTypeV2, "img"); err != nil {
		t.Fatalf("v2 is gated by the instance manager proxy version, not the engine CLI version: %v", err)
	}
}

func TestCheckProxyAPIVersionsSupportBackupEncryption(t *testing.T) {
	if err := checkProxyAPIVersionsSupportBackupEncryption([]int{9, 9}); err != nil {
		t.Fatal(err)
	}
	if err := checkProxyAPIVersionsSupportBackupEncryption([]int{9, 8}); err == nil {
		t.Fatal("a mixed-version replica node must fail the encrypted backup")
	}
}
