package datastore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	btypes "github.com/longhorn/backupstore/types"

	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	testBackupEncryptionNamespace = "longhorn-system"
	testBackupTarget              = "default"
	testVolume                    = "vol"
	// base64 of 32 zero bytes: a structurally valid key for tests only.
	testBackupEncryptionKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
)

func TestResolveBackupEncryptionSecret(t *testing.T) {
	for _, tc := range []struct {
		volume, global, want string
	}{
		{"", "", ""},
		{"", "global-key", "global-key"},
		{"volume-key", "", "volume-key"},
		{"volume-key", "global-key", "volume-key"},
	} {
		if got := ResolveBackupEncryptionSecret(tc.volume, tc.global); got != tc.want {
			t.Errorf("ResolveBackupEncryptionSecret(%q, %q) = %q, want %q", tc.volume, tc.global, got, tc.want)
		}
	}
}

type backupEncryptionFixture struct {
	globalSecret string
	backups      []*longhorn.Backup
	secrets      []*corev1.Secret
}

func newBackupEncryptionDataStore(t *testing.T, f backupEncryptionFixture) *DataStore {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(testBackupEncryptionNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(testBackupEncryptionNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	require.NoError(t, settingIndexer.Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameBackupEncryptionSecret), Namespace: testBackupEncryptionNamespace},
		Value:      f.globalSecret,
	}))

	backupIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Backups().Informer().GetIndexer()
	for _, backup := range f.backups {
		require.NoError(t, backupIndexer.Add(backup))
	}

	secretIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Secrets().Informer().GetIndexer()
	for _, secret := range f.secrets {
		require.NoError(t, secretIndexer.Add(secret))
	}
	return ds
}

func newEncryptionTestBackup(name string, state longhorn.BackupState, secret string) *longhorn.Backup {
	return &longhorn.Backup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testBackupEncryptionNamespace,
			Labels:    types.GetBackupVolumeWithBackupTargetLabels(testBackupTarget, testVolume),
		},
		Status: longhorn.BackupStatus{
			State:                  state,
			BackupEncryptionSecret: secret,
			LastSyncedAt:           metav1.Now(),
		},
	}
}

func newEncryptionTestVolume(secret string) *longhorn.Volume {
	return &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: testVolume, Namespace: testBackupEncryptionNamespace},
		Spec:       longhorn.VolumeSpec{BackupEncryptionSecret: secret},
	}
}

func TestGetEffectiveBackupEncryptionSecret(t *testing.T) {
	for _, tc := range []struct {
		name          string
		fixture       backupEncryptionFixture
		volumeSecret  string
		want          string
		wantErrSubstr string
	}{
		{
			name: "default install: empty setting means no encryption, not an error",
		},
		{
			name:    "no history adopts the global Secret",
			fixture: backupEncryptionFixture{globalSecret: "global-key"},
			want:    "global-key",
		},
		{
			name:         "no history: the volume Secret overrides the global Secret",
			fixture:      backupEncryptionFixture{globalSecret: "global-key"},
			volumeSecret: "volume-key",
			want:         "volume-key",
		},
		{
			name: "established unencrypted stays unencrypted whatever the configuration",
			fixture: backupEncryptionFixture{
				globalSecret: "global-key",
				backups:      []*longhorn.Backup{newEncryptionTestBackup("b1", longhorn.BackupStateCompleted, "")},
			},
			want: "",
		},
		{
			name: "established encrypted keeps its Secret",
			fixture: backupEncryptionFixture{
				globalSecret: "secret-a",
				backups:      []*longhorn.Backup{newEncryptionTestBackup("b1", longhorn.BackupStateCompleted, "secret-a")},
			},
			want: "secret-a",
		},
		{
			name: "established encrypted rejects a different Secret",
			fixture: backupEncryptionFixture{
				globalSecret: "secret-b",
				backups:      []*longhorn.Backup{newEncryptionTestBackup("b1", longhorn.BackupStateCompleted, "secret-a")},
			},
			wantErrSubstr: `cannot change from "secret-a"`,
		},
		{
			name: "established encrypted rejects turning encryption off",
			fixture: backupEncryptionFixture{
				backups: []*longhorn.Backup{newEncryptionTestBackup("b1", longhorn.BackupStateCompleted, "secret-a")},
			},
			wantErrSubstr: `cannot change from "secret-a"`,
		},
		{
			name: "an unfinished backup does not establish the state",
			fixture: backupEncryptionFixture{
				globalSecret: "global-key",
				backups:      []*longhorn.Backup{newEncryptionTestBackup("b1", longhorn.BackupStateInProgress, "")},
			},
			want: "global-key",
		},
		{
			name: "a completed backup that is not synced yet does not establish the state",
			fixture: backupEncryptionFixture{
				globalSecret: "global-key",
				backups: []*longhorn.Backup{{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "b1",
						Namespace: testBackupEncryptionNamespace,
						Labels:    types.GetBackupVolumeWithBackupTargetLabels(testBackupTarget, testVolume),
					},
					Status: longhorn.BackupStatus{State: longhorn.BackupStateCompleted},
				}},
			},
			want: "global-key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newBackupEncryptionDataStore(t, tc.fixture)
			got, err := ds.GetEffectiveBackupEncryptionSecret(newEncryptionTestVolume(tc.volumeSecret), testBackupTarget)
			if tc.wantErrSubstr != "" {
				assert.ErrorContains(t, err, tc.wantErrSubstr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestGetBackupEncryptionCredential(t *testing.T) {
	newSecret := func(name, key string) *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testBackupEncryptionNamespace},
			Data:       map[string][]byte{types.BackupEncryptionKeyField: []byte(key)},
		}
	}
	ds := newBackupEncryptionDataStore(t, backupEncryptionFixture{secrets: []*corev1.Secret{
		newSecret("valid", testBackupEncryptionKey),
		newSecret("short", "AAAA"),
		newSecret("malformed", "not-base64!"),
	}})

	credential, err := ds.GetBackupEncryptionCredential("valid")
	require.NoError(t, err)
	assert.Equal(t, "valid", credential[btypes.BackupEncryptionSecret])
	assert.Equal(t, testBackupEncryptionKey, credential[btypes.BackupEncryptionKey])

	_, err = ds.GetBackupEncryptionCredential("missing")
	assert.ErrorContains(t, err, `backup encryption secret "missing" was not found`)

	for _, name := range []string{"short", "malformed"} {
		_, err = ds.GetBackupEncryptionCredential(name)
		assert.EqualError(t, err, `invalid backup encryption key in secret "`+name+`"`)
	}
}
